package worker

import (
	"context"
	"fmt"
	"sync"
	"time"

	"go.atoms.co/iox"
	"go.atoms.co/lib/chanx"
	"go.atoms.co/lib/contextx"
	"go.atoms.co/lib/log"
	"go.atoms.co/lib/mapx"
	"go.atoms.co/lib/metrics"
	"go.atoms.co/lib/net/grpcx"
	"go.atoms.co/lib/net/location/go/location"
	"go.atoms.co/lib/net/session/go/session"
	"go.atoms.co/lib/randx"
	"go.atoms.co/lib/syncx"
	"go.atoms.co/lib/timex"
	"go.atoms.co/slicex"

	splitterprivatepb "go.atoms.co/splitter/pb/private"
	"go.atoms.co/splitter/pkg/core"
	"go.atoms.co/splitter/pkg/model"
	"go.atoms.co/splitter/pkg/service/coordinator"
	"go.atoms.co/splitter/pkg/service/leader"
	"go.atoms.co/splitter/pkg/service/status"
)

const (
	statsDuration             = 15 * time.Second
	coordinatorStateBufferLen = 20
)

var (
	numGrants = metrics.NewTrackedGauge(metrics.NewGauge("co.atoms/splitter/worker_grants", "Worker grants", slicex.CopyAppend(core.QualifiedServiceKeys, core.LeaseStateKey)...))
)

type JoinFn func(ctx context.Context, self location.Instance, handler grpcx.Handler[leader.Message, leader.Message]) error

// JoinStatusFn is the function to join status leader
type JoinStatusFn func(ctx context.Context, instance location.Instance, handler grpcx.Handler[status.StatusMessage, status.StatusMessage]) error

type CoordinatorFactory func(ctx context.Context, service model.QualifiedServiceName, state core.State, updates <-chan core.Update, opts ...coordinator.Option) (coordinator.Coordinator, <-chan core.ServiceStatusMessage)

type joinStatus struct {
	connected time.Time
}

// Worker manages coordinators and emits internal cluster updates from the leader.
type Worker interface {
	iox.AsyncCloser

	// Connect handles connection of a consumer to a local coordinator
	// Returns a channel with messages for the consumer or a logical error.
	Connect(ctx context.Context, sid session.ID, self location.Instance, in <-chan model.ConsumerMessage) (<-chan model.ConsumerMessage, error)

	// Handle is used to invoke a coordinator request.
	// Returns a response or a logical error.
	Handle(ctx context.Context, req coordinator.HandleRequest) (*splitterprivatepb.CoordinatorHandleResponse, error)

	// Observe handles connection of an observer to a local coordinator
	// Returns a channel with messages for the observer or a logical error.
	Observe(ctx context.Context, sid session.ID, observer location.Instance, in <-chan core.ObserverClientMessage) (<-chan core.ObserverServerMessage, error)

	Self() location.Instance
	Joined(ctx context.Context) (bool, error)
	Drain(timeout time.Duration)
}

type Options func(*worker)

func WithJoinStatusFn(joinStatusFn JoinStatusFn) Options {
	return func(w *worker) {
		w.joinStatusFn = joinStatusFn
	}
}

type worker struct {
	iox.AsyncCloser

	self    model.Instance
	joinFn  JoinFn
	factory CoordinatorFactory

	mainJoinStatus *joinStatus           // connectivity status to main leader
	in             <-chan leader.Message // leader incoming messages (empty and not closed, if disconnected)
	out            chan<- leader.Message // leader outgoing messages (empty and not closed, if disconnected)

	cluster  *core.Cluster
	clusters chan *core.Cluster

	grants   map[core.GrantID]*Grant
	services map[model.QualifiedServiceName]core.GrantID
	lease    *timex.Timer

	expire chan bool
	inject chan func()

	// status raft cluster related fields
	statusChannels       map[model.QualifiedServiceName]chan<- core.ServiceStatus
	pendingStatusLookups map[model.QualifiedServiceName]status.StatusMessage
	joinStatusFn         JoinStatusFn // Also used as switch to tell if status cluster is enabled or not
	statusJoinStatus     *joinStatus  // connectivity status to status leader
	statusIn             <-chan status.StatusMessage
	statusOut            chan<- status.StatusMessage

	drain iox.AsyncCloser
}

func New(loc location.Location, endpoint string, joinFn JoinFn, factory CoordinatorFactory, opts ...Options) (Worker, <-chan *core.Cluster) {
	quit := iox.NewAsyncCloser()
	w := &worker{
		AsyncCloser: quit,
		self:        model.NewInstance(location.NewNamedInstance("worker", loc), endpoint),
		joinFn:      joinFn,
		factory:     factory,
		in:          make(chan leader.Message),
		out:         make(chan leader.Message),
		clusters:    make(chan *core.Cluster, 1),
		grants:      map[core.GrantID]*Grant{},
		services:    map[model.QualifiedServiceName]core.GrantID{},
		expire:      make(chan bool, 1),
		inject:      make(chan func()),
		drain:       iox.WithQuit(quit.Closed(), iox.NewAsyncCloser()),
	}
	for _, fn := range opts {
		fn(w)
	}

	ctx := context.Background()
	go w.join(ctx)
	if w.joinStatusFn != nil {
		w.statusChannels = map[model.QualifiedServiceName]chan<- core.ServiceStatus{}
		w.pendingStatusLookups = map[model.QualifiedServiceName]status.StatusMessage{}
		go w.joinStatus(ctx)
	}
	go w.process(ctx)

	return w, w.clusters
}

func (w *worker) Connect(ctx context.Context, sid session.ID, consumer location.Instance, in <-chan model.ConsumerMessage) (<-chan model.ConsumerMessage, error) {
	msg, ok := chanx.TryRead(in, 20*time.Second)
	if !ok {
		log.Errorf(ctx, "No registration message received: %v", msg)
		return nil, fmt.Errorf("no registration message received %v: %w", msg, model.ErrInvalid)
	}

	clientMsg, ok := msg.ClientMessage()
	if !ok || !clientMsg.IsRegister() {
		log.Errorf(ctx, "expected registration message, got %v", clientMsg)
		return nil, fmt.Errorf("invalid registration message: %w", model.ErrInvalid)
	}
	register, _ := clientMsg.Register()

	service := register.Service()
	c, err := syncx.Txn1(ctx, w.txn, func() (coordinator.Coordinator, error) {
		gid, ok := w.services[service]
		if !ok {
			return nil, fmt.Errorf("coordinator not found for service %v: %w", service, model.ErrNotOwned)
		}
		return w.grants[gid].Coordinator, nil
	})
	if err != nil {
		return nil, err
	}
	return c.Connect(ctx, sid, consumer, chanx.Prepend(in, msg))
}

func (w *worker) Handle(ctx context.Context, req coordinator.HandleRequest) (*splitterprivatepb.CoordinatorHandleResponse, error) {
	c, err := syncx.Txn1(ctx, w.txn, func() (coordinator.Coordinator, error) {
		gid, ok := w.services[req.Service()]
		if !ok {
			return nil, fmt.Errorf("coordinator not found for service %v: %w", req.Service(), model.ErrNotOwned)
		}
		return w.grants[gid].Coordinator, nil
	})
	if err != nil {
		return nil, err
	}
	return c.Handle(ctx, req)
}

func (w *worker) Observe(ctx context.Context, sid session.ID, observer location.Instance, in <-chan core.ObserverClientMessage) (<-chan core.ObserverServerMessage, error) {
	msg, ok := chanx.TryRead(in, 20*time.Second)
	if !ok {
		log.Errorf(ctx, "No observer registration message received: %v", msg)
		return nil, fmt.Errorf("no observer registration message received %v: %w", msg, model.ErrInvalid)
	}

	if !msg.IsRegister() {
		log.Errorf(ctx, "expected observer registration message, got %v", msg)
		return nil, fmt.Errorf("invalid observer registration message: %w", model.ErrInvalid)
	}

	register, _ := msg.Register()
	service, err := register.Service()
	if err != nil {
		log.Errorf(ctx, "invalid service in observer registration: %v", err)
		return nil, fmt.Errorf("invalid service: %w", model.ErrInvalid)
	}

	c, err := syncx.Txn1(ctx, w.txn, func() (coordinator.Coordinator, error) {
		gid, ok := w.services[service]
		if !ok {
			return nil, fmt.Errorf("coordinator not found for service %v: %w", service, model.ErrNotOwned)
		}
		return w.grants[gid].Coordinator, nil
	})
	if err != nil {
		return nil, err
	}
	return c.Observe(ctx, sid, observer, chanx.Prepend(in, msg))
}

func (w *worker) Joined(ctx context.Context) (bool, error) {
	return syncx.Txn1(ctx, w.txn, func() (bool, error) {
		return w.mainJoinStatus != nil, nil
	})
}

func (w *worker) Self() location.Instance {
	return w.self.Instance()
}

func (w *worker) Drain(timeout time.Duration) {
	w.drain.Close()
	time.AfterFunc(timeout, w.Close)
}

func (w *worker) join(ctx context.Context) {
	wctx, _ := contextx.WithQuitCancel(ctx, w.Closed())
	for !w.drain.IsClosed() {
		// Not connected. Establish connection with leader with blocking join call. The worker is either
		// connecting or connected while in the join call.

		log.Infof(ctx, "Worker %v attempting to join leader", w.self)

		err := w.joinFn(wctx, w.self.Instance(), func(ctx context.Context, in <-chan leader.Message) (<-chan leader.Message, error) {
			return syncx.Txn1(ctx, w.txn, func() (<-chan leader.Message, error) {
				return w.joinLeader(ctx, in)
			})
		})

		log.Infof(ctx, "Worker %v disconnected from leader: %v", w.self, err)

		syncx.Txn0(wctx, w.txn, func() {
			w.lostLeader(ctx)
		})

		backoff := time.Second + randx.Duration(time.Second) // short random backoff on disconnect if not draining
		select {
		case <-time.After(backoff):
			break
		case <-w.drain.Closed():
			return
		case <-wctx.Done():
			return
		}
	}
}

func (w *worker) joinStatus(ctx context.Context) {
	wctx, _ := contextx.WithQuitCancel(ctx, w.Closed())
	for !w.drain.IsClosed() {
		log.Infof(ctx, "Worker %v attempting to join status leader", w.self)

		err := w.joinStatusFn(wctx, w.self.Instance(), func(ctx context.Context, in <-chan status.StatusMessage) (<-chan status.StatusMessage, error) {
			return syncx.Txn1(ctx, w.txn, func() (<-chan status.StatusMessage, error) {
				return w.joinStatusLeader(ctx, in)
			})
		})

		log.Infof(ctx, "Worker %v disconnected from status leader: %v", w.self, err)

		syncx.Txn0(wctx, w.txn, func() {
			w.lostStatusLeader(ctx)
		})

		backoff := time.Second + randx.Duration(time.Second) // short random backoff on disconnect if not draining
		select {
		case <-time.After(backoff):
			break
		case <-w.drain.Closed():
			return
		case <-wctx.Done():
			return
		}
	}
}

func (w *worker) joinLeader(ctx context.Context, in <-chan leader.Message) (<-chan leader.Message, error) {
	w.lostLeader(ctx) // sanity check

	active := mapx.MapValuesIf(w.grants, func(g *Grant) (core.Grant, bool) {
		return g.ToUpdated(), g.State == LeaseStale
	})

	log.Infof(ctx, "Connected to leader, #grants=%v, #active=%v", len(w.grants), len(active))

	out := make(chan leader.Message, 2_000)
	out <- leader.NewRegister(w.self, active...)

	w.in = in
	w.out = out
	w.mainJoinStatus = &joinStatus{
		connected: time.Now(),
	}
	w.lease = nil

	return out, nil
}

func (w *worker) joinStatusLeader(ctx context.Context, in <-chan status.StatusMessage) (<-chan status.StatusMessage, error) {
	w.lostStatusLeader(ctx)

	statusOut := make(chan status.StatusMessage, 2_000)

	w.statusIn = in
	w.statusOut = statusOut
	w.statusJoinStatus = &joinStatus{
		connected: time.Now(),
	}

	return statusOut, nil
}

func (w *worker) lostLeader(ctx context.Context) {
	if w.mainJoinStatus == nil {
		return // ok: already disconnected
	}

	log.Infof(ctx, "Lost connection to leader, connected=%v, #grants=%v", time.Since(w.mainJoinStatus.connected), len(w.grants))

	close(w.out)

	w.in = make(chan leader.Message)
	w.out = make(chan leader.Message)
	w.mainJoinStatus = nil
	w.lease = nil

	for _, g := range w.grants {
		if g.State != LeaseRevoked {
			g.State = LeaseStale
		}
	}
}

func (w *worker) lostStatusLeader(ctx context.Context) {
	if w.statusJoinStatus == nil {
		return
	}

	log.Infof(ctx, "Lost connection to status leader connected=%v", time.Since(w.statusJoinStatus.connected))
	close(w.statusOut)

	w.statusIn = make(chan status.StatusMessage)
	w.statusOut = make(chan status.StatusMessage)
	w.statusJoinStatus = nil
	w.pendingStatusLookups = mapx.Map(w.statusChannels, func(k model.QualifiedServiceName, _ chan<- core.ServiceStatus) (model.QualifiedServiceName, status.StatusMessage) {
		return k, status.NewStatusRequestMessage(status.NewStatusRequest(k))
	})
}

func (w *worker) process(ctx context.Context) {
	defer w.Close()
	defer w.resetMetrics(ctx)

	statsTimer := time.NewTicker(statsDuration)
	defer statsTimer.Stop()

steady:
	for {
		var lookupChan chan<- status.StatusMessage
		var lookupService model.QualifiedServiceName
		var lookupRequest status.StatusMessage

		if w.statusJoinStatus != nil {
			for service, request := range w.pendingStatusLookups {
				lookupService = service
				lookupRequest = request
				lookupChan = w.statusOut
				break
			}
		}

		select {
		case msg, ok := <-w.in:
			if !ok {
				log.Errorf(ctx, "Leader connection unexpectedly closed")
				w.lostLeader(ctx)
				break
			}
			w.handleMessage(ctx, msg)

		case lookupChan <- lookupRequest:
			delete(w.pendingStatusLookups, lookupService)

		case msg, ok := <-w.statusIn:
			if !ok {
				log.Errorf(ctx, "Status leader connection unexpectedly closed")
				w.lostStatusLeader(ctx)
				continue
			}
			w.handleStatusMessage(ctx, msg)

		case <-w.expire:
			w.checkExpiration(ctx)

		case fn := <-w.inject:
			fn()

		case <-statsTimer.C:
			// record metrics
			log.Infof(ctx, "Worker %v, joined=%v, #services=%v, #grants=%v", w.self, w.mainJoinStatus != nil, len(w.services), len(w.grants))
			w.emitMetrics(ctx)

		case <-w.drain.Closed():
			break steady

		case <-w.Closed():
			return
		}
	}

	log.Infof(ctx, "Worker %v draining, joined=%v, #grants=%v", w.self, w.mainJoinStatus != nil, len(w.grants))
	now := time.Now()

	if w.mainJoinStatus == nil || !w.trySend(ctx, leader.NewDeregister()) {
		log.Errorf(ctx, "Worker %v draining while disconnected/stuck. Hard close", w.self)
		return
	}

	for {
		select {
		case msg, ok := <-w.in:
			if !ok {
				if len(w.grants) == 0 {
					log.Infof(ctx, "Worker %v drained after %v", w.self, time.Since(now))
					w.lostLeader(ctx)
					return
				}
				log.Errorf(ctx, "Leader connection unexpectedly closed while draining. Hard close")
				w.lostLeader(ctx)
				return
			}
			w.handleMessage(ctx, msg)

		case <-w.expire:
			w.checkExpiration(ctx)

		case fn := <-w.inject:
			fn()

		case <-w.Closed():
			return
		}
	}
}

func (w *worker) handleMessage(ctx context.Context, msg leader.Message) {
	switch {
	case msg.IsWorkerMessage():
		worker, _ := msg.WorkerMessage()
		w.handleWorkerMessage(ctx, worker)

	case msg.IsClusterMessage():
		cluster, _ := msg.ClusterMessage()
		w.handleClusterMessage(ctx, cluster)

	default:
		log.Errorf(ctx, "Internal: unexpected leader message: %v", msg)
	}
}

func (w *worker) handleWorkerMessage(ctx context.Context, msg leader.WorkerMessage) {
	switch {
	case msg.IsAssign():
		assign, _ := msg.Assign()
		grant, state := assign.Grant(), assign.State()

		log.Infof(ctx, "Received assign %v", grant)

		w.services[grant.Service()] = grant.ID()
		if old, ok := w.grants[grant.ID()]; ok {
			if old.State == LeaseStale {
				old.State = LeaseActive
				old.Lease = w.lease

				log.Infof(ctx, "Re-activating stale grant %v", old)
				return
			} else {
				log.Errorf(ctx, "Internal: unexpected re-grant of non-stale grant %v. Re-creating", old)

				old.Coordinator.Close()
				delete(w.grants, grant.ID())
			}
		}

		updates := make(chan core.Update, coordinatorStateBufferLen)

		var opts []coordinator.Option
		if w.statusClusterEnabled() {
			statusIn := make(chan core.ServiceStatus, 1)
			w.statusChannels[grant.Service()] = statusIn
			req := status.NewStatusRequestMessage(status.NewStatusRequest(grant.Service()))
			w.pendingStatusLookups[grant.Service()] = req
			opts = append(opts, coordinator.WithStatusChan(statusIn))
		}

		c, cOut := w.factory(ctx, grant.Service(), state, updates, opts...)

		w.grants[grant.ID()] = &Grant{
			Grant:       grant,
			State:       LeaseActive,
			Lease:       w.lease,
			Coordinator: c,
			Updates:     updates,
		}

		go func() {
			defer close(updates)

			<-c.Closed()
			syncx.Txn0(ctx, w.txn, func() {
				w.removeGrant(ctx, grant.ID())
			})
		}()

		go func() {
			for {
				select {
				case msg2, ok := <-cOut:
					if !ok {
						return
					}

					// Out chan is closed and recreated when losing connection to leader.
					// Putting below logic into transactional context to avoid race condition.
					if w.statusClusterEnabled() {
						syncx.Txn0(ctx, w.txn, func() {
							w.trySendStatus(ctx, status.NewStatusMessage(core.NewServiceStatus(msg2.Load())))
						})
					} else {
						syncx.Txn0(ctx, w.txn, func() {
							w.mustSend(ctx, leader.NewServiceStatus(msg2))
						})
					}

				case <-c.Closed():
					return
				}
			}
		}()

		log.Infof(ctx, "Created coordinator %v for grant %v", c, grant)

	case msg.IsRevoke():

		revoke, _ := msg.Revoke()
		grants := revoke.Grants()
		leases := map[time.Time]*timex.Timer{}

		log.Infof(ctx, "Received revoke %v", grants)

		for _, g := range grants {
			gid := g.ID()
			grant, ok := w.grants[gid]
			if !ok {
				log.Warnf(ctx, "Revoking stale grant: %v. Ignoring", g)
				continue
			}

			// (1) Create lease that expires at the current TTL. The worker lease no longer includes this grant.
			// We share the leases to not get a flood of identical expiration checks.

			ttl := grant.Lease.TTL()
			if _, ok := leases[ttl]; !ok {
				leases[ttl] = timex.AfterFunc(time.Until(ttl), w.emitExpirationCheck)
			}
			grant.State = LeaseRevoked
			grant.Lease = leases[ttl]

			// (2) Revoke async. If the Revoke unexpectedly arrives before Assign, the lease still expires.

			log.Infof(ctx, "Revoking grant %v, ttl=%v", g, ttl)

			grant.Coordinator.Drain(time.Until(ttl))

			if w.services[grant.Grant.Service()] == gid {
				delete(w.pendingStatusLookups, grant.Grant.Service())
				delete(w.statusChannels, grant.Grant.Service())
			}
		}

	case msg.IsLeaseUpdate():
		lease, _ := msg.LeaseUpdate()

		if w.lease == nil {
			w.lease = timex.AfterFunc(time.Until(lease.Ttl()), w.emitExpirationCheck)
		}
		w.lease.Reset(time.Until(lease.Ttl()))

	case msg.IsUpdate():
		update, _ := msg.Update()

		grant, ok := w.grants[update.Grant().ID()]
		if !ok {
			log.Warnf(ctx, "Updating stale grant: %v. Ignoring", grant)
			return
		}

		select {
		case grant.Updates <- update.State():
		case <-time.After(100 * time.Millisecond):
			log.Errorf(ctx, "Internal: Coordinator %v unable to accept new state updates", grant.Coordinator)
			grant.Coordinator.Close()
		}

	default:
		log.Errorf(ctx, "Invalid worker message: %v", msg)
	}
}

func (w *worker) handleClusterMessage(ctx context.Context, msg leader.ClusterMessage) {
	version := msg.Version()
	timestamp := msg.Timestamp()

	switch {
	case msg.IsSnapshot():
		snapshot, _ := msg.Snapshot()

		id := model.ClusterID{
			Version:   version,
			Timestamp: timestamp,
		}
		if instance, ok := snapshot.Origin(); ok {
			id.Origin = instance
		}

		w.cluster = core.NewCluster(id, snapshot.Assignments()...)

		log.Infof(ctx, "Received cluster snapshot %v", w.cluster.ID())

	case msg.IsUpdate(), msg.IsRemove():
		id := msg.ID()

		if w.cluster == nil {
			log.Errorf(ctx, "Internal: unexpected incremental update for uninitialized cluster: %v v%v. Disconnecting", id, version)
			w.lostLeader(ctx)
			return
		}
		if id != "" && !w.cluster.ID().IsNext(id, version) {
			log.Errorf(ctx, "Internal: unexpected incremental update for %v: %v v%v. Disconnecting", w.cluster.ID(), id, version)
			w.lostLeader(ctx)
			return
		}

		switch {
		case msg.IsUpdate():
			update, _ := msg.Update()
			w.cluster = core.UpdateCluster(w.cluster, update.Assignments(), nil, timestamp)

		case msg.IsRemove():
			remove, _ := msg.Remove()
			w.cluster = core.UpdateCluster(w.cluster, nil, remove.Services(), timestamp)
		}

	default:
		log.Errorf(ctx, "Invalid cluster message: %v", msg)
		return
	}

	chanx.Clear(w.clusters)
	w.clusters <- w.cluster
}

func (w *worker) handleStatusMessage(ctx context.Context, msg status.StatusMessage) {
	service := msg.Status().Load().Service()
	statusIn, ok := w.statusChannels[service]
	if !ok {
		log.Infof(ctx, "Status chan for service %v does not exist.", service)
		return
	}

	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	select {
	case statusIn <- msg.Status():
		// only send service status to the coordinator once to avoid resetting load tracker
		close(statusIn)
		delete(w.pendingStatusLookups, service)
		delete(w.statusChannels, service)
	case <-ticker.C:
		// Should not happen, only one message will be sent to statusIn.
		log.Warnf(ctx, "Status chan for service %v is full", service)
	}
}

func (w *worker) emitExpirationCheck() {
	select {
	case w.expire <- true:
	default:
		// skip: already flagged
	}
}

func (w *worker) checkExpiration(ctx context.Context) {
	// Possible grant expiration

	now := time.Now()
	for gid, g := range w.grants {
		if g.Lease.TTL().Before(now) {
			w.removeGrant(ctx, gid)
		}
	}
}

func (w *worker) removeGrant(ctx context.Context, gid core.GrantID) {
	grant, ok := w.grants[gid]
	if !ok {
		return // ok: no longer present
	}
	grant.Coordinator.Close()

	if grant.State != LeaseStale && time.Now().Before(grant.Lease.TTL()) {
		w.mustSend(ctx, leader.NewRelinquished(grant.Grant))
	}

	delete(w.grants, gid)
	if w.services[grant.Grant.Service()] == gid {
		delete(w.services, grant.Grant.Service()) // delete service tracking if not replaced by new grant
		delete(w.pendingStatusLookups, grant.Grant.Service())
		delete(w.statusChannels, grant.Grant.Service())
	}

	log.Infof(ctx, "Worker %v removed grant %v", w.self, grant)
}

func (w *worker) emitMetrics(ctx context.Context) {
	w.resetMetrics(ctx)

	grants := map[model.QualifiedServiceName]map[LeaseState]int{}
	for _, grant := range w.grants {
		service := grant.Grant.Service()
		if grants[service] == nil {
			grants[service] = map[LeaseState]int{}
		}
		grants[service][grant.State] += 1
	}

	for service, counts := range grants {
		for state, count := range counts {
			numGrants.Set(ctx, float64(count), slicex.CopyAppend(core.QualifiedServiceTags(service), core.LeaseStateTag(string(state)))...)
		}
	}
}

func (w *worker) resetMetrics(ctx context.Context) {
	numGrants.Reset(ctx)
}

func (w *worker) trySend(ctx context.Context, msg leader.Message) bool {
	select {
	case w.out <- msg:
		return true
	default:
		return false
	}
}

func (w *worker) mustSend(ctx context.Context, msg leader.Message) {
	if w.mainJoinStatus == nil {
		return // ok: disconnected
	}

	timer := time.NewTimer(100 * time.Millisecond)
	defer timer.Stop()

	select {
	case w.out <- msg:
		return
	case <-timer.C:
		log.Errorf(ctx, "Internal: leader connection stuck. Disconnecting")
		w.lostLeader(ctx)
	}
}

func (w *worker) trySendStatus(ctx context.Context, status status.StatusMessage) bool {
	if w.statusJoinStatus == nil {
		return false // ok: disconnected
	}

	select {
	case w.statusOut <- status:
		return true
	default:
		log.Errorf(ctx, "Internal: status leader connection stuck. Disconnecting")
		w.lostStatusLeader(ctx)
		return false
	}
}

func (w *worker) statusClusterEnabled() bool {
	return w.joinStatusFn != nil
}

// Txn is a helper that constructs a syncx.TxnFn with the project specific error codes and injection channels
func (w *worker) txn(ctx context.Context, fn func() error) error {
	var wg sync.WaitGroup
	var err error

	wg.Add(1)
	select {
	case w.inject <- func() {
		defer wg.Done()
		err = fn()
	}:
		wg.Wait()
		return err
	case <-ctx.Done():
		return model.ErrOverloaded
	case <-w.Closed():
		return model.ErrDraining
	}
}
