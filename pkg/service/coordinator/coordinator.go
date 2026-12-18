package coordinator

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"go.atoms.co/iox"
	"go.atoms.co/lib/chanx"
	"go.atoms.co/lib/contextx"
	"go.atoms.co/lib/log"
	"go.atoms.co/lib/mapx"
	"go.atoms.co/lib/mathx"
	"go.atoms.co/lib/metrics"
	"go.atoms.co/lib/net/location/go/location"
	"go.atoms.co/lib/net/session/go/session"
	"go.atoms.co/lib/randx"
	"go.atoms.co/lib/stringx"
	"go.atoms.co/lib/syncx"
	"go.atoms.co/lib/workqueue"
	"go.atoms.co/slicex"

	splitterpb "go.atoms.co/splitter/pb"
	splitterprivatepb "go.atoms.co/splitter/pb/private"
	"go.atoms.co/splitter/pkg/allocation"
	"go.atoms.co/splitter/pkg/core"
	"go.atoms.co/splitter/pkg/model"
	"go.atoms.co/splitter/pkg/storage"
	"go.atoms.co/splitter/pkg/util/sessionx"
)

const (
	// handleTimeout is the timeout for handle requests.
	handleTimeout = 5 * time.Second
	// leaseDuration is the duration of a consumer lease.
	leaseDuration = 40 * time.Second
	// newConsumerSuspendDuration is the duration we suspend a new consumer for to account for network unavailability during consumer startup.
	newConsumerSuspendDuration = 30 * time.Second
	maxLoad                    = model.Load(1 << 31)
	// loadTickerInterval defines the interval between load-related actions.
	loadTickerInterval = 10 * time.Minute
	// grantLogInterval defines how often grant state snapshots are logged.
	grantLogInterval = 5 * time.Minute
	// serviceTrackerPercentile defines the percentile values for service P2Quantile
	// TODO: (xuhui) make it part of service config if different services require different percentile.
	serviceTrackerPercentile = 0.75
)

var (
	numConsumers = metrics.NewTrackedGauge(
		metrics.NewGauge("co.atoms/splitter/coordinator_consumers", "Connected consumer status", slicex.CopyAppend(core.QualifiedServiceKeys, core.LocationKey)...),
	)
	numObservers = metrics.NewTrackedGauge(
		metrics.NewGauge("co.atoms/splitter/coordinator_observers", "Connected observer status", slicex.CopyAppend(core.QualifiedServiceKeys, core.LocationKey)...),
	)
	numAssignments = metrics.NewTrackedGauge(
		metrics.NewGauge("co.atoms/splitter/coordinator_assignments", "Assignment count", slicex.CopyAppend(core.QualifiedDomainKeys, core.GrantStateKey)...),
	)
	numShards = metrics.NewTrackedGauge(
		metrics.NewGauge("co.atoms/splitter/coordinator_shards", "Shard count", core.QualifiedDomainKeys...),
	)
	domainLoad = metrics.NewTrackedGauge(
		metrics.NewGauge("co.atoms/splitter/coordinator_domain_load", "Domain load", core.QualifiedDomainKeys...),
	)
	serviceLoadMetric = metrics.NewTrackedGauge(
		metrics.NewGauge("co.atoms/splitter/coordinator_service_load", "Service load", core.QualifiedServiceKeys...),
	)
	shardLoad = metrics.NewTrackedGauge(
		metrics.NewGauge("co.atoms/splitter/coordinator_shard_load", "Shard load", core.QualifiedShardKeys...),
	)
	shardScore = metrics.NewTrackedGauge(
		metrics.NewGauge("co.atoms/splitter/coordinator_shard_score", "Shard score", core.QualifiedShardKeys...),
	)
	numAssignmentsByLocation = metrics.NewTrackedGauge(
		metrics.NewGauge("co.atoms/splitter/coordinator_assignments_by_location", "Assignment by location", slicex.CopyAppend(core.QualifiedServiceKeys, core.LocationKey)...),
	)
	numLoadByLocation = metrics.NewTrackedGauge(
		metrics.NewGauge("co.atoms/splitter/coordinator_load_by_location", "Load by location", slicex.CopyAppend(core.QualifiedServiceKeys, core.LocationKey)...),
	)
	numLoadImbalanceByLocation = metrics.NewTrackedGauge(
		metrics.NewGauge("co.atoms/splitter/coordinator_load_imbalance_by_location", "Regional load imbalance by location", slicex.CopyAppend(core.QualifiedServiceKeys, core.LocationKey)...),
	)
	numPlacementByLocation = metrics.NewTrackedGauge(
		metrics.NewGauge("co.atoms/splitter/coordinator_placement_by_location", "Placement by location", slicex.CopyAppend(core.QualifiedServiceKeys, core.LocationKey)...),
	)
	numColocationByLocation = metrics.NewTrackedGauge(
		metrics.NewGauge("co.atoms/splitter/coordinator_colocation_by_location", "Colocation by location", slicex.CopyAppend(core.QualifiedServiceKeys, core.LocationKey)...),
	)
	numActions       = metrics.NewCounter("co.atoms/splitter/coordinator_actions", "Coordinator actions", slicex.CopyAppend(core.QualifiedServiceKeys, core.ActionKey, core.ResultKey)...)
	numExpired       = metrics.NewCounter("co.atoms/splitter/coordinator_expired_grants", "Coordinator expired grants", slicex.CopyAppend(core.QualifiedDomainKeys, core.ShardRegionKey)...)
	numActionLatency = metrics.NewHistogram("co.atoms/splitter/coordinator_action_latency", "Coordinator action latency", nil, slicex.CopyAppend(core.QualifiedServiceKeys, core.ActionKey)...)
	grantsDuration   = metrics.NewHistogram("co.atoms/splitter/coordinator_grant_duration", "Coordinator completed grants duration", core.GrantDurationBucketOptions, core.QualifiedDomainKeys...)
)

// Coordinator handles consumer connection and work allocation.
type Coordinator interface {
	iox.AsyncCloser

	Initialized() iox.RAsyncCloser

	// Connect handles connection of a consumer
	// Returns a channel with messages for the consumer or a logical error.
	Connect(ctx context.Context, sid session.ID, consumer location.Instance, in <-chan model.ConsumerMessage) (<-chan model.ConsumerMessage, error)

	// Handle is used to invoke a coordinator request.
	// Returns a response or a logical error.
	Handle(ctx context.Context, request HandleRequest) (*splitterprivatepb.CoordinatorHandleResponse, error)

	// Observe handles connection of an observer
	// Returns a channel with messages for the observer or a logical error.
	Observe(ctx context.Context, sid session.ID, observer location.Instance, in <-chan core.ObserverClientMessage) (<-chan core.ObserverServerMessage, error)

	Self() location.Instance
	Drain(timeout time.Duration)
}

type Option func(*coordinator)

func WithFastActivation() Option {
	return func(c *coordinator) {
		c.fastActivation = true
	}
}

func WithRefreshDelay(delay time.Duration) Option {
	return func(c *coordinator) {
		c.refreshDelay = delay
	}
}

// coordinator is responsible for managing a single service. It accepts incoming connections from consumers and
// distributes work among the consumers by assigning shards with leases.
type coordinator struct {
	iox.AsyncCloser

	self location.Instance

	// options
	fastActivation bool
	refreshDelay   time.Duration

	name   model.QualifiedServiceName
	tenant model.TenantInfo
	info   model.ServiceInfoEx
	cache  *storage.Cache

	consumers map[model.InstanceID]*consumerSession
	observers map[model.InstanceID]*observerSession
	alloc     *Allocation
	noLb      map[model.Shard]bool // shards excluded from load balancing
	cluster   *model.ClusterMap
	messages  chan *sessionx.Message[model.ConsumerMessage]
	out       chan core.ServiceStatusMessage

	tracker *loadTracker

	inject        chan func()
	grantLogQueue *workqueue.WorkQueue

	drain, initialized iox.AsyncCloser
}

func New(ctx context.Context, loc location.Location, service model.QualifiedServiceName, state core.State, updates <-chan core.Update, opts ...Option) (Coordinator, <-chan core.ServiceStatusMessage) {
	c := &coordinator{
		AsyncCloser:  iox.WithQuit(ctx.Done(), iox.NewAsyncCloser()),
		self:         location.NewNamedInstance("coordinator", loc),
		refreshDelay: leaseDuration,
		name:         service,
		cache:        storage.NewCache(),
		consumers:    map[model.InstanceID]*consumerSession{},
		observers:    map[model.InstanceID]*observerSession{},
		messages:     make(chan *sessionx.Message[model.ConsumerMessage], 1000),
		out:          make(chan core.ServiceStatusMessage, 100),

		tracker: newLoadTracker(time.Now(), serviceTrackerPercentile),

		inject:        make(chan func()),
		grantLogQueue: workqueue.New(1, 1),
		initialized:   iox.NewAsyncCloser(),
		drain:         iox.NewAsyncCloser(),
	}
	for _, opt := range opts {
		opt(c)
	}

	go c.init(core.NewServiceContext(context.Background(), service), state, updates)

	return c, c.out
}

func (c *coordinator) Initialized() iox.RAsyncCloser {
	return c.initialized
}

func (c *coordinator) Connect(ctx context.Context, sid session.ID, origin location.Instance, in <-chan model.ConsumerMessage) (<-chan model.ConsumerMessage, error) {
	ctx = core.NewServiceContext(ctx, c.name)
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

	return syncx.Txn1(ctx, c.txn, func() (<-chan model.ConsumerMessage, error) {
		wctx, cancel := contextx.WithQuitCancel(core.NewServiceContext(context.Background(), c.name), c.Closed())

		var keys []qualifiedDomainKeyWithName
		var err error

		opts := register.Options()
		if len(opts.DomainKeyNames()) > 0 {
			keys, err = c.findNamedKeys(opts.DomainKeyNames())
			if err != nil {
				return nil, fmt.Errorf("invalid canary named keys, %v: %w", err, model.ErrInvalid)
			}
		}

		s, out := c.connect(wctx, sid, origin, register, opts.CapacityLimit(), keys, in)

		// Refresh allocation rules on consumer connect if using named keys
		if len(s.consumer.Keys()) > 0 {
			c.refresh(ctx, 0)
		}
		c.allocate(ctx, time.Now(), false) // Allocate to assign work post connection

		go func() {
			defer cancel()
			<-s.connection.Closed()

			syncx.AsyncTxn(c.txn, func() {
				if cur, ok := c.consumers[s.consumer.ID()]; ok {
					if ok && cur.connection.Sid() == sid { // guard against race
						c.disconnect(wctx, "connection closed", cur)
					}
				}
			})
		}()
		return out, nil
	})
}

func (c *coordinator) Observe(ctx context.Context, sid session.ID, origin location.Instance, in <-chan core.ObserverClientMessage) (<-chan core.ObserverServerMessage, error) {
	ctx = core.NewServiceContext(ctx, c.name)
	msg, ok := chanx.TryRead(in, handleTimeout)
	if !ok {
		log.Errorf(ctx, "No observer registration message received")
		return nil, fmt.Errorf("no observer registration message received: %w", model.ErrInvalid)
	}

	if !msg.IsRegister() {
		log.Errorf(ctx, "expected observer registration message, got %v", msg)
		return nil, fmt.Errorf("invalid observer registration message: %w", model.ErrInvalid)
	}

	register, _ := msg.Register()

	return syncx.Txn1(ctx, c.txn, func() (<-chan core.ObserverServerMessage, error) {
		wctx, cancel := contextx.WithQuitCancel(core.NewServiceContext(context.Background(), c.name), c.Closed())

		s, out := c.observe(wctx, sid, origin, register, in)

		go func() {
			defer cancel()
			<-s.Closed()

			syncx.AsyncTxn(c.txn, func() {
				if cur, ok := c.observers[s.observer.ID()]; ok {
					if ok && cur.sid == sid { // guard against race
						c.disconnectObserver(wctx, "connection closed", cur)
					}
				}
			})
		}()

		return out, nil
	})
}

func (c *coordinator) Handle(ctx context.Context, req HandleRequest) (*splitterprivatepb.CoordinatorHandleResponse, error) {
	wctx, cancel := context.WithTimeout(core.NewServiceContext(ctx, c.name), handleTimeout)
	defer cancel()

	resp, err := c.handle(wctx, req)
	if err != nil {
		log.Infof(ctx, "Coordinator %v request %v failed: %v", c.self, req, err)
		return nil, err
	}
	return resp, nil
}

func (c *coordinator) Self() location.Instance {
	return c.self
}

func (c *coordinator) Drain(timeout time.Duration) {
	c.drain.Close()
	time.AfterFunc(timeout, c.Close)
}

func (c *coordinator) String() string {
	return fmt.Sprintf("%v[alloc=%v, #consumers=%v]", c.name, c.alloc, len(c.consumers))
}

func (c *coordinator) handle(ctx context.Context, req HandleRequest) (*splitterprivatepb.CoordinatorHandleResponse, error) {
	switch {
	case req.Proto.GetOperation() != nil:
		ret, err := c.handleOperationRequest(ctx, req.Proto.GetOperation())
		if err != nil {
			return nil, err
		}
		return NewHandleCoordinatorOperationResponse(ret), nil

	default:
		return nil, fmt.Errorf("invalid handle request: %v", req)
	}
}

func (c *coordinator) handleOperationRequest(ctx context.Context, op *splitterprivatepb.CoordinatorOperationRequest) (*splitterprivatepb.CoordinatorOperationResponse, error) {
	switch {
	case op.GetInfo() != nil:
		return c.handleServiceInfoRequest(ctx)

	case op.GetRestart() != nil:
		return c.handleServiceRestartRequest(ctx)

	case op.GetRevokeGrants() != nil:
		grants := map[model.InstanceID][]model.GrantID{}

		for _, cg := range op.GetRevokeGrants().GetGrants() {
			grants[model.InstanceID(cg.Consumer)] = slicex.Map(cg.Grants, stringx.FromString[model.GrantID])
		}

		return c.handleRevokeGrantsRequest(ctx, grants)

	case op.GetSync() != nil:
		return c.handleServiceSyncRequest(ctx)

	case op.GetSuspend() != nil:
		return c.handleConsumerSuspendRequest(ctx, model.InstanceID(op.GetSuspend().GetConsumerId()))

	case op.GetResume() != nil:
		return c.handleConsumerResumeRequest(ctx, model.InstanceID(op.GetResume().GetConsumerId()))

	case op.GetDrain() != nil:
		return c.handleConsumerDrainRequest(ctx, model.InstanceID(op.GetDrain().GetConsumerId()))

	default:
		return nil, fmt.Errorf("invalid operation request: %v", op)
	}
}

func (c *coordinator) connect(ctx context.Context, sid session.ID, origin location.Instance, register model.RegisterMessage, limit int, keys []qualifiedDomainKeyWithName, in <-chan model.ConsumerMessage) (*consumerSession, <-chan model.ConsumerMessage) {
	now := time.Now()

	consumer := NewConsumer(register.Consumer(), now, WithLimit(limit), withKeys(keys...), withMetadata(register.Metadata()))

	// Parse returning grants, active grants will be retained by the consumer
	var active []Grant
	for _, g := range register.Active() {
		grant, err := fromGrant(consumer)(g)
		if err != nil {
			log.Errorf(ctx, "Internal: invalid grant %v: %v", g, err)
			continue
		}
		active = append(active, grant)
	}

	var isNewConsumer bool
	if old, ok := c.consumers[consumer.ID()]; ok {
		log.Infof(ctx, "Consumer %v re-connected (session=%v) with #grants: %d. Disconnecting stale session", consumer, sid, len(active))
		c.disconnect(ctx, "reconnect", old)
		consumer.joined = old.consumer.joined
		if old.consumer.Joined().Add(newConsumerSuspendDuration).After(now) {
			isNewConsumer = true // treat this reconnecting consumer as a new consumer if it didn't serve its suspension
		}
	} else {
		log.Infof(ctx, "Consumer %v connected (session=%v) with #grants: %d", consumer, sid, len(active))
		isNewConsumer = true
	}

	connection, out := sessionx.NewConnection[model.ConsumerMessage](sid, consumer.Instance(), c, in, c.messages)
	s := &consumerSession{
		consumer:   consumer,
		connection: connection,
		origin:     origin,
	}
	c.consumers[consumer.ID()] = s

	lease := now.Add(leaseDuration)
	s.TrySend(ctx, model.NewExtend(lease)) // grants will be covered under this lease

	//TODO: (xuhui) 07/27/2026 revisit impact to services that set capacity.
	capacity := allocation.Load(int64(limit) * int64(defaultShardLoad)) // Set capacity shard limit * shard load (0 for no capacity)
	if capacity > 0 {
		log.Infof(ctx, "Consumer %v connected with non-zero capacity limit: %v", consumer, capacity)
	}

	if assigned, ok := c.alloc.Attach(allocation.NewWorker(consumer.instance.ID(), consumer), capacity, lease, active...); ok {
		for _, grant := range slices.Concat(assigned.Active, assigned.Allocated) {
			logGrantEvent(ctx, log.SevInfo, "Grant attached", grant, model.GrantAttached, nil, toGrantState(grant.State, grant.Mod).Enum(), s)
		}
		if len(assigned.Active) > 0 {
			s.TrySend(ctx, model.NewAssign(slicex.Map(assigned.Active, toGrant)...))
		}
		if len(assigned.Allocated) > 0 {
			s.TrySend(ctx, model.NewAssign(slicex.Map(assigned.Allocated, toGrant)...))
		}
	}

	if isNewConsumer && len(active) == 0 && !c.fastActivation {
		// suspending a new consumer so it's not allocated grants immediately
		c.alloc.Suspend(consumer.instance.ID())
	}

	// Send full cluster to the consumer
	if !s.TrySend(ctx, model.NewClusterMessage(model.NewClusterSnapshot(c.cluster.ID(), c.cluster.Assignments(), c.alloc.Units()))) {
		log.Errorf(ctx, "Internal: failed to send initial cluster map to consumer: %v. Closing", s)
		connection.Disconnect()
	}

	return s, out
}

func (c *coordinator) findNamedKeys(named []model.DomainKeyName) ([]qualifiedDomainKeyWithName, error) {
	domains := mapx.New(c.info.Domains(), func(d model.Domain) model.DomainName {
		return d.ShortName()
	})

	return slicex.TryMap(named, func(name model.DomainKeyName) (qualifiedDomainKeyWithName, error) {
		d, ok := domains[name.Domain]
		if !ok {
			return qualifiedDomainKeyWithName{}, fmt.Errorf("unknown domain: %v", name.Domain)
		}
		first, ok := slicex.First(d.Config().NamedDomainKeys(), func(key model.NamedDomainKey) bool {
			return key.Name == name.Name
		})
		if !ok {
			return qualifiedDomainKeyWithName{}, fmt.Errorf("unknown named key: %v", name)
		}
		return qualifiedDomainKeyWithName{
			key:  model.QualifiedDomainKey{Domain: d.Name(), Key: first.Key},
			name: name,
		}, nil
	})
}

func (c *coordinator) findUnitDomains() map[model.Shard]bool {
	units := slicex.MapIf(c.info.Domains(), func(d model.Domain) (model.Shard, bool) {
		if d.Type() == model.Unit {
			return model.Shard{Domain: d.Name(), Type: model.Unit}, true
		}
		return model.Shard{}, false
	})
	return slicex.NewSet(units...)
}

func (c *coordinator) disconnect(ctx context.Context, reason string, consumers ...*consumerSession) {
	for _, s := range consumers {
		log.Infof(ctx, "Disconnecting consumer (reason: %v): %v", reason, s)
		c.recordAction(ctx, "disconnect", "ok")

		if c.alloc.Detach(s.consumer.ID()) {
			assigned := c.alloc.Assigned(s.ID())
			if len(assigned.Active) > 0 || len(assigned.Allocated) > 0 {
				log.Warnf(ctx, "Detached consumer %v with %v active and %v allocated domains", s.consumer, len(assigned.Active), len(assigned.Allocated))
			}
		} // else: already detached

		if len(s.consumer.Keys()) > 0 {
			// Refresh allocation rules on disconnect if using named keys
			c.refresh(ctx, 0)
		}

		s.connection.Disconnect()
		delete(c.consumers, s.consumer.ID())
	}
}

func (c *coordinator) observe(ctx context.Context, sid session.ID, origin location.Instance, register core.ObserverRegisterMessage, in <-chan core.ObserverClientMessage) (*observerSession, <-chan core.ObserverServerMessage) {
	now := time.Now()

	service, _ := register.Service()
	observer := newObserver(register.Observer(), service, now)

	if old, ok := c.observers[observer.ID()]; ok {
		log.Infof(ctx, "Observer %v re-connected (session=%v). Disconnecting stale session", observer, sid)
		c.disconnectObserver(ctx, "reconnect", old)
	} else {
		log.Infof(ctx, "Observer %v connected (session=%v)", observer, sid)
	}

	out := make(chan core.ObserverServerMessage, 100)

	s := newObserverSession(sid, observer, out, origin, in)
	c.observers[observer.ID()] = s

	clusterSnapshot := model.NewClusterSnapshot(c.cluster.ID(), c.cluster.Assignments(), c.alloc.Units())

	if !c.mustSendToObserver(ctx, s, core.NewObserverClusterMessage(clusterSnapshot)) {
		log.Errorf(ctx, "Failed to send initial cluster snapshot to observer: %v", s)
	}

	return s, out
}

func (c *coordinator) disconnectObserver(ctx context.Context, reason string, observers ...*observerSession) {
	for _, s := range observers {
		log.Infof(ctx, "Disconnecting observer (reason: %v): %v", reason, s.observer)
		c.recordAction(ctx, "observer/disconnect", "ok")

		s.Disconnect()
		delete(c.observers, s.observer.ID())
	}
}

func (c *coordinator) init(ctx context.Context, state core.State, updates <-chan core.Update) {
	defer c.Close()
	defer c.drain.Close()
	defer c.initialized.Close()
	defer c.grantLogQueue.Close()

	start := time.Now()

	c.cache.Restore(core.NewSnapshot(state))

	tenant, ok := c.cache.Tenant(c.name.Tenant)
	if !ok {
		log.Errorf(ctx, "Internal: invalid state for coordinator, tenant not found %v/%v", c.name, c.self)
		return
	}
	c.tenant = tenant

	info, ok := c.cache.Service(c.name)
	if !ok {
		log.Errorf(ctx, "Internal: invalid state for coordinator, service not found %v/%v", c.name, c.self)
		return
	}
	c.info = info

	delay := leaseDuration
	if c.fastActivation {
		delay = 0
	}

	now := time.Now()
	c.restoreLoadTrackers(ctx, now)

	c.alloc = newAllocation(c.self.ID(), tenant, info, c.cache.Placements(c.name.Tenant), c.tracker, now.Add(delay))
	c.noLb = c.findUnitDomains()
	c.cluster = model.NewClusterMap(model.NewClusterID(c.self, now), c.alloc.Units())

	model.LogCoordinatorStarted(ctx, log.SevInfo, "Coordinator started")
	log.Infof(ctx, "Coordinator %v/%v initialized, #shards=%v", c.name, c.self, c.alloc.Size())
	c.recordAction(ctx, "init", "ok")
	c.recordActionLatency(ctx, "init", start)
	c.logGrants(ctx)
	c.initialized.Close()

	c.process(ctx, updates)

	// Close consumer connections
	for _, s := range c.consumers {
		s.connection.Disconnect()
	}

	// Close observer connections
	for _, s := range c.observers {
		s.Disconnect()
	}

	log.Infof(ctx, "Coordinator %v/%v closed", c.name, c.self)
}

func (c *coordinator) restoreLoadTrackers(ctx context.Context, now time.Time) {
	service, ok := c.cache.Service(c.name)
	if !ok || !service.Service().Config().TrackLoad() {
		return
	}

	status, ok := c.cache.ServiceStatus(c.name)
	if !ok {
		return
	}
	resetActive := !status.Load().HasTrackerSnapshot()
	serviceTracker, err := restoreServiceLoadTracker(now, status.Load(), serviceTrackerPercentile)
	if err != nil {
		log.Warnf(ctx, "Failed to restore service load tracker for service %v, err=%v", c.name, err)
		c.tracker.service = newServiceLoadTracker(now, serviceTrackerPercentile)
		resetActive = true
	} else {
		c.tracker.service = serviceTracker
	}

	for _, info := range status.Load().Domains() {
		tracker, err := restoreDomainLoadTracker(info)
		if err != nil {
			log.Warnf(ctx, "Failed to restore domain load tracker of domain %s for service %v, err=%v", info.DomainName(), c.name, err)
			continue
		}
		qdn := model.QualifiedDomainName{Service: c.name, Domain: info.DomainName()}
		if _, ok := c.cache.Domain(qdn); ok {
			c.tracker.domains[qdn] = tracker
		}
	}
	if resetActive {
		c.tracker.resetActive(now, serviceTrackerPercentile)
	}
}

func (c *coordinator) process(ctx context.Context, updates <-chan core.Update) {
	defer c.Close()
	defer c.resetMetrics(ctx)

	ticker := time.NewTicker(10*time.Second + randx.Duration(time.Second))
	defer ticker.Stop()

	cluster := time.NewTicker(100*time.Millisecond + randx.Duration(50*time.Millisecond))
	defer cluster.Stop()

	loadTicker := time.NewTicker(loadTickerInterval + randx.Duration(10*time.Second))
	defer loadTicker.Stop()

	grantLogTicker := time.NewTicker(grantLogInterval + randx.Duration(time.Second))
	defer grantLogTicker.Stop()

	var broadcast bool

steady:
	for {
		select {
		case msg := <-c.messages:

			now := time.Now()

			s, ok := c.consumers[msg.Instance.ID()]
			if !ok || msg.Sid != s.connection.Sid() {
				if c.handleStaleReleased(ctx, msg) {
					broadcast = true
					break
				}
				log.Infof(ctx, "Ignoring stale message from consumer session %v: %v", msg.Sid, msg)
				break
			}
			c.handleConsumerMessage(ctx, s, msg.Msg)

			broadcast = true // possible change

			c.recordActionLatency(ctx, "consumer_message", now)

		case upd := <-updates:
			// (1) Refresh allocation, (2) allocate, (3) broadcast cluster change

			now := time.Now()
			trackLoad := c.info.Service().Config().TrackLoad()

			if err := c.cache.Update(upd, false); err != nil {
				log.Errorf(ctx, "Internal: invalid state update %v", err)
				return
			}

			tenant, ok := c.cache.Tenant(c.name.Tenant)
			if !ok {
				log.Errorf(ctx, "Internal: coordinator tenant not present in updated state. Closing")
				return
			}
			c.tenant = tenant

			info, ok := c.cache.Service(c.name)
			if !ok {
				log.Errorf(ctx, "Internal: coordinator service not present in updated state. Closing")
				return
			}
			c.info = info

			if trackLoad != info.Service().Config().TrackLoad() {
				// TrackLoad changed
				c.tracker = newLoadTracker(now, serviceTrackerPercentile)
			}

			oldShards := c.alloc.Units()

			c.refresh(ctx, c.refreshDelay)
			c.allocate(ctx, time.Now(), false)

			newShards := c.alloc.Units()
			var bopts []broadcastOption
			if !maps.Equal(slicex.NewSet(oldShards...), slicex.NewSet(newShards...)) {
				// Send list of shards if shards have changed.
				bopts = append(bopts, withSendingShards(newShards))
				c.broadcast(ctx, bopts...)
			}

			c.recordActionLatency(ctx, "tenant_update", now)

		case <-ticker.C:
			// (1) Send lease updates, (2) disconnect unhealthy consumers, (3) allocate
			// (4) broadcast cluster changes (5) emit metrics

			now := time.Now()
			lease := now.Add(leaseDuration)

			verbose := c.info.Service().Operational().VerboseLogging()

			var unhealthy []*consumerSession
			for _, s := range c.consumers {
				s.verbose = verbose
				if !s.connection.Send(ctx, model.NewExtend(lease)) {
					unhealthy = append(unhealthy, s)
					continue
				}
				c.alloc.Extend(s.consumer.ID(), lease)
				if c.shouldResumeSuspended(s, now) {
					// resume a new consumer that was suspended on connection
					c.alloc.Resume(s.consumer.ID())
				}
			}
			c.disconnect(ctx, "unhealthy", unhealthy...)
			c.allocate(ctx, now, true)
			c.emitMetrics(ctx)

			c.recordActionLatency(ctx, "tick", now)

		case <-loadTicker.C:
			now := time.Now()
			c.removeTrackerIfDomainRemoved(ctx)

			service, ok := c.cache.Service(c.name)
			if !ok {
				log.Errorf(ctx, "Internal: invalid state for coordinator, service not found %v/%v", c.name, c.self)
				return
			}

			if !service.Info().Service().Config().TrackLoad() {
				log.Infof(ctx, "Load tracking for service %v is not enabled, skipping.", c.name)
				break
			}

			c.rotateTrackerAndRefreshIfNeeded(ctx, now)

			// (1) emit domain load and shard load metrics
			c.emitLoadMetrics(ctx)

			// (2) report load to leader to persist information
			serviceLoad := c.tracker.snapshot(c.name)
			serviceStatus := core.NewServiceStatusMessage(serviceLoad)
			select {
			case c.out <- serviceStatus:
			default:
				log.Warnf(ctx, "Skipping status update from coordinator %v to leader: outbound buffer full", c.self)
			}

			// (3) Record action latency
			c.recordActionLatency(ctx, "tick/load", now)

		case <-grantLogTicker.C:
			c.logGrants(ctx)

		case <-cluster.C:
			// (1) Broadcast cluster changes

			now := time.Now()

			if broadcast {
				c.broadcast(ctx)
				broadcast = false // wait for possible change
			}

			c.recordActionLatency(ctx, "tick/cluster", now)

		case fn := <-c.inject:
			fn()

		case <-c.drain.Closed():
			break steady

		case <-c.Closed():
			return
		}
	}

	log.Infof(ctx, "Coordinator %v draining, #consumer=%v", c.self, len(c.consumers))
}

func (c *coordinator) rotateTrackerAndRefreshIfNeeded(ctx context.Context, now time.Time) {
	if !c.tracker.rotateIfNeeded(now, serviceTrackerPercentile) {
		return
	}

	c.refresh(ctx, c.refreshDelay)
}

func (c *coordinator) refresh(ctx context.Context, delay time.Duration) {
	now := time.Now()

	// Check if using named keys
	var isKeys bool
	var keys []model.QualifiedDomainKey
	for _, worker := range c.alloc.Workers() {
		if worker.State != allocation.Attached {
			continue
		}
		if len(worker.Instance.Data.Keys()) > 0 {
			isKeys = true
			keys = append(keys, worker.Instance.Data.Keys()...)
		}
	}

	// Compute named shards
	var namedShards []model.Shard
	if isKeys {
		for _, work := range c.alloc.Work() {
			if slices.ContainsFunc(keys, work.Unit.Contains) {
				namedShards = append(namedShards, work.Unit)
			}
		}
	}

	upd, rejected := updateAllocation(c.alloc, c.tenant, c.info, namedShards, c.cache.Placements(c.name.Tenant), c.tracker, now.Add(delay))
	c.alloc = upd
	c.noLb = c.findUnitDomains()

	for _, g := range rejected {
		s := c.consumers[g.Worker]
		logGrantEvent(ctx, log.SevInfo, "Grant released during allocation refresh", g, model.GrantReleased, toGrantState(g.State, g.Mod).Enum(), nil, s, logReason("refresh"))
		c.mustSend(ctx, s, model.NewRevoke(toGrant(g)))
	}
}

func (c *coordinator) shouldResumeSuspended(s *consumerSession, now time.Time) bool {
	worker, ok := c.alloc.Worker(s.consumer.ID())
	return ok && worker.State == allocation.Suspended && s.consumer.Joined().Add(newConsumerSuspendDuration).Before(now) && !s.draining && !s.suspended
}

func (c *coordinator) allocate(ctx context.Context, now time.Time, loadbalance bool) {
	defer c.recordActionLatency(ctx, "allocate", time.Now()) // uses actual current time (vs _now_ param) for latency recording

	// (1) Expire, Allocate and LoadBalance. If any worker cannot handle the update
	// they are disconnected. If an assignment fails, the grant is immediately released.

	promoted, expired := c.alloc.Expire(now)
	c.recordDeletedGrants(ctx, now, expired...)
	for _, grant := range expired {
		grantCtx := ctx
		if consumer, _, ok := c.cluster.Grant(grant.ID); ok {
			grantCtx = model.NewConsumerContext(grantCtx, consumer)
		}
		logGrantEvent(grantCtx, log.SevWarn, "Grant expired", grant, model.GrantExpired, toGrantState(grant.State, grant.Mod).Enum(), nil, nil)
	}

	// record expirations. In steady state, they should not happen.
	for _, promote := range promoted {
		numExpired.Increment(ctx, 1, slicex.CopyAppend(core.QualifiedDomainTags(promote.Unit.Domain), core.ShardRegionTag(promote.Unit.Region))...)
	}

	grants := c.alloc.Allocate(now)

	// Assign and allocate grants before load balancing
	// TODO(jhhurwitz): 06/11/2024 We should consider not assigning grants we know will be moved during load-balancing. Rather assign to the final destination only.
	c.assign(ctx, now, grants...)
	c.promote(ctx, promoted...)

	if loadbalance && !c.disableLoadBalance(ctx) {
		// Revoke and allocate

		if move, load, ok := c.loadBalance(ctx, now); ok {
			// Revoke from source worker, on failure, lease will run out
			from := c.consumers[move.From.Worker]
			logGrantEvent(ctx, log.SevInfo, "Revoked grant", move.From, model.GrantRevoked, model.ActiveGrantState.Enum(), toGrantState(move.From.State, move.From.Mod).Enum(), from, logReason("move"))
			if !c.mustSend(ctx, from, model.NewRevoke(toGrant(move.From))) {
				log.Errorf(ctx, "Failed to send revoke for move %v to consumer: %v. Disconnected", move, from)
			}

			// Allocate to destination worker, on failure, release allocation
			to := c.consumers[move.To.Worker]
			logGrantEvent(ctx, log.SevInfo, "Assigned new grant", move.To, model.GrantAssigned, nil, toGrantState(move.To.State, move.To.Mod).Enum(), to, logReason("move"))
			if !c.mustSend(ctx, to, model.NewAssign(toGrant(move.To))) {
				log.Errorf(ctx, "Failed to send allocate for move %v to consumer: %v. Disconnected", move, to)
				if released, ok, _, _ := c.alloc.Release(move.To, now); ok {
					logGrantEvent(ctx, log.SevInfo, "Released grant after failed assignment", released, model.GrantReleased, toGrantState(released.State, released.Mod).Enum(), nil, to, logReason("move"))
				}
			}

			logGrantEvent(ctx, log.SevInfo, "Initiated grant move", move.From, "", model.ActiveGrantState.Enum(), toGrantState(move.From.State, move.From.Mod).Enum(), from, log.String("from_worker", string(move.From.Worker)), log.String("to_worker", string(move.To.Worker)), log.String("from_grant", string(move.From.ID)), log.String("to_grant", string(move.To.ID)), log.Stringer("load", load))
			c.recordAction(ctx, "move", "ok")
		}
	}

	// broadcast cluster changes
	c.broadcast(ctx)

	log.Infof(ctx, "Allocation %v: %v", c.name, c.alloc)
}

func (c *coordinator) loadBalance(ctx context.Context, now time.Time) (allocation.Move[model.Shard, model.ConsumerID], allocation.AdjustedLoad, bool) {
	defer c.recordActionLatency(ctx, "loadbalance", time.Now()) // uses actual current time (vs _now_ param) for latency recording

	// TODO(jump.c) 8/30/2024: Besides unit domains, load balancing should not move shards that have been recently assigned
	return c.alloc.LoadBalance(now, c.noLb)
}

func (c *coordinator) disableLoadBalance(ctx context.Context) bool {
	switch c.info.Service().Operational().LoadBalanceMode() {
	case model.LoadBalanceModeDisabled:
		return true
	case model.LoadBalanceModeDisabledDuringDeployment:
		versions := mapx.MapToSlice(c.consumers, func(k model.InstanceID, v *consumerSession) string {
			return v.consumer.metadata.Version()
		})
		if len(slicex.NewSet(versions...)) > 1 {
			c.recordAction(ctx, "lb-disabled", "ok")
			return true
		}
	}
	return false
}

func (c *coordinator) assign(ctx context.Context, now time.Time, grants ...Grant) {
	if len(grants) == 0 {
		return
	}

	// (1) Assign all grants, if possible. Release un-assignable grants.

	for _, grant := range grants {
		s, ok := c.consumers[grant.Worker]
		logGrantEvent(ctx, log.SevInfo, "Assigned new grant", grant, model.GrantAssigned, nil, toGrantState(grant.State, grant.Mod).Enum(), s)
		if !ok {
			if released, ok, _, _ := c.alloc.Release(grant, now); ok {
				logGrantEvent(ctx, log.SevInfo, "Released grant after failed assignment", released, model.GrantReleased, toGrantState(released.State, released.Mod).Enum(), nil, s)
			}
			continue
		}

		if !c.mustSend(ctx, s, model.NewAssign(toGrant(grant))) {
			log.Errorf(ctx, "Failed to send assignment for grant %v to consumer: %v. Disconnected", grant, s)

			if released, ok, _, _ := c.alloc.Release(grant, now); ok {
				logGrantEvent(ctx, log.SevInfo, "Released grant after failed assignment", released, model.GrantReleased, toGrantState(released.State, released.Mod).Enum(), nil, s)
			}
			c.recordAction(ctx, "assign", "failed")
			continue
		}
		c.recordAction(ctx, "assign", "ok")
	}
}

func (c *coordinator) promote(ctx context.Context, grants ...Grant) {
	if len(grants) == 0 {
		return
	}

	// (1) Promote all grants, if possible, otherwise leave grant as is.

	for _, grant := range grants {
		s, ok := c.consumers[grant.Worker]
		fromState := toGrantState(allocation.Allocated, grant.Mod)
		logGrantEvent(ctx, log.SevInfo, "Promoted new grant", grant, model.GrantPromoted, fromState.Enum(), toGrantState(grant.State, grant.Mod).Enum(), s)
		if !ok {
			continue
		}

		if !c.mustSend(ctx, s, model.NewPromote(toGrant(grant))) {
			log.Errorf(ctx, "Failed to send promotion for grant %v to consumer: %v. Disconnected", grant, s)
			c.recordAction(ctx, "promote", "failed")
			continue
		}
		c.recordAction(ctx, "promote", "ok")
	}
}

func (c *coordinator) handleConsumerMessage(ctx context.Context, s *consumerSession, m model.ConsumerMessage) {
	msg, ok := m.ClientMessage()
	if !ok {
		log.Errorf(ctx, "Internal: unexpected message: %v", m)
		c.disconnect(ctx, "invalid message", s)
		return
	}

	switch {
	case msg.IsDeregister():
		deregister, _ := msg.Deregister()
		c.handleDeregister(ctx, s, deregister)

	case msg.IsUpdate():
		update, _ := msg.Update()
		c.handleUpdate(ctx, s, update)

	case msg.IsReleased():
		released, _ := msg.Released()
		c.handleReleased(ctx, s, released)

	case msg.IsRevoke():
		revoke, _ := msg.Revoke()
		c.handleRevoke(ctx, s, revoke)

	case msg.IsStatus():
		status, _ := msg.Status()
		c.handleStatus(ctx, status)

	default:
		log.Errorf(ctx, "Internal: unexpected consumer message: %v", msg)
	}
}

func (c *coordinator) handleDeregister(ctx context.Context, s *consumerSession, deregister model.DeregisterMessage) {
	log.Infof(ctx, "Received de-register from consumer %v", s)

	// (1) Mark worker as suspended to prevent new work.

	s.draining = true
	c.alloc.Suspend(s.consumer.ID())

	// (2) Revoke all active grants. The coordinator sends out new assignments only on Active grants,
	// so Allocated grants can just be released. Revoked assignments are already in progress.

	now := time.Now()

	assigned := c.alloc.Assigned(s.consumer.ID())
	for _, g := range assigned.Allocated {
		if released, ok, _, _ := c.alloc.Release(g, now); ok {
			logGrantEvent(ctx, log.SevInfo, "Release allocated grant", released, model.GrantReleased, toGrantState(released.State, released.Mod).Enum(), nil, s, logReason("deregister"))
			c.recordDeletedGrants(ctx, now, released)
		}
	}
	if len(assigned.Active) > 0 {
		revoked, _ := c.alloc.Revoke(s.consumer.ID(), now, assigned.Active...)
		for _, g := range revoked {
			logGrantEvent(ctx, log.SevInfo, "Grant revoked", g, model.GrantRevoked, model.ActiveGrantState.Enum(), toGrantState(g.State, g.Mod).Enum(), s, logReason("deregister"))
		}
		if !c.mustSend(ctx, s, model.NewRevoke(slicex.Map(revoked, toGrant)...)) {
			log.Errorf(ctx, "Failed to revoke %v grants for worker: %v. Disconnected", len(assigned.Active), s)
			return
		}
	}

	// (3) If no grants, disconnect immediately. Otherwise, wait for last release or expiration.

	if assigned.IsEmpty() {
		c.disconnect(ctx, "no grant deregister", s) // no grants, safe to disconnect
		c.alloc.Remove(s.consumer.ID())
		return
	}

	// (4) Allocate unassigned grants
	c.allocate(ctx, time.Now(), false)

	log.Infof(ctx, "Deregistered consumer %v with %v active grants", s, len(assigned.Active))
}

func (c *coordinator) handleRevoke(ctx context.Context, s *consumerSession, revoke model.RevokeMessage) {
	log.Info(log.NewContext(ctx, log.Stringer("consumer", s), log.Int("grants", len(revoke.Grants()))), "Received revoke")

	instanceId := s.consumer.instance.Instance().ID()
	grants := map[model.InstanceID][]model.GrantID{
		instanceId: slicex.Map(revoke.Grants(), model.Grant.ID),
	}
	c.revokeGrants(ctx, grants)
}

func (c *coordinator) handleReleased(ctx context.Context, s *consumerSession, released model.ReleasedMessage) {
	log.Info(log.NewContext(ctx, log.Stringer("consumer", s), log.Stringer("released", released), log.Int("grants", len(released.Grants()))), "Received released")

	// (1) Release relinquished grants. Check deregister status

	promoted := c.release(ctx, s.consumer.ID(), s, released.Grants())

	if s.draining && c.alloc.Assigned(s.consumer.ID()).IsEmpty() {
		c.disconnect(ctx, "complete deregister", s)
		c.alloc.Remove(s.consumer.ID())
	}

	// (2) Promote grants, if any

	c.promote(ctx, promoted...)
	c.broadcast(ctx)
}

// handleStaleReleased releases grants relinquished by a consumer session that has since disconnected,
// so they don't wait for their lease to expire. Returns false if msg is not a Released message.
func (c *coordinator) handleStaleReleased(ctx context.Context, msg *sessionx.Message[model.ConsumerMessage]) bool {
	cm, ok := msg.Msg.ClientMessage()
	if !ok || !cm.IsReleased() {
		return false
	}
	released, _ := cm.Released()
	log.Info(log.NewContext(ctx, log.String("sid", string(msg.Sid)), log.Stringer("instance", msg.Instance), log.Int("grants", len(released.Grants()))), "Received released from disconnected consumer session")

	c.promote(ctx, c.release(ctx, msg.Instance.ID(), nil, released.Grants())...)
	return true
}

// release releases the given grants of the worker and returns the grants promoted in their place.
func (c *coordinator) release(ctx context.Context, worker model.InstanceID, s *consumerSession, grants []model.Grant) []Grant {
	now := time.Now()

	var promoted []Grant
	for _, g := range grants {
		grant, err := fromWorkerGrant(worker)(g)
		if err != nil {
			log.Errorf(ctx, "Internal: invalid grant %v: %v", g, err)
			continue
		}
		r, isReleased, promo, isPromoted := c.alloc.Release(grant, now)
		if isReleased {
			logGrantEvent(ctx, log.SevInfo, "Grant released", r, model.GrantReleased, toGrantState(r.State, r.Mod).Enum(), nil, s)
			c.recordDeletedGrants(ctx, now, r)
		}
		if isPromoted {
			promoted = append(promoted, promo)
		}
	}
	return promoted
}

func (c *coordinator) handleUpdate(ctx context.Context, s *consumerSession, update model.UpdateMessage) {
	ug := update.Grant()
	log.Info(log.NewContext(ctx, append(shardLogFields(ug.Shard()), log.Stringer("consumer", s), log.String("grant", string(ug.ID())), log.Stringer("state", ug.State()))...), "Received update")

	// (1) Update internal grant modifier and notify affected grant targets

	g, err := fromGrant(s.consumer)(update.Grant())
	if err != nil {
		log.Errorf(ctx, "Internal: invalid grant %v: %v", g, err)
		return
	}

	var fromState *model.GrantState
	if current, ok := findAssignedGrant(c.alloc, g); ok {
		fromState = toGrantState(current.State, current.Mod).Enum()
	}

	if !c.alloc.Modify(s.consumer.ID(), g) {
		log.Warnf(ctx, "Unable to modify grant %v", g)
		return
	}

	logGrantEvent(ctx, log.SevInfo, "Grant state updated", g, model.GrantUpdated, fromState, toGrantState(g.State, g.Mod).Enum(), s)

	id, transition, ok := c.alloc.Transition(g)
	if !ok {
		log.Warnf(ctx, "Unable to find buddy for grant %v", g)
		return
	}

	t, ok := c.consumers[id]
	if !ok {
		log.Warnf(ctx, "Buddy grant owner %v not currently connected for transition grant %v", id, transition)
		return
	}

	if !c.mustSend(ctx, t, model.NewNotify(update.Grant(), toGrant(transition))) {
		log.Errorf(ctx, "Failed to send notify for grant %v for target %v on session %v. Disconnected", g, transition, t)
		c.recordAction(ctx, "notify", "failed")
		return
	}
	c.recordAction(ctx, "notify", "ok")
}

func (c *coordinator) handleStatus(ctx context.Context, status model.StatusMessage) {
	switch {
	case status.HasLoad():
		for _, load := range status.Load().Shards() {
			_, grantInfo, ok := c.cluster.Grant(load.ID())
			if !ok {
				log.Errorf(ctx, "Failed to get grant info for %v: %v", load.ID(), load)
				continue
			}
			shard := grantInfo.Shard()
			if c.name != shard.Domain.Service {
				log.Errorf(ctx, "Coordinator for service %v received load for service %v.", c.name, shard.Domain.Service)
				continue
			}

			domain, ok := c.cache.Domain(shard.Domain)
			if !ok {
				log.Errorf(ctx, "Failed to find domain %v", shard.Domain)
				continue
			}

			service, ok := c.cache.Service(domain.Name().Service)
			if !ok {
				log.Infof(ctx, "Failed to find service %v", domain.Name().Service)
				continue
			}

			if !service.Info().Service().Config().TrackLoad() {
				log.Infof(ctx, "TrackLoad for service %v is not enabled, skipping", domain.Name().Service)
				continue
			}

			if load.Load() < model.Load(0) || load.Load() > maxLoad {
				log.Warnf(ctx, "Load %v is out of range [0, %v]", load.Load(), maxLoad)
				continue
			}

			c.tracker.add(time.Now(), shard, load.Load())
		}

	default:
		log.Warnf(ctx, "Unknown status message: %v", status)
	}
}

type broadcastOpts struct {
	sendShards bool
	shards     []model.Shard
}

type broadcastOption func(opts *broadcastOpts)

func withSendingShards(shards []model.Shard) broadcastOption {
	return func(opt *broadcastOpts) {
		opt.sendShards = true
		opt.shards = shards
	}
}

func (c *coordinator) broadcast(ctx context.Context, bopts ...broadcastOption) {
	defer c.recordActionLatency(ctx, "broadcast", time.Now())

	var opts broadcastOpts
	for _, opt := range bopts {
		opt(&opts)
	}

	// (1) Compute difference, if any

	var assigned []model.Assignment
	var updated []model.GrantInfo
	var unassigned []model.GrantID
	var removed []model.ConsumerID

	for _, info := range c.alloc.Workers() {
		consumer := info.Instance.Data
		grants := c.alloc.Assigned(info.ID())

		if _, old, ok := c.cluster.Consumer(info.ID()); ok {
			present := map[model.GrantID]bool{}

			var fresh []model.GrantInfo

			for _, list := range [][]Grant{grants.Allocated, grants.Active, grants.Revoked} {
				for _, g := range list {
					ginfo := toGrantInfo(g)
					if _, prior, ok := c.cluster.Grant(g.ID); ok && !ginfo.Equals(prior) {
						updated = append(updated, ginfo)
					} else if !ok {
						fresh = append(fresh, ginfo)
					} // else: unchanged

					present[g.ID] = true
				}
			}

			for _, ginfo := range old {
				if !present[ginfo.ID()] {
					unassigned = append(unassigned, ginfo.ID())
				}
			}

			if len(fresh) > 0 {
				assigned = append(assigned, model.NewAssignment(consumer.instance, fresh...))
			}
			continue
		} // else: new consumer. Add assignment regardless of any grants

		current := slicex.Map(grants.Allocated, toGrantInfo)
		current = append(current, slicex.Map(grants.Active, toGrantInfo)...)
		current = append(current, slicex.Map(grants.Revoked, toGrantInfo)...)

		assigned = append(assigned, model.NewAssignment(consumer.instance, current...))
	}
	for _, consumer := range c.cluster.Consumers() {
		if _, ok := c.alloc.Worker(consumer.ID()); !ok {
			removed = append(removed, consumer.ID())
		}
	}

	// (2) If anything changed, emit update

	if len(assigned)+len(updated)+len(unassigned)+len(removed) == 0 && !opts.sendShards {
		return
	}

	var copts []model.ClusterChangeOption
	if opts.sendShards {
		copts = append(copts, model.WithClusterChangeShards(opts.shards...))
	}

	change := model.NewClusterChange(c.cluster.ID().Next(time.Now()), assigned, updated, unassigned, removed, copts...)
	upd, err := model.UpdateClusterMap(ctx, c.cluster, change)
	if err != nil {
		log.Errorf(ctx, "Internal: failed to update cluster map: %v. Draining the coordinator.", err)
		c.recordAction(ctx, "update-cluster-map", "failed")
		c.Drain(20 * time.Second)
		return
	}

	c.cluster = upd

	msg := model.NewClusterMessage(change)
	for _, s := range c.consumers {
		c.mustSend(ctx, s, msg)
	}

	if len(c.observers) > 0 {
		observeMsg := core.NewObserverClusterMessage(change)
		for _, observer := range c.observers {
			c.mustSendToObserver(ctx, observer, observeMsg)
		}
	}

	log.Infof(ctx, "Sent cluster update %v/%v: %v", c.name, c.alloc, c.cluster.ID())
}

func (c *coordinator) handleServiceInfoRequest(ctx context.Context) (*splitterprivatepb.CoordinatorOperationResponse, error) {
	infos, snapshot, err := syncx.Txn2(ctx, c.txn, func() ([]core.ConsumerInfo, model.ClusterSnapshot, error) {
		infos := mapx.MapValues(c.consumers, func(s *consumerSession) core.ConsumerInfo {
			return core.NewConsumerInfo(s.consumer.Instance(), s.consumer.Joined(), s.consumer.KeyNames(), s.consumer.limit)
		})
		snapshot := model.WrapClusterSnapshot(&splitterpb.ClusterMessage_Snapshot{
			Assignments: slicex.Map(c.cluster.Assignments(), model.UnwrapAssignment),
			Origin:      location.UnwrapInstance(c.cluster.ID().Origin),
		})
		return infos, snapshot, nil
	})
	if err != nil {
		return nil, err
	}
	consumers := slicex.Map(infos, core.ConsumerInfo.Instance)
	return &splitterprivatepb.CoordinatorOperationResponse{
		Resp: &splitterprivatepb.CoordinatorOperationResponse_Info{
			Info: &splitterprivatepb.CoordinatorInfoResponse{
				Consumers: slicex.Map(consumers, model.UnwrapInstance),
				Snapshot:  model.UnwrapClusterSnapshot(snapshot),
				Infos:     slicex.Map(infos, core.UnwrapConsumerInfo),
			},
		},
	}, nil
}

func (c *coordinator) handleServiceRestartRequest(ctx context.Context) (*splitterprivatepb.CoordinatorOperationResponse, error) {
	log.Infof(ctx, "Received restart request for %v, draining the coordinator", c.info.Name())
	c.Drain(20 * time.Second)
	return &splitterprivatepb.CoordinatorOperationResponse{
		Resp: &splitterprivatepb.CoordinatorOperationResponse_Restart{
			Restart: &splitterprivatepb.CoordinatorRestartResponse{},
		},
	}, nil
}

func (c *coordinator) revokeGrants(ctx context.Context, grants map[model.InstanceID][]model.GrantID) {
	now := time.Now()
	for cid, gs := range grants {
		gs := slicex.NewSet(gs...)
		assigned := c.alloc.Assigned(cid)
		for _, g := range assigned.Allocated {
			if gs[g.ID] {
				if released, ok, _, _ := c.alloc.Release(g, now); ok {
					logGrantEvent(ctx, log.SevInfo, "Release allocated grant", released, model.GrantReleased, toGrantState(released.State, released.Mod).Enum(), nil, c.consumers[cid])
					c.recordDeletedGrants(ctx, now, released)
				}
			}
		}
		toRevoke := slicex.Filter(c.alloc.Assigned(cid).Active, func(g Grant) bool { return gs[g.ID] })

		if r, ok := c.alloc.Revoke(cid, now, toRevoke...); ok && len(r) > 0 {
			s := c.consumers[cid]
			for _, g := range r {
				logGrantEvent(ctx, log.SevInfo, "Revoked active grant", g, model.GrantRevoked, model.ActiveGrantState.Enum(), toGrantState(g.State, g.Mod).Enum(), s)
			}
			if !c.mustSend(ctx, s, model.NewRevoke(slicex.Map(r, toGrant)...)) {
				log.Errorf(ctx, "Failed to send revoke message to consumer %v", cid)
			}
		}
	}

	c.allocate(ctx, now, false)
}

func (c *coordinator) handleRevokeGrantsRequest(ctx context.Context, grants map[model.InstanceID][]model.GrantID) (*splitterprivatepb.CoordinatorOperationResponse, error) {
	log.Infof(ctx, "Received revoke request for %v. Revoking %v grants", c.info.Name(), len(grants))
	ret := &splitterprivatepb.CoordinatorOperationResponse{
		Resp: &splitterprivatepb.CoordinatorOperationResponse_RevokeGrants{
			RevokeGrants: &splitterprivatepb.CoordinatorRevokeGrantsResponse{},
		},
	}
	if len(grants) == 0 {
		return ret, nil
	}

	syncx.Txn0(ctx, c.txn, func() {
		c.revokeGrants(ctx, grants)
	})
	return ret, nil
}

func (c *coordinator) handleServiceSyncRequest(ctx context.Context) (*splitterprivatepb.CoordinatorOperationResponse, error) {
	log.Infof(ctx, "Received sync request for %v, sending cluster %v to all connected consumers and observers", c.info.Name(), c.cluster.ID())
	syncx.Txn0(ctx, c.txn, func() {
		snapshot := model.NewClusterSnapshot(c.cluster.ID(), c.cluster.Assignments(), c.alloc.Units())

		for _, s := range c.consumers {
			// Send full cluster to the consumer
			if !s.TrySend(ctx, model.NewClusterMessage(snapshot)) {
				log.Errorf(ctx, "Internal: failed to send overwrite cluster map to consumer: %v. Closing", s)
				s.connection.Disconnect()
			}
		}

		if len(c.observers) > 0 {
			observeMsg := core.NewObserverClusterMessage(snapshot)

			for _, s := range c.observers {
				c.mustSendToObserver(ctx, s, observeMsg)
			}
		}
	})
	return &splitterprivatepb.CoordinatorOperationResponse{
		Resp: &splitterprivatepb.CoordinatorOperationResponse_Sync{
			Sync: &splitterprivatepb.CoordinatorClusterSyncResponse{},
		},
	}, nil
}

func (c *coordinator) handleConsumerSuspendRequest(ctx context.Context, id model.InstanceID) (*splitterprivatepb.CoordinatorOperationResponse, error) {
	_, err := syncx.Txn1(ctx, c.txn, func() (model.Consumer, error) {
		s, ok := c.consumers[id]
		if !ok {
			return model.Consumer{}, fmt.Errorf("consumer not found, %v: %w", id, model.ErrNotFound)
		}
		if _, ok := c.alloc.Suspend(s.consumer.ID()); !ok {
			return model.Consumer{}, fmt.Errorf("failed to suspend consumer, %v", id)
		}
		c.consumers[id].suspended = true
		log.Infof(ctx, "Suspended consumer: %v", s.consumer.Instance())
		return s.consumer.instance, nil
	})
	if err != nil {
		return nil, err
	}
	return &splitterprivatepb.CoordinatorOperationResponse{
		Resp: &splitterprivatepb.CoordinatorOperationResponse_Suspend{
			Suspend: &splitterprivatepb.ConsumerSuspendResponse{},
		},
	}, nil
}

func (c *coordinator) handleConsumerResumeRequest(ctx context.Context, id model.InstanceID) (*splitterprivatepb.CoordinatorOperationResponse, error) {
	_, err := syncx.Txn1(ctx, c.txn, func() (model.Consumer, error) {
		s, ok := c.consumers[id]
		if !ok {
			return model.Consumer{}, fmt.Errorf("consumer not found, %v: %w", id, model.ErrNotFound)
		}
		if _, ok := c.alloc.Resume(s.consumer.ID()); !ok {
			return model.Consumer{}, fmt.Errorf("failed to resume consumer, %v", id)
		}
		c.consumers[id].suspended = false
		log.Infof(ctx, "resumed consumer: %v", s.consumer.Instance())
		return s.consumer.instance, nil
	})
	if err != nil {
		return nil, err
	}
	return &splitterprivatepb.CoordinatorOperationResponse{
		Resp: &splitterprivatepb.CoordinatorOperationResponse_Resume{
			Resume: &splitterprivatepb.ConsumerResumeResponse{},
		},
	}, nil
}

func (c *coordinator) handleConsumerDrainRequest(ctx context.Context, id model.InstanceID) (*splitterprivatepb.CoordinatorOperationResponse, error) {
	_, err := syncx.Txn1(ctx, c.txn, func() (model.Consumer, error) {
		s, ok := c.consumers[id]
		if !ok {
			return model.Consumer{}, fmt.Errorf("consumer not found, %v: %w", id, model.ErrNotFound)
		}

		now := time.Now()

		// Revoke assigned grants and release allocated grants
		assigned := c.alloc.Assigned(s.consumer.ID())
		for _, g := range assigned.Allocated {
			if r, released, _, _ := c.alloc.Release(g, now); released {
				logGrantEvent(ctx, log.SevInfo, "Release allocated grant", r, model.GrantReleased, toGrantState(r.State, r.Mod).Enum(), nil, s, logReason("drain"))
				c.recordDeletedGrants(ctx, now, r)
			}
		}
		if len(assigned.Active) > 0 {
			revoked, _ := c.alloc.Revoke(s.consumer.ID(), now, assigned.Active...)
			for _, g := range revoked {
				logGrantEvent(ctx, log.SevInfo, "Grant revoked", g, model.GrantRevoked, model.ActiveGrantState.Enum(), toGrantState(g.State, g.Mod).Enum(), s, logReason("drain"))
			}
			if !c.mustSend(ctx, s, model.NewRevoke(slicex.Map(revoked, toGrant)...)) {
				log.Errorf(ctx, "Failed to revoke %v grants for worker: %v. Disconnected", len(assigned.Active), s)
				return model.Consumer{}, fmt.Errorf("failed to revoke grants: %v", revoked)
			}
		}

		// Allocate unassigned grants
		c.allocate(ctx, now, false)

		log.Infof(ctx, "drained consumer: %v", s.consumer.Instance())

		return s.consumer.Instance(), nil
	})
	if err != nil {
		return nil, err
	}
	return &splitterprivatepb.CoordinatorOperationResponse{
		Resp: &splitterprivatepb.CoordinatorOperationResponse_Drain{
			Drain: &splitterprivatepb.ConsumerDrainResponse{},
		},
	}, nil
}

// mustSend attempts to send a message on a consumer connection. If it fails, disconnect the consumer
func (c *coordinator) mustSend(ctx context.Context, s *consumerSession, message model.ConsumerMessage) bool {
	if s == nil {
		return false // already disconnected
	}
	if !s.TrySend(ctx, message) {
		c.disconnect(ctx, "stuck", s)
		return false
	}
	return true
}

// mustSendToObserver attempts to send a message on an observer connection. If it fails, disconnect the observer
func (c *coordinator) mustSendToObserver(ctx context.Context, s *observerSession, message core.ObserverServerMessage) bool {
	if s == nil {
		return false
	}
	if !s.TrySend(ctx, message) {
		c.disconnectObserver(ctx, "stuck", s)
		return false
	}
	return true
}

func (c *coordinator) recordDeletedGrants(ctx context.Context, now time.Time, deleted ...Grant) {
	for _, r := range deleted {
		grantsDuration.Observe(ctx, now.Sub(r.Assigned), core.QualifiedDomainTags(r.Unit.Domain)...)
	}
}

type workerLoad struct {
	assignments int
	load        allocation.Load
	placements  allocation.Load
	colocations allocation.Load
}

func (c *coordinator) emitMetrics(ctx context.Context) {
	defer c.recordActionLatency(ctx, "metrics", time.Now())

	c.resetMetrics(ctx)

	// Consumers with status
	consumersByLocation := map[location.Location]int{}
	for _, consumer := range c.consumers {
		consumersByLocation[consumer.origin.Location()] += 1
	}
	for loc, n := range consumersByLocation {
		numConsumers.Set(ctx, float64(n), slicex.CopyAppend(core.QualifiedServiceTags(c.name), core.LocationTag(loc))...)
	}

	observersByLocation := map[location.Location]int{}
	for _, observer := range c.observers {
		observersByLocation[observer.observer.Instance().Location()] += 1
	}
	for loc, n := range observersByLocation {
		numObservers.Set(ctx, float64(n), slicex.CopyAppend(core.QualifiedServiceTags(c.name), core.LocationTag(loc))...)
	}

	// Static shard counts
	for _, domain := range c.cache.Domains(c.name) {
		shards := domain.Config().ShardingPolicy().Shards()
		numShards.Set(ctx, float64(shards), core.QualifiedDomainTags(domain.Name())...)
	}

	assigned := map[model.QualifiedDomainName]map[model.GrantState]int{} // Assigned grants and Load by domain and location
	numRegionWorkers := map[location.Region]int{}                        // Number of workers by region
	regionLoad := map[location.Region]allocation.Load{}                  // Total load by region
	workers := c.alloc.Workers()
	workerLoads := map[location.Location]*workerLoad{}

	for _, worker := range workers {
		assign := c.alloc.Assigned(worker.ID())
		adj, _ := c.alloc.LoadByWorker(worker.ID())

		if _, ok := workerLoads[worker.Instance.Data.Instance().Location()]; !ok {
			workerLoads[worker.Instance.Data.Instance().Location()] = &workerLoad{}
		}

		m := workerLoads[worker.Instance.Data.Instance().Location()]
		m.assignments += len(assign.Active) + len(assign.Revoked)
		m.load += adj.Load
		m.placements += adj.Place
		m.colocations += adj.Colo

		regionLoad[worker.Instance.Data.Instance().Location().Region] += adj.Load
		numRegionWorkers[worker.Instance.Data.Instance().Location().Region] += 1

		for _, active := range assign.Active {
			if assigned[active.Unit.Domain] == nil {
				assigned[active.Unit.Domain] = map[model.GrantState]int{}
			}
			assigned[active.Unit.Domain][model.ActiveGrantState] += 1
		}
		for _, allocated := range assign.Allocated {
			if assigned[allocated.Unit.Domain] == nil {
				assigned[allocated.Unit.Domain] = map[model.GrantState]int{}
			}
			if allocated.Mod == allocation.Loaded {
				assigned[allocated.Unit.Domain][model.LoadedGrantState] += 1
			} else {
				assigned[allocated.Unit.Domain][model.AllocatedGrantState] += 1
			}
		}
		for _, revoked := range assign.Revoked {
			if assigned[revoked.Unit.Domain] == nil {
				assigned[revoked.Unit.Domain] = map[model.GrantState]int{}
			}
			if revoked.Mod == allocation.Unloaded {
				assigned[revoked.Unit.Domain][model.UnloadedGrantState] += 1
			} else {
				assigned[revoked.Unit.Domain][model.RevokedGrantState] += 1
			}
		}
	}

	for loc, m := range workerLoads {
		tags := slicex.CopyAppend(core.QualifiedServiceTags(c.name), core.LocationTag(loc))
		numAssignmentsByLocation.Set(ctx, float64(m.assignments), tags...)
		numLoadByLocation.Set(ctx, float64(m.load), tags...)
		numPlacementByLocation.Set(ctx, float64(m.placements), tags...)
		numColocationByLocation.Set(ctx, float64(m.colocations), tags...)
	}

	for domain, counts := range assigned {
		for state, count := range counts {
			numAssignments.Set(ctx, float64(count), slicex.CopyAppend(core.QualifiedDomainTags(domain), core.GrantStateTag(state))...)
		}
	}

	// Compute load imbalance. Zero means the worker has intrinsic load equal to the regional average.
	// Useful for detecting underloaded/overloaded workers in each region.
	regionAvg := map[location.Region]allocation.Load{}
	for r, num := range numRegionWorkers {
		regionAvg[r] = allocation.Load(mathx.CeilDivInt(int(regionLoad[r]), num)) // num > 0
	}
	for _, worker := range workers {
		adj, _ := c.alloc.LoadByWorker(worker.ID())
		diff := adj.Load - regionAvg[worker.Instance.Data.Instance().Location().Region]
		numLoadImbalanceByLocation.Set(
			ctx,
			float64(diff),
			slicex.CopyAppend(
				core.QualifiedServiceTags(c.name),
				core.LocationTag(worker.Instance.Data.Instance().Location()))...,
		)
	}
}

func (c *coordinator) resetMetrics(ctx context.Context) {
	serviceLoadMetric.Reset(ctx, core.QualifiedServiceTags(c.name)...)
	numConsumers.Reset(ctx, core.QualifiedServiceTags(c.name)...)
	numObservers.Reset(ctx, core.QualifiedServiceTags(c.name)...)
	numShards.Reset(ctx, core.QualifiedServiceTags(c.name)...)
	numAssignments.Reset(ctx, core.QualifiedServiceTags(c.name)...)
	numAssignmentsByLocation.Reset(ctx, core.QualifiedServiceTags(c.name)...)
	numLoadByLocation.Reset(ctx, core.QualifiedServiceTags(c.name)...)
	numLoadImbalanceByLocation.Reset(ctx, core.QualifiedServiceTags(c.name)...)
	numPlacementByLocation.Reset(ctx, core.QualifiedServiceTags(c.name)...)
	numColocationByLocation.Reset(ctx, core.QualifiedServiceTags(c.name)...)
}

// removeTrackerIfDomainRemoved removes trackers whose domains no longer exist.
func (c *coordinator) removeTrackerIfDomainRemoved(ctx context.Context) {
	for domain := range c.tracker.domains {
		if _, ok := c.cache.Domain(domain); !ok {
			log.Infof(ctx, "Domain %v was removed, delete from tracker.", domain)
			delete(c.tracker.domains, domain)
		}
	}
}

func (c *coordinator) emitLoadMetrics(ctx context.Context) {
	serviceLoadMetric.Reset(ctx, core.QualifiedServiceTags(c.name)...)
	domainLoad.Reset(ctx, core.QualifiedServiceTags(c.name)...)
	shardLoad.Reset(ctx, core.QualifiedServiceTags(c.name)...)
	shardScore.Reset(ctx, core.QualifiedServiceTags(c.name)...)

	if load, ok := c.tracker.service.serviceLoad(); ok {
		serviceLoadMetric.Set(ctx, float64(load), core.QualifiedServiceTags(c.name)...)
	}

	for domain, tracker := range c.tracker.domains {
		load, ok := tracker.domainLoad()
		if !ok {
			continue
		}
		domainLoad.Set(ctx, float64(load), core.QualifiedDomainTags(domain)...)

		shardLoads := tracker.shardLoad()

		for shard, load := range shardLoads {
			shardTags := slicex.CopyAppend(core.QualifiedDomainTags(domain), core.ShardTag(shard))
			shardLoad.Set(ctx, float64(load), shardTags...)
			score := c.tracker.shardScore(domain, shard)
			shardScore.Set(ctx, float64(score), shardTags...)
		}
	}
}

// Txn is a helper that constructs a syncx.TxnFn with the project specific error codes and injection channels
func (c *coordinator) txn(ctx context.Context, fn func() error) error {
	var wg sync.WaitGroup
	var err error

	wg.Add(1)
	select {
	case c.inject <- func() {
		defer wg.Done()
		err = fn()
	}:
		wg.Wait()
		return err
	case <-ctx.Done():
		return model.ErrOverloaded
	case <-c.Closed():
		return model.ErrDraining
	}
}

func (c *coordinator) recordAction(ctx context.Context, action, result string) {
	numActions.Increment(ctx, 1, slicex.CopyAppend(core.QualifiedServiceTags(c.name), core.ActionTag(action), core.ResultTag(result))...)
}

func (c *coordinator) recordActionLatency(ctx context.Context, action string, now time.Time) {
	numActionLatency.Observe(ctx, time.Since(now), slicex.CopyAppend(core.QualifiedServiceTags(c.name), core.ActionTag(action))...)
}

func shardLogFields(s model.Shard) []log.Field {
	return []log.Field{log.String("domain", string(s.Domain.Domain)), log.String("shard_region", string(s.Region)), log.String("shard_from", s.From.String()), log.String("shard_to", s.To.String()), log.Stringer("shard", s)}
}

func logReason(reason string) log.Field {
	return log.String("reason", reason)
}

func (c *coordinator) logGrants(ctx context.Context) {
	cluster := c.cluster
	at := time.Now()
	select {
	case c.grantLogQueue.Chan() <- func() {
		model.LogCoordinatorGrants(ctx, log.SevInfo, "Grant states", at, cluster)
	}:
	default:
		log.Warnf(ctx, "Skipping grant log: queue busy")
	}
}

func findAssignedGrant(alloc *Allocation, target Grant) (Grant, bool) {
	assigned := alloc.Assigned(target.Worker)
	for _, grants := range [][]Grant{assigned.Active, assigned.Allocated, assigned.Revoked} {
		if grant, ok := slicex.First(grants, func(grant Grant) bool { return grant.ID == target.ID }); ok {
			return grant, true
		}
	}
	return Grant{}, false
}

func logGrantEvent(ctx context.Context, severity log.Severity, message string, grant Grant, eventType model.GrantEventType, fromState, toState *model.GrantState, consumer *consumerSession, fields ...log.Field) {
	if consumer != nil {
		ctx = model.NewConsumerContext(ctx, consumer.consumer.Instance())
		fields = append(fields, log.Stringer("consumer", consumer))
	}

	model.LogCoordinatorGrantEvent(ctx, severity, message, eventType, grant.Unit, grant.ID, grant.Worker, fromState, toState, fields...)
}
