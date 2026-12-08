package worker_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"go.atoms.co/iox"
	"go.atoms.co/lib/chanx"
	"go.atoms.co/lib/net/grpcx"
	"go.atoms.co/lib/net/location/go/location"
	"go.atoms.co/lib/net/session/go/session"
	"go.atoms.co/lib/testing/assertx"

	splitterprivatepb "go.atoms.co/splitter/pb/private"
	"go.atoms.co/splitter/pkg/core"
	"go.atoms.co/splitter/pkg/model"
	"go.atoms.co/splitter/pkg/service/coordinator"
	"go.atoms.co/splitter/pkg/service/leader"
	"go.atoms.co/splitter/pkg/service/status"
	"go.atoms.co/splitter/pkg/service/worker"
)

var (
	service1 = model.QualifiedServiceName{Tenant: "tenant1", Service: "service1"}
	service2 = model.QualifiedServiceName{Tenant: "tenant1", Service: "service2"}
)

func TestWorker(t *testing.T) {
	// (1) Grant/Revoke
	t.Run("grant", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			d := setupWorkerTestDeps(t)
			defer d.close()

			// << grant from leader --> coordinator creation
			grant := core.NewGrant("grant1", service1, time.Now().Add(time.Minute), time.Now())
			d.leaderConn.Out <- leader.NewAssign(grant, core.State{})
			assertx.Element(t, d.coordinatorChan)

			// << grant2 from leader --> coordinator creation

			grant2 := core.NewGrant("grant2", service2, time.Now().Add(time.Minute), time.Now())
			d.leaderConn.Out <- leader.NewAssign(grant2, core.State{})
			c := assertx.Element(t, d.coordinatorChan)

			// << revoke grant1 from leader --> relinquish

			d.leaderConn.Out <- leader.NewRevoke(grant)

			// >> relinquished

			msg := assertx.Element(t, d.leaderConn.In)
			wMsg, ok := msg.WorkerMessage()
			assert.True(t, ok)
			assert.True(t, wMsg.IsRelinquished())

			// update
			service, _ := model.NewService(service2, time.Now())
			upd := core.NewServiceUpdate(model.NewServiceInfo(service, 2, time.Now()))
			d.leaderConn.Out <- leader.NewUpdate(grant2, upd)
			assertx.Element(t, c.updates)
		})
	})

	// (2) Worker disconnect and reconnect to Leader
	t.Run("worker/disconnect", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			d := setupWorkerTestDeps(t)
			defer d.close()

			// << grant from leader --> coordinator creation
			grant := core.NewGrant("grant1", service1, time.Now().Add(time.Minute), time.Now())
			d.leaderConn.Out <- leader.NewAssign(grant, core.State{})
			assertx.Element(t, d.coordinatorChan)

			// Shut down leader connection to force reconnect
			oldLeaderCon := d.leaderConn
			d.leaderConn = newFakeCon[leader.Message]()
			oldLeaderCon.Close()

			<-d.leaderConn.Connected.Closed()

			// Worker should still hold grant
			msg := assertx.Element(t, d.leaderConn.In)
			wMsg, ok := msg.WorkerMessage()
			assert.True(t, ok)
			register, ok := wMsg.Register()
			assert.True(t, ok)
			assert.Len(t, register.Active(), 1)
		})
	})

	// (3) Consumer connects
	t.Run("consumer/connect", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			d := setupWorkerTestDeps(t)
			defer d.close()

			// << grant2 from leader --> coordinator creation
			grant2 := core.NewGrant("grant2", service2, time.Now().Add(time.Minute), time.Now())
			d.leaderConn.Out <- leader.NewAssign(grant2, core.State{})
			assertx.Element(t, d.coordinatorChan)

			consumer := model.NewInstance(location.NewInstance(location.New("centralus", "node")), "endpoint")
			in := chanx.NewFixed(model.NewRegister(consumer, service2, nil, nil, model.NewOptions(), model.NewConsumerMetadata()))

			_, err := d.worker.Connect(d.ctx, session.NewID(), location.NewInstance(location.New("centralus", "splitter1")), in)
			require.NoError(t, err)

			in2 := chanx.NewFixed(model.NewRegister(consumer, service1, nil, nil, model.NewOptions(), model.NewConsumerMetadata()))
			_, err = d.worker.Connect(d.ctx, session.NewID(), location.NewInstance(location.New("centralus", "splitter1")), in2)
			assert.Error(t, err)
		})
	})

	// (4) Coordinator status forwarded to leader
	t.Run("status/report", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			d := setupWorkerTestDeps(t)
			defer d.close()

			grant := core.NewGrant("grant1", service1, time.Now().Add(time.Minute), time.Now())
			d.leaderConn.Out <- leader.NewAssign(grant, core.State{})
			c := assertx.Element(t, d.coordinatorChan)

			p2quantileSnapshot := core.NewP2QuantileSnapshot(
				0.5,
				[]float64{10, 10, 10, 10, 10},
				[]uint64{1, 2, 3, 4, 10},
				[]float64{1, 2, 3, 4, 10},
			)

			domainName := model.DomainName("domain1")
			trackers := core.NewDomainTrackerSnapshot(time.Now(), p2quantileSnapshot, nil)
			domainLoad := []core.DomainLoadInfo{core.NewDomainLoadInfo(domainName, trackers, nil)}
			serviceLoad := core.NewServiceLoadInfo(service1, domainLoad)
			serviceStatus := core.NewServiceStatusMessage(serviceLoad)
			c.out <- serviceStatus
			synctest.Wait()

			msg := assertx.Element(t, d.leaderConn.In)
			wMsg, ok := msg.WorkerMessage()
			require.True(t, ok)
			require.True(t, wMsg.IsServiceStatus())

			reported, ok := wMsg.ServiceStatus()
			require.True(t, ok)
			assert.Equal(t, service1.Tenant, reported.Load().Service().Tenant)
			assert.Equal(t, service1, reported.Load().Service())
		})
	})
}

func TestWorkerStatusStream(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		connections := make(chan *fakeCon[status.StatusMessage], 1)
		first := newFakeCon[status.StatusMessage]()
		connections <- first
		joinStatus := func(ctx context.Context, _ location.Instance, handler grpcx.Handler[status.StatusMessage, status.StatusMessage]) error {
			select {
			case conn := <-connections:
				return conn.connect(ctx, handler)
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		d := setupWorkerTestDeps(t, worker.WithJoinStatusFn(joinStatus))
		defer d.close()
		<-first.Connected.Closed()

		grant := core.NewGrant("grant1", service1, time.Now().Add(time.Minute), time.Now())
		d.leaderConn.Out <- leader.NewAssign(grant, core.State{})
		c := assertx.Element(t, d.coordinatorChan)
		request := assertx.Element(t, first.In)
		service, err := request.Request().Service()
		require.NoError(t, err)
		require.Equal(t, service1, service)

		// A lookup sent without a reply must be sent again on the next stream.
		second := newFakeCon[status.StatusMessage]()
		connections <- second
		first.Close()
		<-second.Connected.Closed()
		retry := assertx.Element(t, second.In)
		service, err = retry.Request().Service()
		require.NoError(t, err)
		require.Equal(t, service1, service)

		load := core.NewServiceLoadInfo(service1, nil)
		second.Out <- status.NewStatusMessage(core.NewServiceStatus(load))
		c.out <- core.NewServiceStatusMessage(load)
		report := assertx.Element(t, second.In)
		require.True(t, report.IsStatus())
		require.True(t, core.NewServiceStatus(load).Equal(report.Status()))

		select {
		case msg := <-d.leaderConn.In:
			t.Fatalf("unexpected control leader message after reporting status: %v", msg)
		default:
		}
	})
}

type fakeCoordinator struct {
	iox.AsyncCloser
	t           *testing.T
	service     model.QualifiedServiceName
	updates     <-chan core.Update
	out         chan<- core.ServiceStatusMessage
	initialized iox.RAsyncCloser
}

func (f *fakeCoordinator) Self() location.Instance {
	return location.NewInstance(location.New("centralus", "pod1"))
}

func (f *fakeCoordinator) Initialized() iox.RAsyncCloser {
	return f.initialized
}

func (f *fakeCoordinator) Handle(ctx context.Context, request coordinator.HandleRequest) (*splitterprivatepb.CoordinatorHandleResponse, error) {
	return nil, nil
}

func newFakeCoordinator(service model.QualifiedServiceName, updates <-chan core.Update) (*fakeCoordinator, <-chan core.ServiceStatusMessage) {
	i := iox.NewAsyncCloser()
	i.Close()
	out := make(chan core.ServiceStatusMessage, 100)
	return &fakeCoordinator{
		AsyncCloser: iox.NewAsyncCloser(),
		initialized: i,
		service:     service,
		updates:     updates,
		out:         out,
	}, out
}

func (f *fakeCoordinator) Connect(ctx context.Context, sid session.ID, consumer location.Instance, in <-chan model.ConsumerMessage) (<-chan model.ConsumerMessage, error) {
	return nil, nil
}

func (f *fakeCoordinator) Drain(timeout time.Duration) {
	f.Close()
}

func (f *fakeCoordinator) Observe(ctx context.Context, sid session.ID, observer location.Instance, in <-chan core.ObserverClientMessage) (<-chan core.ObserverServerMessage, error) {
	return nil, nil
}

type fakeCon[T any] struct {
	iox.AsyncCloser
	Connected iox.AsyncCloser
	In        <-chan T
	Out       chan<- T
}

func newFakeCon[T any]() *fakeCon[T] {
	return &fakeCon[T]{
		AsyncCloser: iox.NewAsyncCloser(),
		Connected:   iox.NewAsyncCloser(),
	}
}

func (f *fakeCon[T]) connect(ctx context.Context, handler grpcx.Handler[T, T]) error {
	in := make(chan T, 20)
	defer close(in)

	out, err := handler(ctx, in)
	if err != nil {
		return err
	}
	f.In = out
	f.Out = in
	f.Connected.Close()
	select {
	case <-f.Closed():
	case <-ctx.Done():
	}
	return nil
}

type workerTestDeps struct {
	t   *testing.T
	ctx context.Context

	leaderConn      *fakeCon[leader.Message]
	coordinatorChan chan *fakeCoordinator
	coordinators    []*fakeCoordinator
	worker          worker.Worker
}

// setupWorkerTestDeps sets up dependencies and registers a worker for worker test.
func setupWorkerTestDeps(t *testing.T, opts ...worker.Options) *workerTestDeps {
	t.Helper()

	d := &workerTestDeps{
		t:               t,
		ctx:             t.Context(),
		leaderConn:      newFakeCon[leader.Message](),
		coordinatorChan: make(chan *fakeCoordinator),
	}

	joinFn := func(ctx context.Context, self location.Instance, handler grpcx.Handler[leader.Message, leader.Message]) error {
		return d.leaderConn.connect(ctx, handler)
	}

	coordFactory := func(ctx context.Context, service model.QualifiedServiceName, state core.State, updates <-chan core.Update, _ ...coordinator.Option) (coordinator.Coordinator, <-chan core.ServiceStatusMessage) {
		c, out := newFakeCoordinator(service, updates)
		d.coordinators = append(d.coordinators, c)
		d.coordinatorChan <- c
		return c, out
	}

	d.worker, _ = worker.New(location.New("centralus", "pod1"), "endpoint", joinFn, coordFactory, opts...)
	<-d.leaderConn.Connected.Closed()

	msg := assertx.Element(t, d.leaderConn.In)

	// << register
	wMsg, ok := msg.WorkerMessage()
	assert.True(t, ok)

	register, ok := wMsg.Register()
	assert.True(t, ok)
	assert.Len(t, register.Active(), 0)

	// >> state (omitted) and lease
	d.leaderConn.Out <- leader.NewLeaseUpdate(time.Now().Add(time.Minute))
	return d
}

func (d *workerTestDeps) close() {
	for _, c := range d.coordinators {
		c.Close()
	}

	d.worker.Drain(time.Second)
	<-d.worker.Closed()

	d.leaderConn.Close()
}
