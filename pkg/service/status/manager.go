package status

import (
	"context"
	"sync"
	"time"

	"go.atoms.co/iox"
	"go.atoms.co/lib/contextx"
	"go.atoms.co/lib/log"
	"go.atoms.co/lib/net/grpcx"
	"go.atoms.co/lib/net/location/go/location"
	"go.atoms.co/lib/net/session/go/session"

	splitterprivatepb "go.atoms.co/splitter/pb/private"
	"go.atoms.co/splitter/pkg/core"
	"go.atoms.co/splitter/pkg/model"
	"go.atoms.co/splitter/pkg/service/leader"
)

// Proxy is a local proxy for accessing the status leader, if present.
// Returns ErrNotOwned if this node does not own the status group.
type Proxy interface {
	Read(context.Context, model.QualifiedServiceName) (core.ServiceStatus, error)
	Write(context.Context, core.ServiceStatus) error
	Join(ctx context.Context, sid session.ID, in <-chan StatusMessage) (<-chan StatusMessage, error)
}

// Factory creates a local status leader for the lifetime of ctx.
type Factory func(ctx context.Context) (iox.AsyncCloser, Proxy)

// JoinFn is the function to join status leader
type JoinFn func(ctx context.Context, instance location.Instance, handler grpcx.Handler[StatusMessage, StatusMessage]) error

// Manager owns the local status leader's lifecycle and resolves the remote leader.
// Its directives must describe leadership of the status Raft group.
type Manager interface {
	iox.RAsyncCloser
	Proxy

	Resolve(ctx context.Context) (splitterprivatepb.StatusLeaderServiceClient, error)
	Drain(timeout time.Duration)
}

type ResolvingManager struct {
	iox.AsyncCloser
	halt  iox.AsyncCloser
	drain iox.AsyncCloser

	factory Factory
	mu      sync.Mutex
	local   Proxy
	remote  splitterprivatepb.StatusLeaderServiceClient
}

func NewManager(in <-chan leader.Directive, factory Factory) *ResolvingManager {
	m := &ResolvingManager{
		AsyncCloser: iox.NewAsyncCloser(),
		halt:        iox.NewAsyncCloser(),
		drain:       iox.NewAsyncCloser(),
		factory:     factory}
	go m.process(in)
	return m
}

func (m *ResolvingManager) Resolve(ctx context.Context) (splitterprivatepb.StatusLeaderServiceClient, error) {
	if client, ok := m.tryRemote(); ok {
		return client, nil
	}
	return nil, model.ErrNoResolution
}

func (m *ResolvingManager) Join(ctx context.Context, sid session.ID, in <-chan StatusMessage) (<-chan StatusMessage, error) {
	if l, ok := m.tryLocal(); ok {
		return l.Join(ctx, sid, in)
	}
	return nil, model.ErrNotOwned
}

func (m *ResolvingManager) Read(ctx context.Context, service model.QualifiedServiceName) (core.ServiceStatus, error) {
	if l, ok := m.tryLocal(); ok {
		return l.Read(ctx, service)
	}
	return core.ServiceStatus{}, model.ErrNotOwned
}

func (m *ResolvingManager) Write(ctx context.Context, value core.ServiceStatus) error {
	if l, ok := m.tryLocal(); ok {
		return l.Write(ctx, value)
	}
	return model.ErrNotOwned
}

func (m *ResolvingManager) Drain(timeout time.Duration) {
	m.drain.Close()
	time.AfterFunc(timeout, m.Close)
}

func (m *ResolvingManager) process(in <-chan leader.Directive) {
	defer m.Close()
	defer m.reset()
	ctx := context.Background()

steady:
	for {
		select {
		case directive, ok := <-in:
			if !ok {
				return
			}
			halt := m.reset()

			// On leader change, async create or establish connection to leader.

			switch directive.Type {
			case leader.Lead:
				log.Infof(ctx, "Status leader elected: %v", directive.ID)
				go m.lead(ctx, halt)

			case leader.Follow:
				log.Infof(ctx, "Status leader observed: %v @%v", directive.ID, directive.Endpoint)
				go m.follow(ctx, halt, directive.ID, directive.Endpoint)

			case leader.Disconnect:
				log.Infof(ctx, "Status leader disconnected")

			default:
				log.Errorf(ctx, "Invalid status leadership directive: %v", directive)
			}
		case <-m.drain.Closed():
			break steady
		case <-m.Closed():
			return
		}

		log.Infof(ctx, "Status leader manager draining")
	}
}

func (m *ResolvingManager) lead(ctx context.Context, halt iox.AsyncCloser) {
	wctx, cancel := contextx.WithQuitCancel(ctx, halt.Closed())
	defer cancel()

	for {
		m.mu.Lock()
		if halt.IsClosed() {
			m.mu.Unlock()
			return // leader changes
		}

		// (1) Create new leader and wire it in.
		l, proxy := m.factory(wctx)
		m.local = proxy
		m.mu.Unlock()

		// (2) Wait for termination. It may be self-initiated, which is unexpected.
		// In that case, it is re-created.

		<-l.Closed()
		if halt.IsClosed() {
			return
		}

		log.Errorf(ctx, "Status leader closed unexpectedly; recreating")
		time.Sleep(time.Second)
	}
}

func (m *ResolvingManager) follow(ctx context.Context, halt iox.AsyncCloser, id, endpoint string) {
	wctx, cancel := contextx.WithQuitCancel(ctx, halt.Closed())
	defer cancel()
	for !halt.IsClosed() {
		cc, err := grpcx.DialNonBlocking64(wctx, endpoint, grpcx.WithInsecure())
		if err != nil {
			log.Errorf(ctx, "Failed to dial status leader @%v: %v", endpoint, err)
			time.Sleep(4 * time.Second)
			continue
		}
		defer cc.Close()

		log.Infof(ctx, "Connected to remote leader %v @%v", id, endpoint)

		m.mu.Lock()
		if halt.IsClosed() {
			m.mu.Unlock()
			return // leader changes
		}
		m.remote = splitterprivatepb.NewStatusLeaderServiceClient(cc)
		m.mu.Unlock()

		<-halt.Closed()
	}
}

func (m *ResolvingManager) tryRemote() (splitterprivatepb.StatusLeaderServiceClient, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()

	return m.remote, m.remote != nil && !m.IsClosed()
}

func (m *ResolvingManager) tryLocal() (Proxy, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()

	return m.local, m.local != nil && !m.IsClosed()
}

func (m *ResolvingManager) reset() iox.AsyncCloser {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.halt != nil {
		m.halt.Close()
	}
	m.local = nil
	m.remote = nil
	m.halt = iox.NewAsyncCloser()
	return m.halt
}
