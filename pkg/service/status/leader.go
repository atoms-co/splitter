package status

import (
	"context"
	"fmt"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"

	"go.atoms.co/iox"
	"go.atoms.co/lib/contextx"
	"go.atoms.co/lib/log"
	"go.atoms.co/lib/net/session/go/session"
	"go.atoms.co/lib/syncx"

	"go.atoms.co/splitter/pkg/core"
	"go.atoms.co/splitter/pkg/model"
	raftstatus "go.atoms.co/splitter/pkg/storage/raft/status"
)

// Leader processes status reports independently of the control leader.
type Leader struct {
	iox.AsyncCloser

	Storage *raftstatus.Storage
	inject  chan func()
}

var _ Proxy = (*Leader)(nil)

func NewLeader(ctx context.Context, storage *raftstatus.Storage) *Leader {
	s := &Leader{AsyncCloser: iox.WithCancel(ctx, iox.NewAsyncCloser()), Storage: storage, inject: make(chan func())}
	go s.process()
	return s
}

// Join accepts a worker session on the active local status leader.
func (s *Leader) Join(ctx context.Context, sid session.ID, in <-chan StatusMessage) (<-chan StatusMessage, error) {
	wctx, cancel := contextx.WithQuitCancel(ctx, s.Closed())

	// (1) Initial hand shaking.
	// Coordinator sends service to leader and leader sends service status back
	initialCtx, initialCancel := context.WithTimeout(wctx, 10*time.Second)
	defer initialCancel()
	var register StatusMessage
	select {
	case message, ok := <-in:
		if !ok {
			cancel()
			return nil, fmt.Errorf("missing status registration: %w", model.ErrInvalid)
		}
		register = message
	case <-initialCtx.Done():
		cancel()
		return nil, initialCtx.Err()
	}
	service, ok := register.Register()
	if !ok {
		cancel()
		return nil, fmt.Errorf("expected status service registration: %w", model.ErrInvalid)
	}

	// Read service status and send back to the coordinator
	value, err := s.Read(initialCtx, service)
	if err != nil {
		cancel()
		return nil, rpcError(err)
	}
	out := make(chan StatusMessage, 1)
	out <- NewStatusMessage(value)

	go func() {
		// (2) process status message from the coordinator
		defer cancel()
		defer close(out)
		for {
			select {
			case message, ok := <-in:
				if !ok || wctx.Err() != nil {
					return
				}
				value := message.Status()
				if !message.IsStatus() || core.UnwrapServiceStatus(value) == nil {
					log.Warnf(wctx, "Missing service status from session %v", sid)
					return
				}
				if value.Load().Service() != service {
					log.Warnf(wctx, "Status service mismatch from session %v: expected %v", sid, service)
					return
				}
				if err := s.Write(wctx, value); err != nil {
					log.Warnf(wctx, "Status write from session %v failed: %v", sid, err)
					return
				}
			case <-wctx.Done():
				return
			}
		}
	}()
	return out, nil
}

// Read returns the current completed status from the initialized leader.
func (s *Leader) Read(ctx context.Context, service model.QualifiedServiceName) (core.ServiceStatus, error) {
	return syncx.Txn1(ctx, s.txn, func() (core.ServiceStatus, error) {
		return s.Storage.Read(ctx, service)
	})
}

// Write persists a whole report on the leader's serialized processing loop.
func (s *Leader) Write(ctx context.Context, value core.ServiceStatus) error {
	return s.txn(ctx, func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		return s.Storage.Write(ctx, value)
	})
}

func (s *Leader) process() {
	defer s.Close()
	for {
		select {
		case fn := <-s.inject:
			fn()
		case <-s.Closed():
			return
		}
	}
}

// txn executes fn on the processing loop.
func (s *Leader) txn(ctx context.Context, fn func() error) error {
	var wg sync.WaitGroup
	var err error
	wg.Add(1)
	select {
	case s.inject <- func() {
		defer wg.Done()
		err = fn()
	}:
		wg.Wait()
		return err
	case <-ctx.Done():
		return model.ErrOverloaded
	case <-s.Closed():
		return model.ErrDraining
	}
}

func rpcError(err error) error {
	if err == nil {
		return nil
	}
	if grpcstatus.Code(err) != codes.Unknown {
		return err
	}
	return grpcstatus.Error(codes.Unavailable, err.Error())
}
