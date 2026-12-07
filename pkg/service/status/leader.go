package status

import (
	"context"
	"sync"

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
	out := make(chan StatusMessage, 1)

	go func() {
		defer cancel()
		defer close(out)
		for {
			select {
			case message, ok := <-in:
				if !ok || wctx.Err() != nil {
					return
				}
				switch {
				case message.IsRequest():
					service, err := message.Request().Service()
					if err != nil {
						log.Warnf(wctx, "Invalid status request from session %v: %v", sid, err)
						return
					}
					status, err := s.Read(wctx, service)
					if err != nil {
						log.Warnf(wctx, "Status read for %v from session %v failed: %v", service, sid, err)
						return
					}
					if core.UnwrapServiceStatus(status) == nil {
						// Return service name even if service status does not exist.
						status = core.NewServiceStatus(core.NewServiceLoadInfo(service, nil))
					}
					select {
					case out <- NewStatusMessage(status):
					case <-wctx.Done():
						return
					}
				case message.IsStatus():
					status := message.Status()
					if err := s.Write(wctx, status); err != nil {
						log.Warnf(wctx, "Status write session %v failed: %v", sid, err)
						return
					}
				default:
					log.Warnf(wctx, "Unexpected %v message from status session %v", message.Type(), sid)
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
