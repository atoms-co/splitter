package status

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"go.atoms.co/iox"
	"go.atoms.co/lib/net/session/go/session"

	"go.atoms.co/splitter/pkg/core"
	"go.atoms.co/splitter/pkg/model"
	"go.atoms.co/splitter/pkg/service/leader"
)

type testProxy struct {
	join func(context.Context, session.ID, <-chan StatusMessage) (<-chan StatusMessage, error)
}

func (p testProxy) Join(ctx context.Context, sid session.ID, in <-chan StatusMessage) (<-chan StatusMessage, error) {
	return p.join(ctx, sid, in)
}

func TestManagerLeadershipTransitions(t *testing.T) {
	directives := make(chan leader.Directive)
	created := make(chan iox.AsyncCloser, 2)
	var joins atomic.Int32
	m := NewManager(directives, func(ctx context.Context) (iox.AsyncCloser, Proxy) {
		quit := iox.WithCancel(ctx, iox.NewAsyncCloser())
		created <- quit
		return quit, testProxy{join: func(context.Context, session.ID, <-chan StatusMessage) (<-chan StatusMessage, error) {
			joins.Add(1)
			return make(chan StatusMessage), nil
		}}
	})
	t.Cleanup(m.Close)
	ctx := t.Context()
	_, err := m.Join(ctx, session.NewID(), nil)
	require.ErrorIs(t, err, model.ErrNotOwned)
	_, err = m.Resolve(ctx)
	require.ErrorIs(t, err, model.ErrNoResolution)

	directives <- leader.Directive{Type: leader.Lead, ID: "local"}
	var local iox.AsyncCloser
	select {
	case local = <-created:
	case <-time.After(time.Second):
		t.Fatal("local leader was not created")
	}
	require.Eventually(t, func() bool { _, ok := m.tryLocal(); return ok }, time.Second, time.Millisecond)
	_, err = m.Join(ctx, session.NewID(), nil)
	require.NoError(t, err)
	require.Equal(t, int32(1), joins.Load())

	directives <- leader.Directive{Type: leader.Follow, ID: "remote", Endpoint: "127.0.0.1:1"}
	require.Eventually(t, local.IsClosed, time.Second, time.Millisecond)
	require.Eventually(t, func() bool { _, err := m.Resolve(ctx); return err == nil }, time.Second, time.Millisecond)
	_, err = m.Join(ctx, session.NewID(), nil)
	require.ErrorIs(t, err, model.ErrNotOwned)
	directives <- leader.Directive{Type: leader.Disconnect}
	require.Eventually(t, func() bool { _, err := m.Resolve(ctx); return err == model.ErrNoResolution }, time.Second, time.Millisecond)

	directives <- leader.Directive{Type: leader.Lead, ID: "local"}
	select {
	case local = <-created:
	case <-time.After(time.Second):
		t.Fatal("local leader was not recreated")
	}
	m.Close()
	require.Eventually(t, local.IsClosed, time.Second, time.Millisecond)
}

func (p testProxy) Read(context.Context, model.QualifiedServiceName) (core.ServiceStatus, error) {
	return core.ServiceStatus{}, nil
}

func (p testProxy) Write(context.Context, core.ServiceStatus) error { return nil }
