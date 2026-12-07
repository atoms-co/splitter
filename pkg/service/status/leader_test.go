package status

import (
	"context"
	"io"
	"strings"
	"testing"
	"time"

	raftchunking "github.com/hashicorp/go-raftchunking"
	"github.com/hashicorp/raft"
	"github.com/stretchr/testify/require"

	"go.atoms.co/lib/net/session/go/session"

	"go.atoms.co/splitter/pkg/core"
	"go.atoms.co/splitter/pkg/model"
	raftstatus "go.atoms.co/splitter/pkg/storage/raft/status"
)

func TestLeaderJoinMultipleServices(t *testing.T) {
	store := newTestStore(t)
	l := NewLeader(t.Context(), store)
	t.Cleanup(l.Close)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	in := make(chan StatusMessage)
	out, err := l.Join(ctx, session.NewID(), in)
	require.NoError(t, err)

	send := func(message StatusMessage) {
		t.Helper()
		select {
		case in <- message:
		case <-ctx.Done():
			t.Fatal("status session did not accept a message")
		}
	}
	lookup := func(service model.QualifiedServiceName) core.ServiceStatus {
		t.Helper()
		send(NewStatusRequestMessage(NewStatusRequest(service)))
		select {
		case reply, ok := <-out:
			require.True(t, ok, "status session closed before replying")
			require.True(t, reply.IsStatus())
			require.Equal(t, service, reply.Status().Load().Service())
			return reply.Status()
		case <-ctx.Done():
			t.Fatal("missing status response")
			return core.ServiceStatus{}
		}
	}

	first := model.QualifiedServiceName{Tenant: "tenant", Service: "first"}
	second := model.QualifiedServiceName{Tenant: "tenant", Service: "second"}
	firstStatus := leaderTestStatus(first)
	send(NewStatusMessage(firstStatus))

	empty := lookup(second)
	require.True(t, core.NewServiceStatus(core.NewServiceLoadInfo(second, nil)).Equal(empty))
	stored, err := store.Read(ctx, second)
	require.NoError(t, err)
	require.Nil(t, core.UnwrapServiceStatus(stored))

	secondStatus := leaderTestStatus(second)
	send(NewStatusMessage(secondStatus))
	require.True(t, firstStatus.Equal(lookup(first)))
	require.True(t, secondStatus.Equal(lookup(second)))

	l.Close()
	select {
	case _, ok := <-out:
		require.False(t, ok)
	case <-ctx.Done():
		t.Fatal("leader closure did not stop the session")
	}
}

func TestLeaderRejectsReportWithoutService(t *testing.T) {
	l := NewLeader(t.Context(), newTestStore(t))
	t.Cleanup(l.Close)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	in := make(chan StatusMessage, 1)
	in <- NewStatusMessage(core.NewServiceStatus(core.NewServiceLoadInfo(model.QualifiedServiceName{}, nil)))
	out, err := l.Join(ctx, session.NewID(), in)
	require.NoError(t, err)
	select {
	case _, ok := <-out:
		require.False(t, ok)
	case <-ctx.Done():
		t.Fatal("invalid report did not close the session")
	}
}

func newTestStore(t *testing.T) *raftstatus.Storage {
	t.Helper()
	addr, transport := raft.NewInmemTransport("status")
	t.Cleanup(func() { require.NoError(t, transport.Close()) })
	config := raft.DefaultConfig()
	config.LocalID = raft.ServerID(addr)
	config.HeartbeatTimeout = 100 * time.Millisecond
	config.ElectionTimeout = 100 * time.Millisecond
	config.LeaderLeaseTimeout = 50 * time.Millisecond
	config.LogOutput = io.Discard
	fsm := raftstatus.NewFSM()
	logs := raft.NewInmemStore()
	node, err := raft.NewRaft(config, fsm, logs, logs, raft.NewInmemSnapshotStore(), transport)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, node.Shutdown().Error()) })
	require.NoError(t, node.BootstrapCluster(raft.Configuration{
		Servers: []raft.Server{{ID: config.LocalID, Address: addr, Suffrage: raft.Voter}},
	}).Error())
	require.Eventually(t, func() bool { return node.State() == raft.Leader }, 5*time.Second, 10*time.Millisecond)
	return raftstatus.NewStorage(config.LocalID, node, fsm)
}

func leaderTestStatus(service model.QualifiedServiceName) core.ServiceStatus {
	domain := core.NewDomainLoadInfo(model.DomainName(strings.Repeat("x", 2*raftchunking.ChunkSize)), core.DomainTrackerSnapshot{}, nil)
	return core.NewServiceStatus(core.NewServiceLoadInfo(service, []core.DomainLoadInfo{domain}))
}
