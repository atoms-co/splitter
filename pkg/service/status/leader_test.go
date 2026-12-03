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

func TestLeaderRegistrationAndReports(t *testing.T) {
	store := newTestStore(t)
	initial := leaderTestStatus(false)
	require.NoError(t, store.Write(t.Context(), initial))
	l := NewLeader(t.Context(), store)
	t.Cleanup(l.Close)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	in := make(chan StatusMessage, 1)
	in <- NewStatusRegisterMessage(initial.Load().Service())
	out, err := l.Join(ctx, session.NewID(), in)
	require.NoError(t, err)
	select {
	case message := <-out:
		require.True(t, initial.Equal(message.Status()))
	case <-ctx.Done():
		t.Fatal("missing initial status")
	}
	updated := leaderTestStatus(true)
	in <- NewStatusMessage(updated)
	require.Eventually(t, func() bool {
		value, err := store.Read(ctx, updated.Load().Service())
		return err == nil && updated.Equal(value)
	}, time.Second, time.Millisecond)
	l.Close()
	select {
	case _, ok := <-out:
		require.False(t, ok)
	case <-ctx.Done():
		t.Fatal("leader closure did not stop the session")
	}
}

func TestLeaderRejectsMissingRegistration(t *testing.T) {
	l := NewLeader(t.Context(), newTestStore(t))
	t.Cleanup(l.Close)
	in := make(chan StatusMessage, 1)
	in <- NewStatusMessage(leaderTestStatus(false))
	_, err := l.Join(t.Context(), session.NewID(), in)
	require.ErrorIs(t, err, model.ErrInvalid)
}

func TestLeaderRejectsReportForAnotherService(t *testing.T) {
	l := NewLeader(t.Context(), newTestStore(t))
	t.Cleanup(l.Close)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	value := leaderTestStatus(false)
	other := value.Load().Service()
	other.Service = "other"
	in := make(chan StatusMessage, 1)
	in <- NewStatusRegisterMessage(other)
	out, err := l.Join(ctx, session.NewID(), in)
	require.NoError(t, err)
	select {
	case message := <-out:
		require.True(t, message.IsStatus(), "no history still produces a status response")
	case <-ctx.Done():
		t.Fatal("missing initial response")
	}
	in <- NewStatusMessage(value)
	select {
	case _, ok := <-out:
		require.False(t, ok)
	case <-ctx.Done():
		t.Fatal("wrong-service report did not close the session")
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

func leaderTestStatus(large bool) core.ServiceStatus {
	name := model.QualifiedServiceName{Tenant: "tenant", Service: "service"}
	var domains []core.DomainLoadInfo
	if large {
		domains = append(domains, core.NewDomainLoadInfo(model.DomainName(strings.Repeat("x", 2*raftchunking.ChunkSize)), core.DomainTrackerSnapshot{}, nil))
	}
	return core.NewServiceStatus(core.NewServiceLoadInfo(name, domains))
}
