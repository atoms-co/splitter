package status

import (
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/stretchr/testify/require"

	"go.atoms.co/splitter/pkg/core"
	"go.atoms.co/splitter/pkg/model"
)

type raftGroup struct {
	nodes      []*raft.Raft
	transports []*raft.InmemTransport
	fsms       []raft.FSM
}

func newRaftGroup(t *testing.T, prefix string, makeFSM func() raft.FSM) *raftGroup {
	t.Helper()
	group := &raftGroup{}
	configuration := raft.Configuration{}
	for i := range 3 {
		address := raft.ServerAddress(fmt.Sprintf("%s-%d", prefix, i))
		_, transport := raft.NewInmemTransport(address)
		group.transports = append(group.transports, transport)
		configuration.Servers = append(configuration.Servers, raft.Server{ID: raft.ServerID(address), Address: address, Suffrage: raft.Voter})
	}
	group.connect()
	for i, transport := range group.transports {
		config := raft.DefaultConfig()
		config.LocalID = configuration.Servers[i].ID
		config.HeartbeatTimeout, config.ElectionTimeout, config.LeaderLeaseTimeout = 100*time.Millisecond, 100*time.Millisecond, 50*time.Millisecond
		config.CommitTimeout, config.LogOutput, config.MaxAppendEntries = 5*time.Millisecond, io.Discard, 1
		store := raft.NewInmemStore()
		fsm := makeFSM()
		node, err := raft.NewRaft(config, fsm, store, store, raft.NewInmemSnapshotStore(), transport)
		require.NoError(t, err)
		group.nodes = append(group.nodes, node)
		group.fsms = append(group.fsms, fsm)
	}
	t.Cleanup(func() {
		for _, node := range group.nodes {
			require.NoError(t, node.Shutdown().Error())
		}
		for _, transport := range group.transports {
			require.NoError(t, transport.Close())
		}
	})
	require.NoError(t, group.nodes[0].BootstrapCluster(configuration).Error())
	group.leader(t)
	return group
}

func (g *raftGroup) connect() {
	for i, transport := range g.transports {
		for j, peer := range g.transports {
			if i != j {
				transport.Connect(peer.LocalAddr(), peer)
			}
		}
	}
}

func (g *raftGroup) leader(t *testing.T) int {
	t.Helper()
	index := -1
	require.Eventually(t, func() bool {
		for i, node := range g.nodes {
			if node.State() == raft.Leader {
				index = i
				return true
			}
		}
		return false
	}, 5*time.Second, 10*time.Millisecond)
	return index
}

func newTestStore(t *testing.T) *Storage {
	t.Helper()
	group := newRaftGroup(t, "status", func() raft.FSM { return NewFSM() })
	i := group.leader(t)
	return NewStorage(raft.ServerID(group.transports[i].LocalAddr()), group.nodes[i], group.fsms[i].(*FSM))
}

func TestStoreReadWrite(t *testing.T) {
	store := newTestStore(t)
	ctx := t.Context()
	value := core.WrapServiceStatus(testStatusSize(t, 5*1024*1024))
	before, err := store.Read(ctx, value.Load().Service())
	require.NoError(t, err)
	require.Nil(t, core.UnwrapServiceStatus(before))
	require.NoError(t, store.Write(ctx, value))
	after, err := store.Read(ctx, value.Load().Service())
	require.NoError(t, err)
	require.True(t, value.Equal(after), "a whole status larger than one Raft entry must round trip")

}

func TestStoreRejectsFollower(t *testing.T) {
	group := newRaftGroup(t, "follower", func() raft.FSM { return NewFSM() })
	i := (group.leader(t) + 1) % len(group.nodes)
	store := NewStorage(raft.ServerID(group.transports[i].LocalAddr()), group.nodes[i], group.fsms[i].(*FSM))
	value := core.WrapServiceStatus(testStatus(t, false))
	_, err := store.Read(t.Context(), value.Load().Service())
	require.ErrorIs(t, err, ErrNotLeader)
	require.ErrorIs(t, store.Write(t.Context(), value), ErrNotLeader)
}

func TestStoreLeadershipUsesConfiguredRaftID(t *testing.T) {
	group := newRaftGroup(t, "identity", func() raft.FSM { return NewFSM() })
	i := group.leader(t)
	store := NewStorage(raft.ServerID("another-node"), group.nodes[i], group.fsms[i].(*FSM))
	require.False(t, store.isLeader(), "the supplied local ID must match the elected leader ID")
	_, err := store.Read(t.Context(), model.QualifiedServiceName{})
	require.ErrorIs(t, err, ErrNotLeader)
}
