package status

import (
	"bytes"
	"io"
	"strings"
	"testing"
	"time"

	raftchunking "github.com/hashicorp/go-raftchunking"
	"github.com/hashicorp/raft"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	pb "go.atoms.co/splitter/pb/private"
	"go.atoms.co/splitter/pkg/core"
	"go.atoms.co/splitter/pkg/model"
)

func testStatus(t *testing.T, large bool) *pb.ServiceStatus {
	t.Helper()
	size := 0
	if large {
		size = 2 * raftchunking.ChunkSize
	}
	return testStatusSize(t, size)
}

func testStatusSize(t *testing.T, size int) *pb.ServiceStatus {
	t.Helper()
	name := model.QualifiedServiceName{Tenant: "tenant", Service: "service"}
	var domains []core.DomainLoadInfo
	if size > 0 {
		domains = append(domains, core.NewDomainLoadInfo(model.DomainName(strings.Repeat("x", size)), core.DomainTrackerSnapshot{}, nil))
	}
	return core.UnwrapServiceStatus(core.NewServiceStatus(core.NewServiceLoadInfo(name, domains)))
}

type testApplyFuture struct{ response any }

func (f testApplyFuture) Error() error { return nil }

func (f testApplyFuture) Response() any { return f.response }

func (f testApplyFuture) Index() uint64 { return 0 }

// Capture the library's actual write format so tests exercise the production codec.
func testChunks(t *testing.T, value *pb.ServiceStatus) []*raft.Log {
	t.Helper()
	data, err := proto.Marshal(value)
	require.NoError(t, err)
	var entries []*raft.Log
	future := raftchunking.ChunkingApply(data, nil, 0, func(entry raft.Log, _ time.Duration) raft.ApplyFuture {
		entry.Term = 1
		entries = append(entries, &entry)
		require.LessOrEqual(t, len(entry.Data), raftchunking.ChunkSize)
		return testApplyFuture{}
	})
	require.NoError(t, future.Error())
	return entries
}

func applyChunk(t *testing.T, fsm *FSM, entry *raft.Log) error {
	t.Helper()
	response := fsm.Apply(entry)
	if success, ok := response.(raftchunking.ChunkingSuccess); ok {
		response = success.Response
	}
	err, _ := response.(error)
	return err
}

func publish(t *testing.T, fsm *FSM, value *pb.ServiceStatus) {
	t.Helper()
	parts := testChunks(t, value)
	for _, part := range parts[:len(parts)-1] {
		require.NoError(t, applyChunk(t, fsm, part))
	}
	success, ok := fsm.Apply(parts[len(parts)-1]).(raftchunking.ChunkingSuccess)
	require.True(t, ok, "the final chunk must publish a whole status")
	require.Nil(t, success.Response)
}

func requireStatus(t *testing.T, fsm *FSM, expected *pb.ServiceStatus) {
	t.Helper()
	value := core.WrapServiceStatus(expected)
	actual, ok := fsm.Get(value.Load().Service())
	require.True(t, ok)
	require.True(t, value.Equal(actual))
}

func TestGetReportsExistence(t *testing.T) {
	fsm := NewFSM()
	expected := testStatus(t, false)
	service := core.WrapServiceStatus(expected).Load().Service()
	actual, ok := fsm.Get(service)
	require.False(t, ok)
	require.Equal(t, core.ServiceStatus{}, actual)
	publish(t, fsm, expected)
	requireStatus(t, fsm, expected)
}

func TestChunkPublicationIsAtomic(t *testing.T) {
	fsm := NewFSM()
	first := testStatus(t, false)
	publish(t, fsm, first)
	updated := testStatus(t, true)
	parts := testChunks(t, updated)
	require.Greater(t, len(parts), 1)
	for _, part := range parts[:len(parts)-1] {
		require.NoError(t, applyChunk(t, fsm, part))
		requireStatus(t, fsm, first)
	}
	require.NoError(t, applyChunk(t, fsm, parts[len(parts)-1]))
	requireStatus(t, fsm, updated)
	publish(t, fsm, first)
	requireStatus(t, fsm, first)
}

func TestInterleavedServiceReports(t *testing.T) {
	fsm := NewFSM()
	first, second := testStatus(t, true), testStatusSize(t, raftchunking.ChunkSize)
	second.Load.Service.Service = "other-service"
	firstParts, secondParts := testChunks(t, first), testChunks(t, second)
	values := []*pb.ServiceStatus{first, second}
	for i := range max(len(firstParts), len(secondParts)) {
		for j, parts := range [][]*raft.Log{firstParts, secondParts} {
			if i >= len(parts) {
				continue
			}
			require.NoError(t, applyChunk(t, fsm, parts[i]))
			actual, ok := fsm.Get(core.WrapServiceStatus(values[j]).Load().Service())
			if i < len(parts)-1 {
				require.False(t, ok)
				require.Equal(t, core.ServiceStatus{}, actual)
			} else {
				require.True(t, ok)
				require.True(t, core.WrapServiceStatus(values[j]).Equal(actual))
			}
		}
	}
}

func TestTermChangeRequiresWholeReport(t *testing.T) {
	fsm := NewFSM()
	previous, updated := testStatus(t, false), testStatus(t, true)
	publish(t, fsm, previous)
	parts := testChunks(t, updated)
	require.NoError(t, applyChunk(t, fsm, parts[0]))
	for _, part := range parts[1:] {
		part.Term = 2
		require.NoError(t, applyChunk(t, fsm, part))
	}
	requireStatus(t, fsm, previous)
	for _, part := range testChunks(t, updated) {
		part.Term = 2
		require.NoError(t, applyChunk(t, fsm, part))
	}
	requireStatus(t, fsm, updated)
}

type testSink struct{ bytes.Buffer }

func (*testSink) ID() string { return "snapshot" }

func (*testSink) Cancel() error { return nil }

func (*testSink) Close() error { return nil }

func snapshotBytes(t *testing.T, fsm *FSM) []byte {
	t.Helper()
	snapshot, err := fsm.Snapshot()
	require.NoError(t, err)
	defer snapshot.Release()
	sink := &testSink{}
	require.NoError(t, snapshot.Persist(sink))
	return sink.Bytes()
}

func TestSnapshotRestoresIncompleteWrites(t *testing.T) {
	for _, running := range []bool{false, true} {
		name := "fresh FSM"
		if running {
			name = "running FSM"
		}
		t.Run(name, func(t *testing.T) {
			fsm := NewFSM()
			previous, updated := testStatus(t, false), testStatus(t, true)
			publish(t, fsm, previous)
			parts := testChunks(t, updated)
			require.Greater(t, len(parts), 2)
			require.NoError(t, applyChunk(t, fsm, parts[0]))
			require.NoError(t, applyChunk(t, fsm, parts[len(parts)-1]))
			snapshot, err := fsm.Snapshot()
			require.NoError(t, err)
			defer snapshot.Release()
			// Completing a later report cannot modify the captured chunk buffers.
			publish(t, fsm, updated)
			other := testStatus(t, true)
			other.Load.Service.Service = "other-service"
			publish(t, fsm, other)
			otherService := core.WrapServiceStatus(other).Load().Service()
			otherParts := testChunks(t, other)
			require.NoError(t, applyChunk(t, fsm, otherParts[0]))
			sink := &testSink{}
			require.NoError(t, snapshot.Persist(sink))
			restored := fsm
			if !running {
				restored = NewFSM()
			}
			require.NoError(t, restored.Restore(io.NopCloser(bytes.NewReader(sink.Bytes()))))
			requireStatus(t, restored, previous)
			_, ok := restored.Get(otherService)
			require.False(t, ok, "restore must remove services absent from the snapshot")
			state, err := restored.CurrentState()
			require.NoError(t, err)
			require.Len(t, state.ChunkMap, 1, "replace pre-restore uploads with exactly the snapshotted upload")
			for _, part := range parts[1 : len(parts)-1] {
				require.NoError(t, applyChunk(t, restored, part))
			}
			if running {
				requireStatus(t, restored, updated)
				state, err = restored.CurrentState()
				require.NoError(t, err)
				require.Empty(t, state.ChunkMap)
			} else {
				// A fresh chunker starts at term zero and clears restored chunks
				// when it encounters the first nonzero log term.
				requireStatus(t, restored, previous)
			}
		})
	}
}

func TestSnapshotRestoredChunksRespectTermChange(t *testing.T) {
	fsm := NewFSM()
	previous, updated := testStatus(t, false), testStatus(t, true)
	publish(t, fsm, previous)
	parts := testChunks(t, updated)
	require.NoError(t, applyChunk(t, fsm, parts[0]))
	data := snapshotBytes(t, fsm)
	require.NoError(t, fsm.Restore(io.NopCloser(bytes.NewReader(data))))
	for _, part := range parts[1:] {
		entry := *part
		entry.Term = 2
		require.NoError(t, applyChunk(t, fsm, &entry))
	}
	requireStatus(t, fsm, previous)
	for _, part := range testChunks(t, updated) {
		part.Term = 2
		require.NoError(t, applyChunk(t, fsm, part))
	}
	requireStatus(t, fsm, updated)
}

func TestRestoreDropsInvalidChunkState(t *testing.T) {
	for _, tc := range []struct {
		name string
		data string
	}{
		{name: "malformed JSON", data: "invalid chunk state"},
		{name: "incompatible metadata", data: `{"ChunkMap":{"1":[{"OpNum":1,"SequenceNum":1,"NumChunks":1,"Data":"eA=="}]}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fsm := NewFSM()
			previous, updated := testStatus(t, false), testStatus(t, true)
			publish(t, fsm, previous)
			parts := testChunks(t, updated)
			require.NoError(t, applyChunk(t, fsm, parts[0]))

			data, err := proto.Marshal(&pb.StatusSnapshot{
				Statuses: []*pb.ServiceStatus{updated},
				Chunks:   []byte(tc.data),
			})
			require.NoError(t, err)
			require.NoError(t, fsm.Restore(io.NopCloser(bytes.NewReader(data))))
			requireStatus(t, fsm, updated)
			state, err := fsm.CurrentState()
			require.NoError(t, err)
			require.Empty(t, state.ChunkMap)
		})
	}
}

func TestSnapshotStoresWholePublishedStatus(t *testing.T) {
	fsm := NewFSM()
	value := testStatus(t, true)
	publish(t, fsm, value)
	data := snapshotBytes(t, fsm)
	require.Greater(t, len(data), raftchunking.ChunkSize)
	saved := &pb.StatusSnapshot{}
	require.NoError(t, proto.Unmarshal(data, saved))
	require.Len(t, saved.GetStatuses(), 1)
	require.True(t, proto.Equal(value, saved.GetStatuses()[0]))
	chunks, err := WrapStatusSnapshot(saved).ChunkState()
	require.NoError(t, err)
	require.Empty(t, chunks)
	restored := NewFSM()
	require.NoError(t, restored.Restore(io.NopCloser(bytes.NewReader(data))))
	requireStatus(t, restored, value)
}

func TestRestoreSnapshotWithoutChunkState(t *testing.T) {
	fsm := NewFSM()
	updated := testStatus(t, true)
	parts := testChunks(t, updated)
	require.NoError(t, applyChunk(t, fsm, parts[0]))
	previous := testStatus(t, false)
	data, err := proto.Marshal(&pb.StatusSnapshot{Statuses: []*pb.ServiceStatus{previous}})
	require.NoError(t, err)
	require.NoError(t, fsm.Restore(io.NopCloser(bytes.NewReader(data))))
	state, err := fsm.CurrentState()
	require.NoError(t, err)
	require.Empty(t, state.ChunkMap)
	requireStatus(t, fsm, previous)
}
