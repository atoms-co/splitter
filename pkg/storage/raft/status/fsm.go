// Package status isolates derived service load data from Splitter control persistence.
package status

import (
	"context"
	"io"
	"sync"
	"time"

	raftchunking "github.com/hashicorp/go-raftchunking"
	"github.com/hashicorp/raft"

	"go.atoms.co/lib/encoding/protox"
	"go.atoms.co/lib/log"
	"go.atoms.co/lib/mapx"

	pb "go.atoms.co/splitter/pb/private"
	"go.atoms.co/splitter/pkg/core"
	"go.atoms.co/splitter/pkg/model"
)

// FSM reassembles Raft writes before publishing whole service statuses.
// Snapshots contain completed statuses and in-progress chunks.
type FSM struct {
	*raftchunking.ChunkingFSM
	statuses *statusFSM
}

func NewFSM() *FSM {
	statuses := &statusFSM{
		services: map[model.QualifiedServiceName]core.ServiceStatus{},
		chunks:   raftchunking.NewInmemChunkStorage(),
	}
	return &FSM{ChunkingFSM: raftchunking.NewChunkingFSM(statuses, statuses.chunks), statuses: statuses}
}

func (f *FSM) Get(service model.QualifiedServiceName) (core.ServiceStatus, bool) {
	return f.statuses.get(service)
}

func (f *FSM) Apply(entry *raft.Log) (result any) {
	start := time.Now()
	defer func() {
		response := result
		if success, ok := response.(raftchunking.ChunkingSuccess); ok {
			response = success.Response
		}
		err, _ := response.(error)
		if err != nil {
			log.Errorf(context.Background(), "Failed to apply status raft log at index %d, term %d: %v", entry.Index, entry.Term, err)
		}
		recordFSMActionLatency(time.Since(start), "apply", err)
		recordFSMMessageSize(len(entry.Data), "_all", "apply")
	}()

	log.Infof(context.Background(), "Applying status raft log at index %d, term %d (%d bytes)", entry.Index, entry.Term, len(entry.Data))
	return f.ChunkingFSM.Apply(entry)
}

type statusFSM struct {
	mu       sync.Mutex
	services map[model.QualifiedServiceName]core.ServiceStatus
	chunks   *raftchunking.InmemChunkStorage
}

func (f *statusFSM) get(service model.QualifiedServiceName) (core.ServiceStatus, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	s, ok := f.services[service]
	return s, ok
}

func (f *statusFSM) Apply(entry *raft.Log) any {
	value, err := decodeStatus(entry.Data)
	if err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.services[value.Load().Service()] = value
	return nil
}

func (f *statusFSM) Snapshot() (_ raft.FSMSnapshot, err error) {
	start := time.Now()
	var state StatusSnapshot
	defer func() {
		size := state.Size()
		if err != nil {
			log.Errorf(context.Background(), "Failed to capture status raft snapshot: %v", err)
		}
		recordFSMActionLatency(time.Since(start), "snapshot", err)
		recordFSMMessageSize(size, "_all", "snapshot")
	}()

	f.mu.Lock()
	defer f.mu.Unlock()
	chunks, err := f.chunks.GetChunks()
	if err != nil {
		return nil, err
	}
	state, err = NewStatusSnapshot(mapx.Values(f.services), chunks)
	if err != nil {
		return nil, err
	}

	log.Infof(context.Background(), "Captured status raft snapshot (%d bytes)", state.Size())
	return &snapshot{state: state}, nil
}

func (f *statusFSM) Restore(reader io.ReadCloser) (err error) {
	start := time.Now()
	action := "restore/read"
	var size int
	defer func() {
		if err != nil {
			log.Errorf(context.Background(), "Failed to restore status raft snapshot during %s: %v", action, err)
		}
		recordFSMActionLatency(time.Since(start), action, err)
		recordFSMMessageSize(size, "_all", action)
	}()
	data, err := io.ReadAll(reader)
	size = len(data)
	if err != nil {
		return err
	}

	action = "restore/unmarshal"
	state, err := decodeSnapshot(data)
	if err != nil {
		return err
	}

	action = "restore/chunks"
	chunkDecodeStart := time.Now()
	chunks, err := state.ChunkState()
	if err != nil {
		log.Warnf(context.Background(), "Dropping pending chunks from status raft snapshot: %v", err)
		recordFSMActionLatency(time.Since(chunkDecodeStart), action, err)
		chunks = nil
	}

	action = "restore"
	services := make(map[model.QualifiedServiceName]core.ServiceStatus)
	for _, value := range state.Statuses() {
		service := value.Load().Service()
		services[service] = value
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.chunks.RestoreChunks(chunks); err != nil {
		return err
	}
	f.services = services

	log.Infof(context.Background(), "Restored status raft snapshot (%d bytes)", size)
	return nil
}

type snapshot struct {
	state StatusSnapshot
}

func (s *snapshot) Persist(sink raft.SnapshotSink) (err error) {
	start := time.Now()
	var size int
	defer func() {
		if err != nil {
			log.Errorf(context.Background(), "Failed to persist status raft snapshot on sink %s: %v", sink.ID(), err)
			_ = sink.Cancel()
		}
		recordFSMActionLatency(time.Since(start), "persist", err)
		recordFSMMessageSize(size, "_all", "persist")
	}()
	data, err := encodeSnapshot(s.state)
	size = len(data)
	if err != nil {
		return err
	}
	if _, err = sink.Write(data); err != nil {
		return err
	}

	log.Infof(context.Background(), "Persisted status raft snapshot on sink %s (%d bytes)", sink.ID(), size)
	return sink.Close()
}

func (s *snapshot) Release() {}

func decodeStatus(data []byte) (core.ServiceStatus, error) {
	value, err := protox.Unmarshal[pb.ServiceStatus](data)
	return core.WrapServiceStatus(value), err
}

func decodeSnapshot(data []byte) (StatusSnapshot, error) {
	value, err := protox.Unmarshal[pb.StatusSnapshot](data)
	return WrapStatusSnapshot(value), err
}

func encodeSnapshot(value StatusSnapshot) ([]byte, error) {
	return protox.Marshal(UnwrapStatusSnapshot(value))
}
