package status

import (
	"context"
	"fmt"
	"time"

	raftchunking "github.com/hashicorp/go-raftchunking"
	"github.com/hashicorp/raft"

	"go.atoms.co/lib/encoding/protox"
	"go.atoms.co/lib/log"
	"go.atoms.co/lib/metrics"

	"go.atoms.co/splitter/pkg/core"
	"go.atoms.co/splitter/pkg/model"
)

const (
	// applyDeadline is the deadline for apply I/O. If an apply takes longer, we time out
	// and are unsure whether it was applied or not.
	applyDeadline = 15 * time.Second
)

var ErrNotLeader = fmt.Errorf("not the raft leader")

var applyLatency = metrics.NewHistogram("co.atoms/splitter/status_apply_latency", "Status group apply latency", nil, core.ResultKey)

// Storage persists whole service statuses in the status Raft group.
// The leader serializes calls, and Raft operations are awaited synchronously.
type Storage struct {
	raftID raft.ServerID
	raft   *raft.Raft
	fsm    *FSM
}

func NewStorage(raftID raft.ServerID, r *raft.Raft, fsm *FSM) *Storage {
	return &Storage{raftID: raftID, raft: r, fsm: fsm}
}

// Read waits for preceding Raft writes before returning the completed status.
// A zero ServiceStatus means no history is stored for the service.
func (s *Storage) Read(ctx context.Context, service model.QualifiedServiceName) (core.ServiceStatus, error) {
	if !s.isLeader() {
		return core.ServiceStatus{}, ErrNotLeader
	}
	if err := s.raft.Barrier(applyDeadline).Error(); err != nil {
		return core.ServiceStatus{}, fmt.Errorf("failed to create barrier: %v", err)
	}
	value, _ := s.fsm.Get(service)
	return value, nil
}

// Write delegates chunked Raft writes and whole-message reassembly to go-raftchunking.
func (s *Storage) Write(ctx context.Context, status core.ServiceStatus) (err error) {
	if !s.isLeader() {
		return ErrNotLeader
	}

	service := status.Load().Service()
	if service == (model.QualifiedServiceName{}) {
		return fmt.Errorf("missing service name in status report: %w", model.ErrInvalid)
	}

	data, err := protox.Marshal(core.UnwrapServiceStatus(status))
	if err != nil {
		return fmt.Errorf("encode service status: %w", err)
	}
	deadline, ok := ctx.Deadline()
	if !ok {
		deadline = time.Now().Add(applyDeadline)
	}
	timeout := time.Until(deadline)
	if timeout <= 0 {
		return context.DeadlineExceeded
	}
	start := time.Now()
	defer func() {
		applyLatency.Observe(ctx, time.Since(start), core.ResultErrorTag(err))
		if err != nil {
			log.Errorf(ctx, "Failed to write status for %v: %v", service, err)
		}
	}()

	future := raftchunking.ChunkingApply(data, nil, timeout, s.raft.ApplyLog)
	if err := future.Error(); err != nil {
		return err
	}
	response := future.Response()
	if err, ok := response.(error); ok {
		return err
	}
	success, ok := response.(raftchunking.ChunkingSuccess)
	if !ok {
		// Committing a final chunk does not guarantee that the upload completed.
		return fmt.Errorf("status upload did not complete: %w", raft.ErrLeadershipLost)
	}
	err, _ = success.Response.(error)
	return err
}

func (s *Storage) isLeader() bool {
	_, leaderID := s.raft.LeaderWithID()
	return s.raftID == leaderID
}
