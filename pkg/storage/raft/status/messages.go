package status

import (
	"encoding/json"
	"fmt"

	raftchunking "github.com/hashicorp/go-raftchunking"

	"go.atoms.co/lib/encoding/protox"
	"go.atoms.co/slicex"

	splitterprivatepb "go.atoms.co/splitter/pb/private"
	"go.atoms.co/splitter/pkg/core"
)

// StatusSnapshot contains completed statuses and the pending chunks.
type StatusSnapshot struct {
	pb *splitterprivatepb.StatusSnapshot
}

func NewStatusSnapshot(statuses []core.ServiceStatus, chunks raftchunking.ChunkMap) (StatusSnapshot, error) {
	data, err := json.Marshal(raftchunking.State{ChunkMap: chunks})
	if err != nil {
		return StatusSnapshot{}, err
	}
	return WrapStatusSnapshot(&splitterprivatepb.StatusSnapshot{
		Statuses: slicex.Map(statuses, core.UnwrapServiceStatus),
		Chunks:   data,
	}), nil
}

func WrapStatusSnapshot(value *splitterprivatepb.StatusSnapshot) StatusSnapshot {
	return StatusSnapshot{pb: value}
}

func UnwrapStatusSnapshot(value StatusSnapshot) *splitterprivatepb.StatusSnapshot {
	return value.pb
}

func (s StatusSnapshot) Statuses() []core.ServiceStatus {
	return slicex.Map(s.pb.GetStatuses(), core.WrapServiceStatus)
}

func (s StatusSnapshot) Size() int {
	return protox.Size(s.pb)
}

// ChunkState decodes the library's pending chunks. Older snapshots can omit them.
func (s StatusSnapshot) ChunkState() (raftchunking.ChunkMap, error) {
	data := s.pb.GetChunks()
	if len(data) == 0 {
		return nil, nil
	}
	var state raftchunking.State
	if err := json.Unmarshal(data, &state); err != nil {
		return nil, err
	}
	for op, chunks := range state.ChunkMap {
		for index, chunk := range chunks {
			if chunk == nil {
				continue
			}
			if chunk.OpNum != op || int(chunk.SequenceNum) != index || int(chunk.NumChunks) != len(chunks) || len(chunk.Data) == 0 {
				return nil, fmt.Errorf("invalid snapshot chunk %d for operation %d", index, op)
			}
		}
	}
	return state.ChunkMap, nil
}
