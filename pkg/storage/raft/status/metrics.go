package status

import (
	"context"
	"time"

	"go.atoms.co/lib/metrics"

	"go.atoms.co/splitter/pkg/core"
	"go.atoms.co/splitter/pkg/model"
)

var (
	fsmActionLatency = metrics.NewHistogram("co.atoms/splitter/status_raft_fsm_action_latency", "Status Raft FSM action latency", nil, core.ActionKey, core.ResultKey)
	fsmMessageSize   = metrics.NewByteHistogram("co.atoms/splitter/status_raft_message_size", "Status Raft FSM message size", &metrics.BucketOptions{
		UserDefinedBuckets: []float64{
			1024,
			4096,
			16_384,
			65_536,
			262_144,
			1_048_576,
			4_194_304,
			16_777_216,
			67_108_864,
		},
		DistributionType: metrics.UserDefined,
	}, core.TenantKey, core.MessageTypeKey)
)

func recordFSMActionLatency(latency time.Duration, action string, err error) {
	fsmActionLatency.Observe(context.Background(), latency, core.ActionTag(action), core.ResultErrorTag(err))
}

func recordFSMMessageSize(size int, tenant model.TenantName, messageType string) {
	fsmMessageSize.Observe(context.Background(), float64(size), core.TenantTag(tenant), core.MessageTypeTag(messageType))
}
