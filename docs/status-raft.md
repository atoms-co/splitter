# Service status Raft group

Splitter can run an independent Raft group for service status in the same
process as control Raft. Each group has its own membership, leader election,
storage, and listeners.

| Group | gRPC | Raft | Default data directory |
| --- | --- | --- | --- |
| Control | 50051 public, 50052 internal | 50053 | `/data/<raft_id>` |
| Status | 1055 | 1054 | `/status_data/<raft_id>` |

Pass `--status_raft_enabled` to `splitter start` on each configured peer to
enable the group. The flag defaults to off. Set `--status_data_path` to a
separate persistent volume for status logs and snapshots. Use
`--status_rpc_port` and `--status_raft_port` to override the listener ports.
Status bootstrap uses the configured control peer hosts on the status gRPC
port. Status Raft starts with an empty store.

The status gRPC listener serves cluster membership and status sessions. A
session registers a qualified service name and receives the latest stored
status if one is available. HashiCorp's Raft chunking library splits large
reports into bounded log entries and reassembles them before publishing.

Coordinator reporting continues to use the control group.
