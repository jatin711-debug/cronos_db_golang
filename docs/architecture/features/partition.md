# Partition Runtime Architecture

## Purpose

The partition module is the core execution unit that groups WAL, scheduler, dedup, consumer, and delivery state.

## Key Files

- [internal/partition/manager.go](../../../internal/partition/manager.go) — partition lifecycle, creation/routing, admission control, and release/shutdown.
- [internal/partition/settling.go](../../../internal/partition/settling.go) — the mark of a partition that is being opened, started or promoted, and who waits for it.
- [internal/partition/leadership.go](../../../internal/partition/leadership.go) — leader promotion/demotion, epoch fencing, follower wiring, replica position queries, and `SyncPartitionFromLeader` (bulk install trigger).
- [internal/partition/replay.go](../../../internal/partition/replay.go) — WAL dedup recovery (`recoverDedupFromWAL`) and periodic compaction dispatch.
- [internal/partition/dedup_progress.go](../../../internal/partition/dedup_progress.go) — how far into the log the message IDs are recorded, and the recording of them on a follower.
- [internal/partition/timers.go](../../../internal/partition/timers.go) — reads the log for the events that are not due yet, in the background.
- [internal/partition/status.go](../../../internal/partition/status.go) — manager stats, replica offset/ISR inspection, leader reports, and partition load status.
- [internal/partition/split.go](../../../internal/partition/split.go) — online partition split. **Experimental**: `PartitionService` refuses a split unless the node runs with `--dev --experimental-features`.
- [internal/partition/retention.go](../../../internal/partition/retention.go) — `PruneWAL` (compaction, retention and operator pruning; leader-only and log-start-only in a cluster) and `FollowLogStart` on followers.
- [internal/partition/dedup_progress.go](../../../internal/partition/dedup_progress.go), [missing_ids.go](../../../internal/partition/missing_ids.go) — how far the message IDs of the log are recorded, and those of events that this replica never had ([dedup.md](dedup.md)).
- [internal/partition/disk_pressure.go](../../../internal/partition/disk_pressure.go) — disk-pressure monitoring, emergency compaction callback.
- [internal/partition/backpressure.go](../../../internal/partition/backpressure.go) — admission control across ready queue, timing wheel depth, and in-flight deliveries.
- [internal/partition/changefeed.go](../../../internal/partition/changefeed.go), [backup.go](../../../internal/partition/backup.go) — the leader-only change feed and its stored position ([cdc.md](cdc.md)); the node-wide backup, which includes `changefeed.json` and cuts all partitions' logs at one instant.
- [internal/partition/lifecycle.go](../../../internal/partition/lifecycle.go), [replicated_lifecycle.go](../../../internal/partition/replicated_lifecycle.go) — lifecycle index, mutation/delivery exclusion and replicated activation.
- [internal/partition/term_start.go](../../../internal/partition/term_start.go) — durable format marker and current-term leadership proof.
- [internal/partition/recovery_snapshot.go](../../../internal/partition/recovery_snapshot.go) — consistent lifecycle recovery-state capture and import across WAL generation swaps.

## Main Flow

1. Partition manager creates and starts partition runtime components.
2. Routing resolves partition ownership for publish/replay paths.
3. Leader/follower transitions attach replication responsibilities.
4. Compaction removes finished segments; online split is experimental (see above).

## Production Decisions

- Partition-level encapsulation limits blast radius: each partition owns WAL, scheduler, dedup, dispatcher, worker, consumer groups, **DLQ**, and optional leader/follower replication roles.
- **Standalone** mode creates all partitions at startup; **cluster** mode creates partition 0 for shared state and **lazy-creates** others on first use.
- Create path wires **`NewDeadLetterQueue` + `NewDispatcherWithDLQ`** so delivery failures are durable.
- Start path runs **dedup WAL recovery**, takes publishes, and then loads the **timers** (`loadTimers`): only events whose time has not come are scheduled again. Events already due stay in the log; each subscription reads what its group has not finished from the log at its consumers' pace (`redriveRetained` in [subscribe.go](../../../internal/api/subscribe.go)), so a restart does not load the undelivered backlog into memory.
- A recovery or promotion that fails on the log is tried again ([recovery_retry.go](../../../internal/partition/recovery_retry.go)). A replica whose promotion failed is soon fit to follow again, since a follower schedules nothing, but the next promotion walks the log anew: after the second failure in a row they are 10 seconds apart, then twice as long each time, 5 minutes at most.
- **A takeover does not wait for the log to be read.** Of the message IDs, the new leader lacks only those of the last moments (see [Deduplication](dedup.md)). Events that are not due yet are loaded after the partition has begun to take publishes and subscriptions. Segments whose events are all due are skipped by their index (`WAL.TimeSpan`), and one partition is loaded at a time. `cronos_partition_timers_loading` is 1 meanwhile. An event that comes due before it was loaded is delivered late, never early. If the log cannot be read, a leader steps down after three attempts, and a standalone partition closes until a recovery succeeds.
- Opening or starting a partition reads its log, which takes as long as the log is long; so does promoting one whose message IDs are not recorded, which happens only in an election: a handoff waits for them. The manager lock is not held for it: the partition is marked, requests for it wait until the mark is gone, and the node's other partitions go on. At most two partitions (`maxLogWalks`) are read at a time, for the memory it takes; the next ones wait for a turn.
- Partition storage uses WAL v2 and default fsync mode `batch`.
- Epoch handling fences stale leaders; `ReplicateMu` preserves offset order on the RF>1 write path only.
- A pruning pass reads the segments that may go without `ReplicateMu` or the lifecycle gate, and takes them to remove a segment or to move an event. Between the two it holds `pruneMu`, which comes before both.
- Admission control and disk monitor prevent overload and trigger emergency compaction.
- `--event-lifecycle` enables future-event state queries, cancellation and
  rescheduling. The disk-backed index tracks heads without payloads and is
  rebuilt before readers run. A staged mutation suppresses its predecessor
  but does not make it removable; acceptance requires the current-term proof.
- Lifecycle snapshot install captures the accepted boundary, epoch, consumer
  progress and dead letters with the WAL generation. Startup resumes an
  interrupted state import before serving; suffix replacement clears stale
  completions and rebuilds the index before offsets can be reused.
- See the [lifecycle contract](../../RETENTION_AND_EVENT_LIFECYCLE.md) and
  [term-start protocol](../../REPLICATION_TERM_START.md) for rolling-upgrade
  requirements, internal offsets and unsupported combinations.

## PartitionService RPCs

`PartitionService` (`internal/api/partition_handler.go`) is on the public listener. With auth on, the read RPCs need a valid token only; the three mutating ones need global `"admin": true` ([authorization by RPC](auth.md#authorization-by-rpc)).

| RPC | Behavior |
|-----|----------|
| `GetPartition` | Topic, leader and replica IDs (from the cluster manager when clustered) and, if the partition is loaded here, high watermark, last offset, segment count and disk usage. `NotFound` otherwise. |
| `ListPartitions` | Partition metadata without storage statistics, sorted by ID, optionally filtered by `topic`. A cluster node lists every partition of the cluster, a standalone node its local ones. The response carries `node_addresses` (client addresses of nodes started with `--advertise-grpc-addr`, never internal ones) and `discovery_version` 1; clients use it to find leaders. |
| `GetWALStatus` | Local WAL of one partition: segment file names, first and last offset, oldest and newest segment timestamps, total bytes. `index_entries` and `available_space_bytes` are always 0. `NotFound` if the partition is not local. |
| `GetSchedulerStatus` | See [scheduler.md](scheduler.md). |
| `Compact`, `RunRetention` | Prune the WAL of one local partition through `PruneWAL` ([compliance.md](compliance.md)). Admin. |
| `SplitPartition` | Splits a partition at an offset into a new partition. Admin, then **experimental and development-only**: unless the node runs with `--dev --experimental-features` it returns `Unimplemented` ("online partition splitting is disabled; use fixed partitions in production"), and production mode refuses the flag. It is also refused for a lifecycle-mode partition. Treat it as unsupported. |

## Debug Pointers

- Missing partition errors: [internal/partition/manager.go](../../../internal/partition/manager.go)
- Ownership transitions: [internal/partition/leadership.go](../../../internal/partition/leadership.go)
- Split behavior (experimental): [internal/partition/split.go](../../../internal/partition/split.go)

## Related Diagrams

- [System overview](../README.md#system-overview)
- [Cluster rebalance](cluster.md#cluster-rebalance)
