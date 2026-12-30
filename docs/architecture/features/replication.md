# Replication Architecture

## Purpose

Replication keeps partition data synchronized across intra-cluster followers
and pushes events to remote regions for geo-resilience. Two distinct paths
exist:

- **Intra-cluster replication** (`internal/replication/leader.go`,
  `internal/replication/follower.go`) — synchronous, quorum-acked leader →
  follower streaming over a dedicated internal gRPC listener
  (`internal/api/internal_grpc_server.go`), with optional mTLS
  (`internal/replication/mtls.go`).
- **Cross-region replication** (`internal/replication/region.go`) —
  asynchronous, best-effort batched push via the separate
  `CrossRegionService` gRPC service. No ISR semantics; fire-and-forget.
  **Experimental**: a node with `CRONOS_REGIONS` set refuses to start without
  `--dev --experimental-features`, and the service is registered only there.
  Production mode refuses `--experimental-features`, so production has no
  cross-region replication.

## Key Files

- [internal/replication/leader.go](../../../internal/replication/leader.go) (and `leader_replicate.go`, `leader_quorum.go`, `leader_maintenance.go`) — `Leader.Replicate`, `Leader.catchUpFollower`, `FollowerInfo` management, ISR/quorum accounting.
- [internal/replication/follower.go](../../../internal/replication/follower.go) — `Follower.InstallSnapshot`, `Follower.dialCredentials`, follower-side state.
- [internal/replication/mtls.go](../../../internal/replication/mtls.go) — `MTLSConfig`, `BuildClientTLS` (client configuration that re-reads the certificate, key and CA when their files change), `BuildClientTLSConfig`, `BuildServerTLSConfig`.
- [internal/replication/region.go](../../../internal/replication/region.go) — `CrossRegionReplicator`, per-region batched async push.
- [internal/api/replication_server.go](../../../internal/api/replication_server.go) — `ReplicationServiceHandler.Append`, `.Sync`, `.Snapshot`, `.Position` (where a replica's log ends; fences for elections), `.LeaderReport` (in-sync replicas and offsets of the partitions a node leads; the source of the admin topology), `.SyncConsumerProgress` (consumer progress and change-feed position from the leader), `.MessageIDs` (message IDs of events that are not in the log any more, for a replica that never had them).
- [internal/api/internal_grpc_server.go](../../../internal/api/internal_grpc_server.go) — `InternalGRPCServer`, registers `ReplicationServiceServer` and `RaftServiceServer` on a separate gRPC listener (default `:7947`).
- [internal/api/crossregion_server.go](../../../internal/api/crossregion_server.go) — `CrossRegionServiceServer` handler.
- [internal/partition/leadership.go](../../../internal/partition/leadership.go) — `PartitionManager.SyncPartitionFromLeader` (the trigger path for bulk snapshot install during node join).
- [internal/cluster/manager.go](../../../internal/cluster/manager.go) — `Manager.JoinCluster` (calls `SyncPartitionFromLeader` for every partition the joining node owns; the cluster router also calls it during partition moves, `internal/cluster/router.go`).

## Main Flow (intra-cluster)

1. A publish enters `Leader.Replicate(events)` with a contiguous batch.
2. `Leader` snapshots its follower list and `minISR` under a read lock.
3. For each connected follower, `sendToFollower` issues a gRPC append carrying `PartitionId`, `Events`,
   `ExpectedNextOffset`, `Term`, `PrevLogTerm`, and an IEEE CRC32 batch
   checksum (`computeBatchChecksum`).
   Legacy partitions use `Append`; term-start partitions use `AppendTermStart`,
   including probes and catch-up, with separate term-start and lifecycle format
   versions. `AppendLifecycle` is the lifecycle-only compatibility transport.
   An incompatible receiver is refused; there is no downgrade to plain append.
4. The follower handler (`ReplicationServiceHandler.Append`) verifies the
   batch checksum, then decides whether the sender may write: it rejects a
   term older than the one it has accepted and a second node claiming a term
   another node already holds, and records a newer term and its leader on
   disk before applying anything. Entries it already holds are compared with
   the leader's and appended via `WAL.AppendReplicatedBatch` (see
   [Leadership and fencing](#leadership-and-fencing)).
5. The leader returns success to the client only after at least
   `min-insync-replicas` **replicas including the leader itself** have
   acknowledged (i.e. minISR−1 followers). It returns as soon as that
   quorum is reached, or as soon as it can no longer be reached; sends to
   the remaining followers finish in the background, in offset order.
   Each `Append` RPC is bounded by `--replication-timeout`.
6. The leader's own disk works at the same time. A publish holds the
   partition's publish lock while it appends and queues its sends, and waits
   outside it both for its followers and for the sync of the leader's log
   (`WAL.AppendBatchDeferred`), so the publishes that arrive during one sync
   share the next. A follower can therefore acknowledge an entry before the
   leader holds it durably. Until it does, the leader does not count itself
   among the replicas that hold the entry (`WAL.DurableThrough`,
   `Leader.replicaCountOffset`): the entry is not acknowledged to its
   publisher and is not handed to consumers.

Replica counting alone cannot commit an earlier leader's entries. In v0.8.0
term-start mode, promotion or reactivation first appends and fsyncs a
current-term control record. `Leader.QuorumOffset` exposes a committed prefix
only once the required replicas hold that record or a later entry. Delivery,
held-write resolution, retention and export share that boundary. See
[current-term commitment](../../REPLICATION_TERM_START.md), including the
legacy behavior retained during a mixed-version upgrade.

### Incremental catch-up (`Sync`)

When a follower falls behind (`f.NextOffset < events[0].Offset`),
`Leader.catchUpFollower` slices `[from, to)` from the leader's WAL into
`batchSize`-sized chunks, and reads each chunk only as far as 8 MiB
(`catchUpBytes`, through `WAL.ReadEventsWithin`); one larger event goes on its
own. A request has to stay under the transport's 64 MiB limit whatever the
events weigh, so a chunk that does not fit goes as several requests, each
continuing from the follower's acknowledged offset, and replays them through
the same format-appropriate append RPC.
A follower with 64 batches outstanding (`maxPendingSendsPerFollower`) is skipped for new
batches instead of queueing without bound; it is caught up from the WAL by
its next send, or by the leader's maintenance loop (every 500 ms) when the
partition is otherwise idle. A follower whose log is empty is caught up from
offset 0 the same way. A follower that has not acknowledged anything yet is
first asked where its log ends, with an append that carries no entries;
without that, an idle partition would neither catch it up nor learn what is on
a quorum after a failover until somebody published.
The leader also serves `ReplicationService.Sync`, a server-streaming RPC that
returns `ReplicationSyncResponse` chunks of decoded events. No node calls it.

### Bulk install (`Snapshot`)

Newly joined replicas or freshly wiped followers are initialized via
`Follower.InstallSnapshot(ctx, leaderAddr, partitionID, startOffset)`
(`internal/replication/follower.go`):

1. Dial the leader over the internal gRPC listener, using mTLS when
   `--replication-tls-enabled` is set (see `dialCredentials`).
2. Call `ReplicationService.Snapshot`. The leader flushes its active
   segment, cuts its log and links the files under
   `<dataDir>/snapshot-serving/` (below), then for each segment and
   sparse-index file, sends a
   `ReplicationSnapshotHeader` (filename, first/last offset, file size,
   per-file IEEE CRC32, `is_index` flag) followed by 1 MB
   `ReplicationSnapshotChunk` data frames.
3. The follower stages files under
   `<dataDir>/snapshot-staging/{segments,index}/`, computing a running
   CRC32 over each file as it lands. If the transfer breaks, the files that
   arrived stay staged: the next attempt lists them with their sizes and
   checksums, and the leader sends only the files that are missing or
   different, answering the others with a header marked `reuse`. Staged files
   the leader no longer has are removed.
4. Each file's size and CRC32 are checked against its header as it
   completes. The trailer carries the source's epoch: a source behind the
   epoch this replica has accepted was superseded as leader, and its snapshot
   is refused without touching the local log.
5. Dead-letter journal pages, including payloads and removal tombstones, are
   applied and synced before the WAL is installed. A failed journal write
   leaves the existing WAL in place. A snapshot with dead-letter history
   requires a receiver that supports these pages.
6. `WAL.InstallCheckpoint` then swaps the generations under a journal
   (`snapshot-install.state`): it writes `prepared`, moves `segments` and
   `index` aside as `*.old`, moves the staged directories into place, loads
   and verifies them against the announced last offset, writes `installed`,
   and removes the old directories. A failure, or a crash before `installed`,
   restores the old log; `RecoverSnapshot` finishes or undoes an interrupted
   install whenever the WAL is opened.
7. The installed epoch is persisted, so the replica refuses appends from an
   older leader after a restart as well.

Lifecycle snapshots use recovery format 1: the WAL cut travels with a bounded,
checksummed recovery file containing the epoch, accepted boundary, consumer
progress and dead-letter state. Payload-bearing pages use the WAL encryption
key when enabled. The receiver validates the complete generation before the
swap, then clears stale completion state and imports and syncs the matching
dead letters and progress before serving. A crash after WAL publication resumes
that import on open. This generation protocol supplements the legacy
dead-letter-page path described above. See
[consistent recovery](../../RETENTION_AND_EVENT_LIFECYCLE.md#consistent-recovery-snapshots-and-backups).

The full install is wrapped in a 10-minute `context`, which also ends when the
partition or the node is stopped, by
`PartitionManager.SyncPartitionFromLeader`
(`internal/partition/leadership.go`), which is itself invoked from
`Manager.JoinCluster` (`internal/cluster/manager.go`) for each
partition the joining node owns and holds nothing of, once it has read the
cluster state (`copiesAtJoin`), by a follower that is far behind
(`catchUpFromSnapshots`), by the router for a partition that moves to this
node and that it lacks (`claimCopy`), and by the handoff target of a
replication-factor-1 partition (`pullForHandoff`). A node that joins with a
log of its own is caught up as a follower: up to v0.14.1 it copied the whole
log at join however little it lacked, or downloaded it and refused to install
it when it had not read the cluster state yet.

`Manager.reconcileLocalLeadership` (`internal/cluster/leadership_reconcile.go`) runs whenever a committed assignment
changes, and every 5s, and idempotently wires up `PromoteToLeader` +
`AddFollower` on every partition committed to this node, which is what
enables streaming `Append` on a healthy cluster.

The leader goes on with the partition while it sends a snapshot. It holds the
partition's replication lock, which publishes take, only while it notes where
each file ends and which epoch, formats and recovery state go with that, and
then hard-links the files under `<dataDir>/snapshot-serving/`
(`storage.CheckpointCut.LinkTo`). Retention may remove a segment meanwhile:
its content stays under the other name until the transfer is over. Appends
only add behind the cut, and each file is read up to it. If the sender itself
has to discard the end of its log, a file is shorter than the cut, the
transfer fails with `Aborted`, and the receiver keeps its log. On a filesystem
without hard links the files are copied there instead. What a crash leaves in
the directory is removed when the partition is opened. Before 1.0 the leader
copied the whole log to the system's temporary directory with the lock held.

## Leadership and fencing

- **One authority.** A node leads a partition only when the Raft-committed
  assignment says so (`internal/cluster/leadership_reconcile.go`). The hash ring decides
  where replicas belong and which node would ideally lead; it never makes a
  node the leader by itself.
- **One leader per epoch.** Every committed change raises the partition's
  epoch. A replica stores `{epoch, leader}` in `epoch.json` and accepts appends
  at that epoch from that leader only.
- **Divergent tails.** Log entries carry the term they were written in. When a
  leader sends an entry the follower already holds, the same offset and term
  is a retry and is skipped; a different term means the follower's entry and
  everything after it were written under another leader, and they are removed
  and replaced. Entries are never removed within a term.
- **Where an append continues from.** A leader sends entries from where it
  believes the follower's log ends, so the comparison above only covers what
  it sends. Every append therefore also names the entry it follows and that
  entry's term. A follower that holds an entry of another term there refuses
  the append and reports that term and where its run of it starts; the leader
  resends from the point where the two logs still agree. An idle leader sends
  the same check with no entries, so an old leader that returns with a tail it
  never replicated is brought in line without waiting for a publish. What a
  follower holds counts as replicated only up to the entry the leader has
  checked.
- **What a refusal says.** A follower that refuses an append reports where
  its log ends, which tells the leader where to resume sending and nothing
  else. It is no evidence of what the follower holds: a follower that has
  gone over to a newer leader reports a log that the newer leader wrote. The
  leader skips sending only what the follower has acknowledged of this
  leader's own log.
- **A replaced leader stops by itself.** Every answer carries the term the
  follower has accepted. A leader that reads a newer term than its own there
  has been replaced, whatever the cluster's records on its node say so far:
  it refuses publishes, counts nothing more as replicated, records the term,
  and stops leading (`PartitionManager.stepDownFor`). After a network failure
  the followers' answers arrive seconds before the cluster's records do.
- **Beyond the end of the leader's log.** Every request also says where the
  leader's log ends (`leader_log_end`). A follower that holds an entry there
  which was written in another term holds a tail the leader never had, and
  removes it. The checks above did not reach such a tail when the leader had
  nothing to send: the follower's log stayed longer than the leader's until
  somebody published, and a handoff of leadership, which waits for the two
  logs to be equal and refuses publishes while it waits, could not finish.
  An entry of the leader's own term at that offset stays: it came with a
  later request, and the one that says the log ends there arrived late.
- **What is committed.** In term-start mode every request also names the offset
  after the last entry that the leader knows is committed (`committed_end`; 0
  when it does not say, as with `--min-insync-replicas=1`: what only the leader
  has acknowledged can be missing from the next one). The follower records the message IDs of the entries
  before it, as far as its own log is known to be the leader's, so that it does
  not have to read them when it is made leader (see [Deduplication](dedup.md)).
  Nothing is delivered or acknowledged on the strength of it. A follower that
  has been sent nothing for two seconds is told on its own what became committed
  since, for instance the whole log after a change of leader, and every 30
  seconds after that, in case it was restarted.
- **Failover.** When the committed leader is dead, the Raft leader asks the
  remaining replicas where their logs end (`ReplicationService.Position`) and
  elects the most complete one. It needs `replicas - minISR + 1` answers to be
  sure every acknowledged write is on a replica that answered; with fewer it
  waits, except when the leader alone acknowledged writes (`minISR` 1). The
  new epoch is above every epoch the replicas report, not just above the
  cluster's own count.
- **An election fences before it asks.** "Dead" is what the Raft leader
  sees. The leader it replaces may be running and reach other replicas, and
  what they confirm for it after they have answered would not be in the log
  of the replica chosen. So the election first commits that the partition
  has no leader, at a new epoch; clients are told to retry, and an election
  stays owed until one is committed, on whichever node decides next. Then
  every replica that is asked records that epoch before it answers
  (`fence_epoch`, `PartitionManager.FenceLocalReplica`). From there on it
  refuses the old leader, so nothing the old leader sends arrives behind its
  answer. A replica that held nothing of the partition is given an empty log
  to hold the epoch with, so that the old leader cannot fill it and count it.
  With `replicas - minISR + 1` replicas fenced, the old leader cannot gather
  `minISR` confirmations any more. The leader is then committed at a higher
  epoch. The old leader learns of it from the first replica that refuses it,
  and stops.
- **Retiring replicas.** A replica that placement drops is put on the
  partition's `Retiring` list instead of being forgotten (`PartitionInfo.Retiring`,
  `internal/cluster/types.go`). Elections ask it and count it, and it may be
  elected; it keeps its copy of the log. A leader replicates only to the
  replicas of the assignment it has taken up: `reconcileLocalLeadership` calls
  `RetainFollowers` to stop sending to the dropped ones before the leader reports
  the new assignment's epoch, so it no longer counts their acknowledgements.
  `releaseRetired` clears the list once the leader has reported that epoch and
  `--min-insync-replicas` - 1 of the remaining replicas hold the log the leader
  held at that point. If the leader and a retiring replica both fail before then,
  the partition waits for one of them rather than elect a replica that may lack
  acknowledged writes. Before v0.10.0 a dropped replica was released at once.
- **First assignment.** A partition's first leader is chosen the same way:
  the Raft leader asks the replicas what they hold. A restored cluster thereby
  continues from its backups, led by the most complete replica at an epoch
  above the ones stored with the data, without needing Raft metadata from the
  cluster that took the backups.
- **Handoff.** When the ring prefers another live replica, the Raft leader
  commits the intent first. The current leader then refuses publishes; once it
  reports that none is in flight and the target's log ends at the same entry,
  the change of leader is committed. Until then nothing changes hands. A
  handoff that takes too long is abandoned and the leader stays.
  A handoff neither starts nor completes until the leader reports that the
  target also holds its consumer progress (`ReplicationPositionResponse.
  progress_followers`, from `Leader.ProgressFollowers`): the full copy since
  it was last connected, and what changed since. A node that has just come
  back therefore leads again only once it knows what was finished while it was
  away. Up to v0.14.1 the handoff waited for the log alone, and such a node
  delivered all of that a second time. A leader of an older build does not
  report it, and hands over as before.
- **Consumer progress.** The leader sends each consumer group's completed work
  to its followers (`ReplicationService.SyncConsumerProgress`) whenever it
  changes and at least every 30 seconds, so a promoted follower does not
  redeliver it. The same message carries the position of the partition's
  change feed, so a promoted follower continues exporting where the old
  leader stopped (see [cdc.md](cdc.md)).
- **Sparse completion pages.** The full copy of the progress goes to a
  follower in pages of at most 4,096 completed offsets, one after another in
  one pass, from the follower's own cursor. A failed page ends the pass and
  the next one continues from it; what was recorded behind the cursor
  meanwhile goes with the delta that follows the copy. A follower takes
  progress only as far as its log reaches: a few completions beyond it are
  kept and go with the next delta, and a follower that left more is sent the
  copy again once its log has grown. Up to v0.14.1 a page went with each
  half-second maintenance pass, and a copy of many pages was judged against
  the follower's log as it had been when the copy began: under load it always
  counted as cut short and was begun again, so a partition with many
  completions above its floors (events scheduled hours ahead hold a floor
  for those hours) kept its followers a copy's length behind.
- **Deltas.** After the full copy a follower is sent what changed since the
  version it holds, at most about 65,536 completions at a time; a follower
  further behind gets them over several passes. The full copy is sent again
  only when the leader's journal of recent completions no longer reaches
  back to the follower's version, when its connection was made again, and
  every 30 minutes.
- **Dead-letter disposition.** Durable journal pages carry failed payloads
  and removal tombstones. A follower syncs them before acknowledging, and
  the leader withholds completion transfer until that copy is durable.
  Retention also waits for every assigned follower to acknowledge the
  journal. See [rolling upgrade behavior](../../HARDENING_V0.7.0.md#completion-and-dead-letter-replication).
- **Progress stops at the end of the log.** Completion is recorded by
  offset, so it is worth as much as the entry at that offset. A replica keeps
  none at or beyond the end of its own log: a follower takes its leader's
  progress only that far, and is sent it again once it has caught up; what
  was recorded for entries that a follower removes goes with them
  (`Partition.CutLog`); and whatever is left beyond the end of the log is
  removed when a partition starts and when a replica is made leader. Without
  this the events that later took those offsets counted as finished and were
  never delivered.
- **Only committed entries are delivered.** `Partition.DeliverableThrough`
  bounds delivery by `Leader.ReplicatedThrough`. On a term-start partition,
  a new leader first establishes a durable current-term record on the required
  replicas; counting old-term copies is insufficient. Once proven, a prefix
  remains committed even if a follower disconnects. A new epoch needs a fresh
  proof, including on idle partitions. Non-leaders deliver nothing. Legacy
  partitions retain replica-count accounting until capability agreement;
  their old-term limitation is not fixed by merely upgrading one node.

## Log start

The leader of a partition removes finished segments from the start of its log
(see [storage.md](storage.md)). Every append, and an append without entries
when a partition is idle, names the offset the leader's log starts at
(`log_start_offset`), and a follower follows it
(`Partition.FollowLogStart`):

- It removes the segments of its own log that lie wholly below that offset, once
  it has the message IDs of their entries on disk ([dedup.md](dedup.md)), which
  takes a few seconds. Its segments need not end where the leader's do, so its log
  may start a little earlier than the leader's.
- If its log **ends** before that offset, it empties its log and restarts it
  there. The entries in between cannot be sent any more, and nobody needs
  them: they were finished before the leader removed them. This is how a
  replica with an empty disk joins a partition that has already removed
  entries, and how one that was away for long comes back, without a snapshot.
  It asks the other replicas for the message IDs of those entries.
  It must durably receive the leader's dead-letter journal before skipping
  that prefix; an older follower that cannot acknowledge it is refused.
- The same if it cannot be told whether what it holds below that offset is the
  leader's. The leader no longer knows in which term the entry before its first
  one was written, and a former leader can hold appends there that nobody
  accepted (`dropUnknownPrefix`). What this leader has shown to be equal, or is
  known to be committed, is kept until its IDs are recorded. With
  `--min-insync-replicas 1` only the former counts: a leader commits what only it
  has, and the next one can use the offset for another event. A replica then asks
  for the IDs of all removed entries that this leader has not shown to be equal.
- Either way the entries below that offset count as complete for every
  consumer group on that replica, so that it does not look for them if it
  leads next.

With opt-in relocation, a retained successor can represent a logical event
whose original offset lies below the new start. Raising a completion floor
for the removed prefix must not complete that successor's newer physical
offset. Accepted cancellations and superseded copies are terminal; the
replacement must reach the committed boundary before its predecessor can go.

A follower never removes anything by its own decision: its copy of the
consumer progress trails the leader's. A new leader removes nothing until it
has heard from enough followers to know what a quorum holds.

For ordinary completed events, the leader need not wait for a follower that
is behind or down before removing entries. That follower restarts its log at
the leader's start when it returns, so the completed range may temporarily
exist on fewer replicas than the replication factor. Dead-letter journal
replication adds a separate retention gate: every assigned follower must
have acknowledged that journal before pruning can proceed.

## Publishes that fail after the append

A publish appends to the leader's log before replication, a requested fsync,
and scheduling. If one of those fails the log cannot take the events back, so
the partition holds them (`internal/partition/unaccepted.go`): they are not
scheduled, and their message IDs are recorded as *appended at offset N*, not
as accepted. They are accepted, and scheduled, when the log is known to be
replicated that far:

- by a retry of the publish, which is finished rather than appended again. In
  term-start mode the retry can concern an entry an earlier term wrote, and
  copies of that entry alone do not commit it, so `Leader.Replicate` replicates
  through the current term's start record instead (`termStartAfter` in
  `leader.go`; followers hold a prefix of the log), and the retry
  is acknowledged only once that is committed (v0.10.0);
- by the next publish that reaches the required replicas, since a follower
  holds a prefix of the log;
- by the leader's maintenance loop once catch-up has taken them to a quorum.

After a restart or a promotion the events not yet due are scheduled, and the
events already due stay in the log for their subscriptions to read. The dedup
store is re-seeded from the log tail with *appended* records, so a retry
is answered from the log. If the log no longer holds the event, because a newer
leader replaced this node's unreplicated tail, the record is dropped and the
retry is published as new.

## Production Decisions

- **Wire format**: gRPC over `InternalGRPCServer` (default `:7947`), a
  separate listener from the public client API on `:9000`. Public clients
  cannot reach replication traffic, and replication traffic does not
  contend for public-API rate limits or interceptors.
- **Integrity**:
  - Every `ReplicationAppendRequest` carries a per-batch IEEE CRC32
    (`computeBatchChecksum`), which the follower handler verifies before it
    applies the batch.
  - Every `ReplicationSnapshotHeader` carries a per-file IEEE CRC32 and
    size; the follower checks each file against its header and aborts the
    install on a mismatch.
  - Each WAL record (v2) carries its own CRC32 plus a payload checksum
    and Raft term, so per-record integrity is preserved on disk after
    install.
- **Term fencing**: `ReplicationServiceHandler.Append` rejects
  `req.Term < p.Epoch`, rejects a second leader at the current term, and on a
  newer term persists it (stepping down first if this node was leading)
  before applying the sender's entries. See
  [Leadership and fencing](#leadership-and-fencing).
- **Quorum durability**: `Leader.Replicate` returns success only after
  `min-insync-replicas` replicas **including the leader** have appended
  (`--min-insync-replicas`, default `1`). With RF=3 / minISR=2 the leader
  + at least one follower must ack before the client write is
  acknowledged. If the cluster degrades below minISR, writes fail closed
  rather than silently succeeding on a leader-only ack. The count comes from
  what followers have acknowledged and, in term-start mode, the current-term
  commitment proof (`Leader.QuorumOffset`), not from the
  `InSync` flag; `InSync` feeds only reports (`GetInSyncReplicas`, the
  leader's stats). The leader counts as one of those replicas only as far as
  its own log is durable, since it sends an entry to its followers before its
  own sync of it has finished. A follower of a partition whose log is empty on both sides
  counts as in sync, since it holds all of the leader's log
  (`bothEmpty` in `Leader.appendToFollower`). In the `batch` and
  `every_event` fsync modes a follower syncs an append before it
  acknowledges it, so a quorum-acknowledged write is on that many disks. In
  `periodic` mode it acknowledges first and syncs on a timer, and a
  simultaneous leader and follower crash inside one flush interval can lose
  acknowledged writes; production mode refuses `periodic`.
- **Snapshot trigger**: bulk install is invoked by
  `PartitionManager.SyncPartitionFromLeader` on node join, router-driven
  partition moves, handoffs, and automatic lag-driven catch-up. Since v0.14.0,
  `--snapshot-catchup-threshold` (default `10000`, `0` disables) switches a
  follower from incremental catch-up to `InstallSnapshot` when it lacks at
  least that many entries and at least half of the leader's retained log
  (`ReplicationServiceHandler.Append` and the 30s fallback loop
  `Manager.catchUpFromSnapshots` in `internal/cluster/snapshot_catchup.go`,
  rate-limited to one copy per partition per 5 minutes and counted by
  `cronos_replication_snapshot_catchups_total{outcome}`).
- **Journaled swap on install**: the WAL is closed before the
  `segments.old`/`index.old` renames, staged dirs are renamed into place, and
  the old pair is kept until the new log has been loaded and verified. Every
  crash point recovers to one complete generation, never a mix
  (`internal/storage/checkpoint_test.go`).
- **mTLS**: `--replication-tls-enabled` plus
  `--replication-tls-{ca,cert,key}-file` (all three are required, and the
  same certificates secure the membership and Raft ports; see
  [cluster.md](cluster.md)) enable cluster-only mTLS via
  `replication.BuildClientTLSConfig` / `BuildServerTLSConfig`. Server
  uses `tls.RequireAndVerifyClientCert`; both sides pin against
  `--replication-tls-ca-file`. Clients use `BuildClientTLS`, and the server
  configuration does the same: the certificate, its key and the CA are read
  again when their files change, so they are replaced without a restart. In
  dev mode the follower falls back to insecure credentials
  (`Follower.dialCredentials`, `internal/replication/follower.go`).
- **Cross-region path is separate**: `CrossRegionReplicator`
  (`internal/replication/region.go`) batches outgoing events per region
  (100 events / 100 ms), pushes them via `CrossRegionService.ReplicateEvents`,
  and never participates in the intra-cluster quorum. Loss of a remote
  region does not stall local writes.
- **Conflict resolution**: cross-region uses last-write-wins; intra-cluster
  uses Raft-style term fencing (the leader with the higher epoch wins).
- **Durable capability agreement:** `internal/cluster/capabilities.go` commits
  format requirements only once every assigned replica, handoff target and
  Raft voter is alive and capable. Requirements constrain subsequent placement,
  elections, handoffs and voter admission. Lifecycle v1 additionally requires
  majority acknowledgements and excludes CDC and experimental features.
  Downgrading to a build that ignores committed requirements is unsupported.

## Trigger Policy

| Path | Trigger | Code |
|------|---------|------|
| Bulk snapshot install (`InstallSnapshot`) | New node joins and owns partitions it does not yet have data for (wipe/bootstrap), router moves a partition, or RF=1 handoff | `Manager.JoinCluster` / router rebalance / handoff → `PartitionManager.SyncPartitionFromLeader` |
| Automatic lag-driven snapshot install | Follower append handler or 30s fallback check sees lag >= `--snapshot-catchup-threshold` (default `10000`) and >= half of the leader's retained log (cooldown 5m per partition) | `ReplicationServiceHandler.Append`, `Manager.requestSnapshot`, `Manager.catchUpFromSnapshots` (`internal/cluster/snapshot_catchup.go`) |
| Incremental catch-up (`Sync` / `Append` loop) | A **connected** follower reports `NextOffset < nextBatchStart` below the snapshot threshold, or is found behind while idle by the maintenance loop | `Leader.catchUpFollower`, `Leader.catchUpIdleFollowers` |

## Debug Pointers

- Quorum / append errors: [internal/api/replication_server.go](../../../internal/api/replication_server.go) (`ReplicationServiceHandler.Append`)
- Follower lag and ISR state: [internal/replication/leader.go](../../../internal/replication/leader.go) (`FollowerInfo`) and [internal/replication/leader_quorum.go](../../../internal/replication/leader_quorum.go) (`GetInSyncReplicas`, `GetHighWatermark`)
- Bulk install failure (CRC mismatch, atomic-swap error): [internal/replication/follower.go](../../../internal/replication/follower.go) (`InstallSnapshot`)
- mTLS handshake failure: [internal/replication/mtls.go](../../../internal/replication/mtls.go) (`BuildClientTLS` / `BuildServerTLSConfig`)
- New-node join flow: [internal/cluster/manager.go](../../../internal/cluster/manager.go) (`JoinCluster`)
- Cross-region queue / flush lag: [internal/replication/region.go](../../../internal/replication/region.go) (`flushLoop`)

## Diagrams

### Cross-region replication

```mermaid
flowchart TB
    subgraph RegionA
      ALeader[Leader partition]
      AFollower1[Follower 1]
      AFollower2[Follower 2]
      AHook["Change feed: accepted events, leader only"]
    end
    subgraph RegionB
      BInternal["Internal gRPC :7947<br/>CrossRegionService"]
      BApply["Local WAL apply<br/>AppendBatch on receiving partition"]
      BNote["Cross-region-applied events are NOT re-fanned-out<br/>to intra-region followers on this path"]
    end

    ALeader --> AHook
    AHook -->|"ReplicateAsync if source_region empty"| BInternal
    BInternal -->|"tag source_region meta, dedup + LWW on created_ts"| BApply
    BApply -.-> BNote
    ALeader -->|"ReplicationService Append"| AFollower1
    ALeader -->|"ReplicationService Append"| AFollower2

    Fetch["FetchEvents pull catch-up RPC also served on :7947 (experimental only)"]
    BInternal -.-> Fetch

    EchoGuard["Echo guard: skip re-export when source_region meta set"]
    AHook -.-> EchoGuard
```

### Related diagrams

- [Cluster rebalance](cluster.md#cluster-rebalance)
