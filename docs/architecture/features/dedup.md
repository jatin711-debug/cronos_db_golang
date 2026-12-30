# Deduplication Architecture

## Purpose

Deduplication prevents duplicate message processing while keeping publish latency low.

## Key Files

- [internal/dedup/store.go](../../../internal/dedup/store.go)
- [internal/dedup/key.go](../../../internal/dedup/key.go) — `Key`: what is recorded for a message ID on a topic.
- [internal/dedup/bloom_store.go](../../../internal/dedup/bloom_store.go)
- [internal/dedup/pebble_store.go](../../../internal/dedup/pebble_store.go)
- [internal/dedup/rust_bloom_unix.go](../../../internal/dedup/rust_bloom_unix.go) — Unix CGO bindings for the Rust bloom filter.
- [internal/dedup/rust_bloom_windows_cgo.go](../../../internal/dedup/rust_bloom_windows_cgo.go) / [internal/dedup/rust_bloom_nocgo.go](../../../internal/dedup/rust_bloom_nocgo.go) — Windows CGO and non-CGO bindings (the older `rust_bloom_windows.go` was split into these two files when the Windows build added a non-CGO fallback path).
- [internal/dedup/rust/src/lib.rs](../../../internal/dedup/rust/src/lib.rs) — Rust crate: lock-free `AtomicU64` arrays, XxHash64, Rayon parallel batch.

## Main Flow

1. Handler checks message identifier through dedup manager.
2. Fast probabilistic path handles common-case duplicate checks.
3. Persistent fallback confirms and stores dedup state with TTL behavior.
4. Result controls whether publish continues or exits as duplicate.

## Production Decisions

- A message ID is unique within its topic. The store records `dedup.Key(topic,
  message ID)`, so the same ID on two topics names two events. IDs were
  recorded per partition alone before 1.0; with the default partition key (the
  message ID) the same ID on two topics met in one partition, and a principal
  allowed to publish to one topic could block, or detect, IDs used on another.
  Records written before 1.0 are not carried over.
- Two-tier design balances speed and correctness (bloom fast-path, Pebble source of truth).
- The filter's bits are never cleared as IDs expire. Hourly maintenance
  rebuilds it from Pebble once its false-positive rate over checks of absent
  IDs exceeds 5%. Until the rebuild has read Pebble, every check goes to
  Pebble, and a claim made meanwhile adds its ID to the filter itself; claims
  pause only while the filter is emptied and a snapshot is taken. The same
  rebuild fills the filter at partition start. Before 1.0
  maintenance emptied the filter and left it empty, so a retry of an accepted
  ID was taken for new, and its rate was taken over "maybe" answers alone,
  which ordinary traffic puts near 100%. A filter that stays full after a
  rebuild needs a larger `--bloom-capacity`.
- The Rust bloom filter is used only in cgo builds. Any build without cgo, on any system, uses the pure-Go bloom filter (`rust_bloom_nocgo.go` returns nil and callers fall back to `GoBloomFilter`); the release binaries are built this way. The Docker image is built with cgo and ships `libcronos_dedup.so`, so it uses the Rust filter.
- Publish path **claims** IDs before WAL append and **`RollbackBatch`** on definite pre-append failure so retries are not spurious duplicates. A check that itself fails, for one ID or partway through a batch, leaves no claim behind.
- **Followers record IDs behind the log.** A leader must know the message IDs
  in its log before it takes a publish. Until v1.0.0-rc.2 a node read them from
  the log when it was made leader, from where it had last started or led:
  seconds for each million events, without a publish taken meanwhile. A
  follower now records the IDs of committed entries every two seconds
  (`followDedup` in [dedup_progress.go](../../../internal/partition/dedup_progress.go)),
  so a promotion reads the entries of the last moments only. Requests name the
  end of what is committed (`committed_end`, see
  [Replication](replication.md)); with a leader that does not send it, without
  term-start records, or with `--min-insync-replicas=1`, where no entry is
  certain to stay, the promotion reads the log as before. Every replica's dedup
  store therefore holds the partition's IDs on disk.
- **IDs read from the log are settled later.** What a promotion or a start reads
  may belong to a publish that was never accepted, so it is recorded as
  *appended*, and a retry finishes that publish by its entry in the log. When the
  entries may be delivered, or the leader says that they are committed, their IDs
  become *accepted* (`settleAppended`). Up to v1.0.0-rc.2 they stayed as they
  were, and once retention had removed the event, a retry was taken for a new
  publish although its ID had not expired.
- **A leader knows how far the IDs are recorded** without reading its log.
  Publishes record their IDs before they end, in any order. The leader takes
  note of the last committed entry and starts a new *phase*; once every publish
  that began in the phase before has ended, all IDs up to that entry are recorded
  (`recordedWhileLeading`). A standalone partition does the same. The point is
  made durable once a minute and when the partition closes, after the log, so a
  node that is restarted reads the last minute of its log at most, not
  everything since it was started the last time. If the store refuses an ID, the
  point stays where it is until the log has been read again.
- **A handoff waits for the IDs.** A replica that has just been filled, or was
  upgraded, may have millions to record. The cluster hands it a partition once it
  lacks 50,000 at most (`message_ids_next` in the position a replica reports), and
  the present leader goes on taking publishes meanwhile. If the replica gets no
  further for a minute, because its leader does not say what is committed, it is
  handed the partition anyway. With `--min-insync-replicas=1` a follower records
  only IDs of events that the leader has removed, and a handoff does not wait for
  the rest.
- **An ID outlives its event.** An event often leaves the log within minutes, and
  its ID is refused for `--dedup-ttl`. So retention removes an entry only when its
  ID is on disk as *accepted* (`Partition.idsDurable`), and a follower keeps what
  its leader has removed until it has recorded the IDs
  (`Partition.FollowLogStart`, `dropReleased`).
- **A replica that never had the events asks for their IDs**
  ([missing_ids.go](../../../internal/partition/missing_ids.go)). One that is new,
  lost its disk or was down for long gets a log that begins after them. It notes
  the range of offsets in `recovery.json` and asks the other replicas, the leader
  first, for the unexpired IDs of that range (`ReplicationService.MessageIDs`).
  A replica that lacks some itself says so, and then the next one is asked. Where
  placement has moved a partition to other nodes, the former replicas are asked
  too, and are kept until the new ones have the IDs (`Manager.releaseRetired`). A
  planned handoff waits until the target has asked every node it can reach
  (`message_ids_missing`). A replica that is elected earlier goes on asking as
  leader, and until it has the IDs it can accept such an event again.
  `cronos_dedup_missing_offsets` is above 0 meanwhile, also while no replica that
  runs has them all and another is down. On a full disk retention
  does not wait for the IDs, which cannot be written then: it is what makes room,
  and after a crash the node asks the others for them. Up to v1.0.0-rc.2 replicas
  never asked, and a cluster whose nodes had been replaced one after the other
  accepted every such event again.
- **Only a leader keeps the filter in memory.** The store of a follower *rests*
  (`Manager.Rest`): it has no filter, and its few checks go to Pebble. It wakes
  when the node is made leader. The partition takes publishes at once and
  checks IDs in Pebble until the filter has been filled.
- **Crash recovery:** on partition start, `recoverDedupFromWAL` re-seeds claims from the WAL tail, because the dedup Pebble store writes with `DisableWAL` + `NoSync` and can lose recent claims in a crash. Recovery walks the retained log in bounded byte pages from a validated `(offset, term, message ID)` checkpoint, skipping events older than the dedup TTL. The checkpoint is saved only after pending IDs and Pebble tables are flushed. Without a valid checkpoint, which includes one whose event retention has removed, every retained entry is examined; a recovery error blocks startup or promotion.
- TTL pruning bounds store growth (default 7 days).
- Deduplication concerns publish retries, not end-to-end processing exactly
  once. Internal term-start records never claim their empty message IDs.
  Lifecycle successors preserve their logical identity independently of the
  dedup TTL; cancellation/reschedule request history is reconstructed from the
  retained WAL by the lifecycle index, not expired with a publish claim.

## Debug Pointers

- Duplicate false positives or misses: [internal/dedup/bloom_store.go](../../../internal/dedup/bloom_store.go)
- Persistence and TTL behavior: [internal/dedup/pebble_store.go](../../../internal/dedup/pebble_store.go)
- Recovery: [internal/partition/replay.go](../../../internal/partition/replay.go) (`recoverDedupFromWAL`)

## Diagrams

### Dedup decision flow

```mermaid
flowchart TB
    Start[Incoming message_id] --> FastCheck[Bloom check]
    FastCheck --> MaybeDup{Possible duplicate?}
    MaybeDup -- no --> StoreFast[Store and continue]
    MaybeDup -- yes --> PersistentCheck[Persistent store lookup]
    PersistentCheck --> Exists{Exists in store?}
    Exists -- yes --> Reject[Reject as duplicate]
    Exists -- no --> StoreConfirmed[Store and continue]
    StoreFast --> Accept[Publish continues]
    StoreConfirmed --> Accept
```

### Related diagrams

- [Publish flow](api.md#publish-flow)
