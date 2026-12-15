# CronosDB v0.15.0

This release delivers full Draft-07 / Draft 2020-12 JSON Schema enforcement,
follower dead-letter queue (DLQ) compaction propagation, long-run resident
memory (RSS) and off-heap memory hardening, storage/replication durability and
fencing fixes, soak RSS/pprof observability, and clean structural splits of
the largest server files (`internal/partition/manager.go`,
`internal/api/handlers.go`, and `internal/storage/segment.go`).
It is not 1.0: the release gates of the
[1.0 readiness review](RELEASE_READINESS_1.0.0_2026-10-28.md) are still open
(a passing 24-hour soak, a soak on separate hosts, power-loss testing on real
disks, recovery and upgrade drills at production size).

## Who should upgrade

Every deployment (single-node and clustered). All nodes benefit from the
off-heap RSS fixes (shared Pebble table cache, eliminating forced 200ms L0
flushes on consumer offset stores, bounded dedup pruning, deterministic Rust
bloom filter freeing, historical WAL segment deactivation on reopen, and
follower `GOMEMLIMIT` pacing), WAL/snapshot durability and fencing fixes,
follower DLQ compaction, and full JSON Schema enforcement.

The supported upgrade from v0.14.3 is unchanged: stop every node, replace the
binary or image, and start them again; data directories are kept. Nothing is
converted at startup. Rolling upgrade and rollback with v0.14.3 remain
compatible; see [Compatibility](#compatibility) below.

## What behaves differently

- **JSON Schema validation enforces full Draft-07 / Draft 2020-12 core
  keywords** (`type` unions, `const`, `enum`, string `minLength`/`maxLength`/
  `pattern`, numeric `minimum`/`maximum`/`exclusiveMinimum`/`exclusiveMaximum`/
  `multipleOf`, object `required`/`properties`/`patternProperties`/
  `additionalProperties`/`minProperties`/`maxProperties`/`propertyNames`/
  `dependentRequired`/`dependentSchemas`/`dependencies`, array `items`/
  `prefixItems`/`additionalItems`/`minItems`/`maxItems`/`uniqueItems`/
  `contains`/`minContains`/`maxContains`, combinators `allOf`/`anyOf`/`oneOf`/
  `not`/`if`/`then`/`else`, boolean subschemas, local `$ref` JSON Pointers,
  and strict payload decoding). Topics with previously registered JSON schemas
  whose rules were only partially checked before v0.15.0 will now reject
  non-conforming payloads at publish time; external `$ref` URLs are rejected
  at schema registration time.
- **Followers compact their dead-letter journals** when instructed by the
  leader via the new optional `compact_dead_letters` field on
  `ReplicationProgressRequest`, keeping follower DLQ disk usage bounded
  alongside the leader.
- **Leadership transfers preserve dropped former leaders/replicas on
  `Retiring`** when `MinInSyncReplicas > 1`, and Raft Step-1 vacant election
  assignments (`LeaderID == ""`) immediately demote local leaders.
- **Snapshot installation refuses to overwrite an active leader or rewind a
  follower at the same epoch** (`LastOffset` regression), and reopening a
  replicated partition reconciles a stale `epoch.json` upward from its WAL's
  last entry term.

## Changes

- **Long-run RSS & off-heap memory hardening.**
  - Replaced `batch.Commit(pebble.NoSync)` + forced `db.Flush()` every 200ms
    in `internal/consumer/offset_store.go` with `batch.Commit(pebble.Sync)`,
    preserving 200ms WAL fsync durability while eliminating tens of thousands
    of forced L0 SSTable flushes and C-arena rotations per hour; cleared
    evicted `commitQueue` entries.
  - Added a process-wide shared `*pebble.TableCache` (`DefaultTableCacheSize =
    512`, `256` under 1 GiB) in `internal/pebblemem` wired in `cmd/api/main.go`
    so partitions share one table cache instead of allocating independent
    1,000-file caches per Pebble store.
  - Aligned `dedup.PebbleStore` `MemTableStopWritesThreshold` (`10` → `4`),
    rewrote `PruneExpired()` to delete expired keys in bounded 4,096-key
    batches with short-lived iterators, and added deterministic `Close()` to
    `BloomFilter` / `GoBloomFilter` / `lazyBloom` / `RustBloomFilter` so Rust
    C-heap allocations are freed on partition close instead of waiting on GC
    finalizers.
  - Deactivated historical WAL segments immediately on reopen (`loadSegments`)
    so reopened or snapshot-installed plaintext logs drop RW `MAP_SHARED`
    mappings and `recordBuf`, and restored sparse-index pacing in
    `OpenSegment`.
  - Zeroed pooled `DeliveryMessage` structs before returning them to
    `sync.Pool`, cleaned up `Dispatcher.groupCursor` entries when a consumer
    group's last subscriber leaves, bounded `FollowerInfo.progressCarry` to
    `maxRoundCarry` (4,096) with full-copy fallback on overflow, replaced
    unbounded flush goroutines in `CrossRegionReplicator.ReplicateAsync` with
    a buffered-1 flush signal, and added `PaceRuntime()` on the compaction
    tick so quiet followers re-pace `GOMEMLIMIT`.

- **Soak RSS observability and follower DLQ compaction.**
  - Exposed process RSS breakdown metrics (Go heap, Pebble cache/table cache,
    mmap, cgo/other) and automated pprof heap/goroutine/allocs capture during
    soak runs.
  - Propagated leader DLQ compaction to followers via optional
    `ReplicationProgressRequest.compact_dead_letters` (field 7) and
    `Partition.CompactFollowerDLQ`, gated on version match and running outside
    `ReplicateMu`.

- **Storage, replication, and cluster durability/fencing fixes.**
  - Added buffered-write visibility (`WriteOut()` before reads when buffered)
    so encrypted and non-mmap periodic-fsync segments serve newly appended
    events immediately to `ReadEvent`, `ReadEvents`, `ReadEventsByTime`, and
    retention scans; fixed `FlushBuffer` lock ordering so an in-flight `Sync`
    never blocks readers on `Segment.mu`; made segment `lastOffset`, `firstTS`,
    `lastTS`, and `isActive` lock-free atomics.
  - Synced `segments` directories on every new segment creation and synced
    `segments` and `index` subdirs before marking `InstallCheckpoint`
    installed; sought `segmentFile` and reset `bufio.Writer` after truncation
    to avoid zero-filled holes on encrypted truncate+reappend; added record
    bounds checks in `parseEventRecordWithoutLength` and `readEventFile`;
    guarded `TruncateAfterOffset` mmap sync with `flushMu`; failed closed via
    `WAL.fail(err)` on fatal reset/truncate/rollback/reload errors and
    resynchronized `appendSeq` in `ReloadSegments()`.
  - Stamped DLQ snapshot chunks with `cutEpoch` captured under `ReplicateMu`,
    pinned stores with `HoldStores()`/`ReleaseStores()` ahead of `ReplicateMu`
    across replication handlers and snapshot installs, deferred
    `ReleasePartition` emptiness checks until after `stopPartition`, prevented
    empty probes from clobbering `HighWatermark` to `-1`, and demoted cleanly
    on `ensureTermStart` failure.
  - Preserved dropped former leaders/replicas on `Retiring` when
    `advanceTransfers` completes with `MinInSyncReplicas > 1`, and demoted
    local leaders immediately on Step-1 vacant Raft assignments.

- **Full JSON Schema validation (`internal/schema`).**
  - Replaced partial field-type checking with a pre-compiled Draft-07 / Draft
    2020-12 core validator (`internal/schema/json_schema.go`) and updated
    schema compatibility checks for union `type` arrays and boolean
    subschemas.

- **Maintainability & documentation.**
  - Split `internal/partition/manager.go`, `internal/api/handlers.go`, and
    `internal/storage/segment.go` into cohesive single-responsibility files
    with zero behavior change, and updated `ARCHITECTURE.md` and
    `docs/architecture/*` to match the current runtime.

## Compatibility

- **On disk:** WAL, consumer progress, dedup, DLQ (version-2 snapshot header
  introduced in v0.14.3), and cluster metadata formats are unchanged.
- **Wire:** Adds optional `bool compact_dead_letters = 7` on
  `ReplicationProgressRequest`. Older v0.14.3 followers ignore the unknown
  field and continue receiving progress and dead letters normally; older
  v0.14.3 leaders simply leave it false.
- **Schemas:** Stricter JSON Schema enforcement applies to topics that have
  registered JSON schemas using Draft-07 / Draft 2020-12 keywords that were
  previously ignored.
- **Flags:** none removed or renamed.

## Verification

- **PR #63 CI (`production-checks`, run 49653648348):** all 6 jobs passed —
  `go` (Rust `cargo test --locked`, `go test -race` with `CGO_ENABLED=1`,
  pure-Go `CGO_ENABLED=0`, 5-platform release cross-builds), `fault-campaign`,
  `dashboard-and-chart`, `go-security` (`govulncheck` + `cargo audit`),
  `production-chart-startup` (Trivy image scan, `TestNetworkPartitions`,
  memory-limited restart, Kubernetes kind smoke test), and `GitGuardian`.
- **Nightly CI (`nightly.yml`, run 49641719701 on `3c85794`, `baseline=v0.14.3`):**
  all 5 active jobs passed — `upgrade` (rolling upgrade + rollback against
  `v0.14.3` exercising `compact_dead_letters`), `power-loss` (LazyFS in
  `every_event` and `batch` modes), `remote-soak`, `processes`, and
  `containers`.
- **Local cross-platform runs on the final commit set:** Windows `amd64`
  (`go1.26.12`, `CGO_ENABLED=0`) vet, builds, and all 10 modified package
  suites passed; Linux WSL (`go1.26.12`) `cargo test --locked`, full
  `CGO_ENABLED=1 go test -race -count=1 ./internal/... ./pkg/... ./cmd/...`
  (zero failures, zero data races), and `CGO_ENABLED=0` builds and tests
  passed.

## Known limits

Unchanged from v0.14.3, and this release makes no new capacity claim. The 1.0
readiness gates (a passing 24-hour soak, a 24–72 hour soak on separate hosts,
power-loss testing on real disks, and production-sized recovery and upgrade
drills) remain open.
