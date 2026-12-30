# CronosDB Developer Architecture Guide

> Comprehensive codebase walkthrough for developers and code readers.

This document explains the production architecture as implemented in code, not only at a conceptual level. Use it as a map to navigate subsystems, understand reliability decisions, and trace end-to-end flows.

The v0.8.0 [lifecycle contract](RETENTION_AND_EVENT_LIFECYCLE.md) and
[current-term commitment protocol](REPLICATION_TERM_START.md) define the
one-way format activation, mutation and recovery rules. The
[release requirements](PRODUCTION_RELEASE.md) separate implemented behavior
from unvalidated operating conditions. This guide describes the code as of
v0.11.0; the release notes for [v0.9.0](RELEASE_V0.9.0.md),
[v0.10.0](RELEASE_V0.10.0.md) and [v0.11.0](RELEASE_V0.11.0.md) list the
behavior changes since v0.8.0.

Related docs:

- Feature-split architecture index: [docs/architecture/README.md](architecture/README.md)
- Inline-rendered diagrams: see the [Diagram Index](architecture/README.md#diagram-index)

## Table of Contents

- [1. Why This Guide Exists](#1-why-this-guide-exists)
- [2. How To Read This Codebase](#2-how-to-read-this-codebase)
- [3. System Overview](#3-system-overview)
- [4. Startup Composition and Lifecycle](#4-startup-composition-and-lifecycle)
- [5. End-to-End Runtime Flows](#5-end-to-end-runtime-flows)
- [6. Feature Deep Dive by Module](#6-feature-deep-dive-by-module)
- [7. Reliability and Production Decisions](#7-reliability-and-production-decisions)
- [8. Debugging and Navigation Playbook](#8-debugging-and-navigation-playbook)
- [9. Extension Points for Future Development](#9-extension-points-for-future-development)
- [10. Suggested Reading Order](#10-suggested-reading-order)

## 1. Why This Guide Exists

CronosDB is a distributed, timestamp-triggered event platform with many cooperating modules. The architecture is intentionally layered but operationally dense. This guide helps you:

- Understand how requests move through data and control planes.
- Find the right file quickly for a feature or bug.
- Understand reliability tradeoffs behind current implementation choices.
- Onboard engineers without relying on tribal knowledge.

## 2. How To Read This Codebase

### 2.1 Repository Shape

- `cmd/api/main.go`: composition root and runtime lifecycle owner.
- `internal/*`: production implementation by subsystem.
- `pkg/*`: reusable SDK and shared types/utilities.
- `proto/events.proto`: contract source for all gRPC services.

### 2.2 Mental Model

Think in three planes:

- Data plane: publish, schedule, dispatch, ack, replay.
- Control plane: cluster membership, routing, leader metadata.
- Reliability plane: dedup, auth, audit, retention, metrics, tracing, SLO.

## 3. System Overview

The canonical system-overview diagram lives in
[docs/architecture/README.md](architecture/README.md#system-overview) (rendered inline on
GitHub). In brief:

- **Clients** (Producer/Consumer SDKs, ops CLI + dashboard) hit the **process edge**:
  public gRPC `:9000`, HTTP `:8080` (health/metrics/UI), internal gRPC `:7947`.
- The **data plane** (handlers → partition manager → per-partition WAL, scheduler,
  worker, dispatcher, consumer groups, DLQ, dedup) serves event traffic.
- The **control plane** (cluster manager, hash-ring router, gossip membership, Raft
  metadata, leader-follower replication, and experimental cross-region replication)
  manages placement and consistency.
- **Guardrails** (JWT+RBAC, audit, schema registry, tenant accounting, SLO/metrics/tracing,
  retention/backup) and **production security** (public TLS, optional HTTP TLS,
  encryption at rest v2, replication mTLS, `--dev` bypass) wrap both planes.
- **Experimental features** — transactions (2PC), online partition splitting and
  cross-region replication — run only with `--dev --experimental-features`;
  production validation refuses the flag.

## 4. Startup Composition and Lifecycle

### 4.1 Composition Root

The runtime is composed in `cmd/api/main.go` in this order:

1. Load config (includes production validation unless `--dev`), determine the memory limit (`--memory-limit`, else the cgroup limit, else machine memory), start the optional `--pprof-addr` listener, and install the hot-reload listener.
2. Initialize guardrails (`audit`, `schema`, `tenant` (loads `--tenant-limits-file` when given; that requires authentication), `cdc`, `slo`, `tracing`).
3. Initialize partition manager with shared Pebble cache (its backpressure manager refuses publishes above `--max-memory-percent`), and give it the change feed for CDC and, when `CRONOS_REGIONS` is set with `--experimental-features`, cross-region replication before any partition exists.
4. Start operational loops (`disk_pressure`, `backup_scheduler`, retention enforcer).
5. If cluster mode: start cluster manager (`raft` + membership + router), join seeds.
6. Create initial partitions (standalone: all; cluster: partition 0 then lazy-create). Each partition created, now or later, starts its change feed.
7. Build **public** gRPC (`:9000`): Event, ConsumerGroup, Partition, Admin; the Transaction handler (`tx.NewHandler(pm)`) only with `--experimental-features`.
8. Build **internal** gRPC (`:7947`): Replication, Raft (cluster mode); CrossRegion only with `--experimental-features` (replication mTLS in production).
9. Start HTTP (`:8080`): health, metrics, embedded dashboard `/ui/`, `/api/admin/*`; over TLS with `--http-tls-enabled`.
10. Start serve monitors, the autoscaler (always started; it only logs CPU, memory, disk and lag threshold warnings), and the stats loop.
11. On signal, or when a partition's log fails after a failed disk write (`storage.LogFailed()`; the node then exits with status 1 so that it restarts and recovers from disk): hand the partitions this node leads to other nodes (`Manager.StepDown`, cluster mode), end the open streams and gracefully stop public/internal gRPC and HTTP, stop retention and backups, stop partitions, stop the cluster manager, then a final WAL flush.

### 4.2 Startup and Shutdown Sequence

This is the canonical startup/shutdown diagram:

```mermaid
sequenceDiagram
    participant Main as cmd/api/main.go
    participant Config as internal/config
    participant Guard as audit schema tenant cdc slo tracing
    participant PM as internal/partition
    participant Cluster as internal/cluster
    participant Pub as Public gRPC :9000
    participant Int as Internal gRPC :7947
    participant HTTP as HTTP :8080
    participant BG as Background loops

    Main->>Config: LoadConfig + ValidateConfig
    Main->>Main: --dev relaxes production security gates
    Main->>Main: Memory limit, optional pprof listener, SIGHUP reload
    Main->>Guard: Init audit, schema, tenant, CDC sinks, tracing, SLO
    Main->>PM: NewPartitionManagerWithCache(shared Pebble cache)
    Main->>PM: SetChangeFeed (CDC sinks + experimental cross-region, echo guard)
    Main->>BG: Disk monitor, backup scheduler, retention ticker
    alt cluster enabled
        Main->>Cluster: NewManager + SetPartitionAccessor
        Main->>Cluster: Start Raft then membership/router
        Main->>Cluster: JoinCluster seeds when provided
    end
    Main->>PM: Create/start partitions<br/>(standalone: all, cluster: partition 0 then lazy)
    Main->>Pub: NewGRPCServer + interceptors
    opt --experimental-features
        Main->>Pub: SetTransactionHandler (PM-injected 2PC)
    end
    Main->>Int: NewInternalGRPCServer
    Main->>Int: Register Replication, Raft (cluster)
    opt --experimental-features
        Main->>Int: Register CrossRegion
    end
    Main->>Pub: RegisterServices: Event, ConsumerGroup, Partition, Admin (+ Transaction if set)
    Main->>HTTP: Health + metrics + WebHandler /ui + /api/admin (TLS if --http-tls-enabled)
    Main->>Pub: Start + ServeError monitor
    Main->>Int: Start + ServeError monitor
    Main->>HTTP: ListenAndServe with timeouts
    Main->>BG: Autoscaler (logs only) + stats loop
    Note over Main,BG: SIGINT / SIGTERM, or a failed partition log
    Main->>Cluster: StepDown up to 12s: Raft leadership, then the partitions
    Main->>Pub: End open streams, GracefulStopWithTimeout 10s then Stop
    Main->>Int: GracefulStopWithTimeout then Stop
    Main->>HTTP: Shutdown
    Main->>BG: Stop retention enforcer and backup scheduler
    Main->>PM: Close (stop all partitions)
    Main->>Cluster: Stop when enabled
    Main->>PM: Final WAL flush across partitions
    Note over Main,Cluster: 60s overall shutdown budget
```

## 5. End-to-End Runtime Flows

### 5.1 Publish to Delivery Flow

```mermaid
sequenceDiagram
    participant Producer
    participant API as EventService.Publish
    participant PM as PartitionManager
    participant Dedup
    participant WAL
    participant Scheduler
    participant Worker
    participant Dispatcher
    participant Consumer
    participant Group as ConsumerGroup

    Producer->>API: Publish(event)
    API->>PM: Resolve partition for topic or key
    API->>Dedup: Claim message_id (unique per topic) and reconcile an appended retry
    alt duplicate
      Dedup-->>API: duplicate=true
      API-->>Producer: duplicate error
    else new event
      Dedup-->>API: duplicate=false
      API->>WAL: Append event and assign offset
      Note over API,WAL: Release claims only on definite pre-append failure
      API->>PM: Replicate to minISR with current-term proof gating commitment
      API->>Scheduler: Schedule by schedule_ts
      API-->>Producer: success with offset and term
    end

    Scheduler->>Worker: ready notification
    Worker->>Dispatcher: dispatch batch
    Dispatcher->>Consumer: delivery stream message
    Consumer->>API: Ack stream (delivery_id, success)
    API->>Group: CommitDeliveries (acks read ahead, one durable write per partition per batch)
    Group-->>API: completions recorded
```

### 5.2 Delivery Reliability State Machine

```mermaid
stateDiagram-v2
  direction LR

  [*] --> Pending
  Pending --> Delivered: stream send ok
  Delivered --> Acked: ack success
  Acked --> [*]

  Pending --> RetryQueued: send failed
  Delivered --> RetryQueued: nack or ack timeout
  RetryQueued --> Pending: retry_at reached
  RetryQueued --> DLQ: max retries exceeded
  DLQ --> [*]

  RetryQueued --> OpenCircuit: failure threshold reached
  OpenCircuit --> HalfOpen: open duration elapsed
  HalfOpen --> Pending: probe delivery succeeds
  HalfOpen --> OpenCircuit: probe fails
```

## 6. Feature Deep Dive by Module

This section is organized by feature area and tells you where to read first, what the control flow is, and which reliability decisions matter.

### 6.1 API Layer (gRPC, handlers, middleware)

- Purpose: external and internal RPC surface.
- Key files:
  - `internal/api/grpc_server.go` (public listener on `:9000`)
  - `internal/api/internal_grpc_server.go` (internal cluster listener on `:7947`; registers `ReplicationServiceServer`, `RaftServiceServer` in cluster mode, and `CrossRegionServiceServer` only with `--experimental-features`)
  - `internal/api/handlers.go`
  - `internal/api/consumer_handler.go`
  - `internal/api/partition_handler.go`
  - `internal/api/replication_server.go`
  - `internal/api/raft_server.go` (Raft join/leave/status, node removal)
  - `internal/api/crossregion_server.go` (experimental)
  - `internal/tx/transaction_handler.go` (registered on the public listener via `RegisterTransactionServiceServer` only with `--experimental-features`)
  - `internal/api/tls.go` (public gRPC and HTTP TLS configuration; certificates re-read when their files change)
  - `internal/api/admin_handler.go` (operator-facing `AdminService`)
  - `internal/api/web_handler.go` (HTTP JSON proxy for `AdminService` + embedded dashboard SPA)
  - `internal/api/health.go`
- Main flow:
  - Requests enter interceptor chain (tracing, SLO, version, auth, topic limit, audit, metrics, IP limit).
  - Handlers enforce request validation, routing, dedup, and downstream invocation.
  - Partition admin methods provide WAL/scheduler status, compaction, retention, and split (split refused unless `--experimental-features`).
- Reliability decisions:
  - Explicit gRPC message size limits and keepalive policy.
  - `Start()` returns listen errors; asynchronous serve errors are surfaced via `ServeError()`.
  - `GracefulStopWithTimeout(ctx)` ends the open streams with `Unavailable` (`DrainStreamInterceptor`), drains in-flight RPCs and falls back to forced `Stop` if the context expires.
  - Health/metrics server startup errors are propagated so the node fails fast on bind or serving failures.
  - Unavailable vs failed precondition semantics for cluster ownership and follower-read gating.
  - Acks on a stream are read ahead and recorded in batches (up to 256), one durable write per partition (`processAcks`).
  - `--exactly-once-commits` is refused in production; the Ack path does not read it.
  - With `--http-tls-enabled` the HTTP port serves TLS with the `--tls-cert-file` certificate; `--pprof-addr` is a separate listener, loopback-only in production.

### 6.2 Configuration and Runtime Reload

- Purpose: unify defaults, flags, env overrides, and runtime reload.
- Key files:
  - `internal/config/defaults.go`
  - `internal/config/config.go`
  - `internal/config/reload.go`
  - `charts/cronos-db/values.yaml`
  - `charts/cronos-db/values-production.yaml`
- Main flow:
  - Config is loaded once at startup from flags and environment variables. Every flag reads `CRONOS_<FLAG>` (upper-cased, `-` replaced by `_`; aliases `CRONOS_DEDUP_TTL_HOURS`, `CRONOS_MIN_IN_SYNC_REPLICAS`); an explicit flag wins.
  - SIGHUP re-reads selected environment values into the shared config; most running components keep their startup values. Restart to apply changes consistently; see [reload limits](CONFIGURATION.md#apply-changes-and-sighup-limits).
  - New flags include retention controls (`--retention-max-age-hours`, `--retention-max-size-gb`), per-subject publish-rate limits (`--tenant-limits-file`, read at startup only) and the full security surface (TLS, auth, replication mTLS, encryption at rest).
- Reliability decisions:
  - Default WAL fsync mode is `batch`.
  - `--dev` disables production security requirements; production mode requires TLS, auth with a policy file, encryption at rest, replication mTLS, `--replication-factor>=3`, `--min-insync-replicas>=2`, fsync mode `batch` or `every_event`, and cluster mode (`--cluster`, a standalone node is refused) with `--cluster-seeds`, and refuses `--experimental-features`, `--exactly-once-commits` and a non-loopback `--pprof-addr`.
  - Environment variables: every flag has one (see above). Others read by the binary: SIGHUP-reloadable `CRONOS_*` tunables (`internal/config/reload.go`), CDC sinks (`CRONOS_CDC_*`), and `CRONOS_REGIONS` (experimental cross-region; refused without `--experimental-features`).
  - Helm chart defaults to `config.dev=true`; `values-production.yaml` disables dev mode and requires TLS, auth, encryption, and replication-mTLS secrets.
  - Conservative defaults for durability and cluster behavior.
  - Feature flags for controlled rollout (`follower-reads`, tracing, TLS, auth); `--experimental-features` (requires `--dev`) gates transactions, online splitting and cross-region replication.

### 6.3 Partition Runtime and Lifecycle

- Purpose: aggregate per-partition components and lifecycle operations.
- Key files:
  - `internal/partition/manager.go` (plus `manager_create.go`, `manager_routing.go`, `manager_runtime.go`)
  - `internal/partition/retention.go` (`PruneWAL`, `FollowLogStart`)
  - `internal/partition/split.go` (experimental)
  - `internal/partition/disk_pressure.go`
  - `internal/partition/backpressure.go` (admission control and the memory guard)
  - `internal/partition/lifecycle.go`, `replicated_lifecycle.go`, `term_start.go`
  - `internal/partition/recovery_snapshot.go`, `internal/recoverystate/file.go`
- Main flow:
  - Partition creation wires WAL, scheduler, dedup, consumer group, dispatcher, worker.
  - A partition that starts, or is made leader, takes publishes first and then loads its timers in the background (`loadTimers`), only for events whose time has not come. Events already due stay in the log; each subscription reads what its group has not finished at its consumers' pace (`redriveRetained`), so a restart does not load the backlog into memory.
  - Lookup can be lazy in cluster mode via hash-derived partition IDs.
  - Manager also handles leader promotion/demotion and follower registration.
- Reliability decisions:
  - Epoch fencing to reduce split-brain risk.
  - Admission control across ready queue, timing wheel depth, and in-flight deliveries.
  - Memory guard: publishes are refused while the process holds `--max-memory-percent` (default 80) of its memory limit.
  - Disk-pressure callback triggers emergency compaction.
  - A partition's stores stay open while a backup copies them: releasing or stopping the partition waits for a running backup, and a backup that begins afterwards leaves it out (`storesMu` in `manager.go`).
  - Lifecycle mode reconstructs a payload-free index before serving. Mutations
    and delivery share a gate: staged successors suppress predecessors but do
    not release retention, and only accepted replacements can be delivered.
  - Lifecycle snapshots and backups carry the WAL cut's epoch, accepted boundary,
    group progress and dead letters; interrupted state import resumes before
    serving. Suffix replacement clears stale completions before offset reuse.

### 6.4 Storage (WAL, segments, index, backup, crypto)

- Purpose: durable ordered log with seekability and maintenance loops.
- Key files:
  - `internal/storage/wal.go` (plus `wal_write.go`, `wal_read.go`, `wal_maintenance.go`)
  - `internal/storage/segment.go`
  - `internal/storage/index.go`
  - `internal/storage/check.go` (`CheckLog`, behind `cronos-admin check-log`)
  - `internal/storage/checkpoint.go` (checkpoint cuts, snapshot install and `RecoverSnapshot`)
  - `internal/storage/backup_scheduler.go`
  - `internal/storage/backup.go`
  - `internal/storage/crypto.go`
  - `pkg/utils/atomicfile.go`
- Main flow:
  - Append assigns offsets and writes WAL v2 records to the active segment; each record carries an 8-byte Raft term and a 4-byte payload checksum, and the sparse index is updated. The index is written in whole entries and cut back to its last valid entry when opened; it only says where to start reading.
  - Compaction runs through `Partition.PruneWAL`. Active events must be due,
    accepted, completed and exported; accepted terminal controls and superseded
    copies have no consumer obligation. Lifecycle partitions prune a prefix even
    when standalone. Optional `--wal-relocation-bytes` moves never-due work within
    a byte budget, waiting for acceptance before pruning an original copy.
  - In a cluster only the partition's leader prunes, and only from the start of the log; followers drop what lies below the leader's log start (`FollowLogStart`), and a replica whose log ends before it restarts its log there.
  - Backup scheduler checkpoints every partition at wall-clock multiples of `--backup-interval` and keeps backups for `--backup-retention`. `cronos-admin restore` copies a backup into an empty data directory, checking every file against the manifest and refusing a backup that holds version-1 segments; `cronos-admin check-log` reports (and with `--repair` cuts) a damaged segment. A backup also carries the partition's change-feed position, so a restored partition resumes its export there.
- Reliability decisions:
  - WAL v2 records include a Raft term and a payload checksum. Segment headers are
    format version 2 (`SegmentHeaderVersion`): a successor's header records its
    closed predecessor's first offset, last offset and byte end, and startup and
    `cronos-admin check-log` refuse a log that does not match
    ([closed segment boundaries](STORAGE_SEGMENT_BOUNDARIES.md)). Version-1 logs
    and backups are rejected, not migrated (v0.9.0 started from new data
    directories; v0.10.0 and v0.11.0 keep the format); that is distinct from the capability-gated v0.8.0 upgrade of an
    existing v0.7.0 WAL. See the release upgrade notes.
  - An encrypted record that was cut off by a crash is removed like a torn
    plaintext record; a wrong key or a complete record that does not decrypt
    still stops the log.
  - CRC32 validation for integrity checks.
  - Default fsync mode is `batch`; `every_event` and `periodic` remain available for stricter or looser durability.
  - Critical metadata (transaction logs, encryption key files, backup manifests/checkpoints) is persisted via `utils.AtomicWriteFile` (temp file + fsync + rename + parent-dir fsync).
  - Optional encryption at rest with key-file managed segment cipher.

### 6.5 Scheduler (timing wheel + cold store)

- Purpose: time-accurate delivery scheduling at scale.
- Key files:
  - `internal/scheduler/timing_wheel.go`
  - `internal/scheduler/scheduler.go`
  - `internal/scheduler/cold_store.go`
- Main flow:
  - Near-future events stay in hot timing wheel.
  - Far-future events move to cold store and are hydrated as due time approaches.
  - Ready events are pushed to worker for dispatch.
  - On every ticker fire the worker advances the wheel to the tick the clock shows, never past it (`Scheduler.advanceWheel`, at most 1,000 ticks per fire), so a pause of the worker does not delay later events.
- Reliability decisions:
  - O(1) wheel operations for predictable behavior under load.
  - Adaptive hydrator intervals to balance IO and readiness.
  - Recovery path from WAL/checkpoints.

### 6.6 Deduplication (Rust bloom + Pebble fallback)

- Purpose: message idempotency and duplicate suppression.
- Key files:
  - `internal/dedup/store.go`
  - `internal/dedup/key.go` (per-topic keys), `internal/dedup/outcome.go` (claimed, appended, accepted)
  - `internal/dedup/bloom_store.go`
  - `internal/dedup/pebble_store.go`
  - `internal/dedup/rust_bloom_unix.go`
  - `internal/dedup/rust_bloom_windows_cgo.go` / `internal/dedup/rust_bloom_nocgo.go`
- Main flow:
  - Fast probabilistic check first, persistent confirmation fallback when needed.
  - Store update keeps recent message IDs with TTL behavior. The key is the topic plus the message ID (`dedup.Key`), so an ID is unique per topic.
  - The bloom filter is rebuilt from the Pebble store at startup and by the hourly prune loop when it is really too full (`PruneExpired` calls `BloomPebbleStore.refreshBloom`); checks go to the store while it is being rebuilt.
- Reliability decisions:
  - Two-tier design balances speed and correctness.
  - Persistent fallback prevents false-positive-only behavior from dropping valid messages.

### 6.7 Delivery (dispatcher, worker, retry, circuit breaker, DLQ)

- Purpose: robust subscriber delivery with backpressure and failure handling.
- Key files:
  - `internal/delivery/dispatcher.go` (plus `subscriptions.go`, `dispatch.go`, `tracking.go`, `ack.go`, `retry.go`)
  - `internal/delivery/worker.go`
  - `internal/delivery/retry_queue.go`
  - `internal/delivery/circuit_breaker.go`
  - `internal/delivery/dlq.go`
  - `internal/delivery/dlq_segment.go`
  - `internal/delivery/dlq_operator.go`, `internal/delivery/redeliver.go`
- Main flow:
  - Worker drains ready events and submits to dispatcher.
  - Dispatcher tracks credits, in-flight deliveries, and timeout/retry progression.
  - Failed deliveries escalate to retry queue and eventually DLQ.
- Reliability decisions:
  - Circuit breaker isolates bad subscribers.
  - Non-blocking retry heap avoids hot-loop blocking.
  - DLQ segments keep failed deliveries until an operator retries or deletes them.

### 6.8 Consumer Groups and Offset Store

- Purpose: group membership and durable commit position tracking.
- Key files:
  - `internal/consumer/group.go`
  - `internal/consumer/completion.go` (completion floor and per-event completions)
  - `internal/consumer/completion_set.go` (completions above the floor as bitmap blocks)
  - `internal/consumer/pass.go` (raising the floor over entries a group does not take)
  - `internal/consumer/offset_store.go`
- Main flow:
  - Subscribe/ack APIs feed into group manager. Group names and subscription IDs are at most 255 bytes, and a partition holds at most `--max-consumer-groups` groups (default 10000).
  - Offsets, group metadata/assignments and per-event completions are persisted in the PebbleDB `OffsetStore`.
  - Completions above a group's floor are a bit per offset, in blocks of 4,096 offsets. Each block is one Pebble record, held in memory as well, so completion checks never read the store. An ack rewrites the block it falls in, bits below the floor are cleared as it rises, and an empty block is removed: a group whose floor keeps up with its acks stores no blocks. Block keys sit under the group's completion prefix (`done:<len>:<group>:<partition>:`), ending in the block's last offset and `b`. An earlier release run on the store after a rollback ignores the blocks, so it delivers their events again, and its own range deletions on a log cut or a floor raise remove any block they touch. Records of up to v0.13.1, one per completed event, are converted to blocks when the store is opened. `DeleteGroup` removes a group's floor and completions, so a group re-created under the same name starts afresh.
  - A group's completion floor moves over completed offsets as acknowledgements arrive. Entries the group does not take (other topics in the partition, and the log's own records such as a term start) are passed by the redelivery sweep (`passOtherEntries` in `internal/api/handlers.go`, `GroupManager.PassOtherEntries`): reading from the floor anyway, it raises the floor over every offset that holds such an entry or one of the group's completed events, up to what may be delivered. A per-partition count of log cuts (`LogCuts`) makes a raise based on a read from before a cut fail. Up to v0.12.2 the floor stayed at the first such entry until retention removed it, and every completion above was kept as a record of its own.
- Reliability decisions:
  - Delivery ID parsing routes ack to correct partition path.
  - `OffsetStore.CommitOffsetExactlyOnce` (commit IDs) exists but is not called by the Ack path; `--exactly-once-commits` is refused in production.
  - The leader sends progress on changed maintenance ticks and at least every
    30 s. Completions not yet transferred can be redelivered after failover.
    Lifecycle snapshots import progress with a consistent WAL generation;
    legacy RF=1 handoff does not provide that atomic state transfer.

### 6.9 Cluster Control Plane (membership, router, raft)

- Purpose: ownership, routing, and metadata consensus for distributed mode.
- Key files:
  - `internal/cluster/manager.go`
  - `internal/cluster/leadership.go` (plus `leadership_election.go`, `leadership_reconcile.go`, `leadership_placement.go`) — `reconcileLocalLeadership`, fenced elections (`electNewLeader`, `fencedPositions`), staged handoff (`handoffMayStart`, `advanceTransfers`), `syncClusterState`
  - `internal/cluster/election.go` — `ChooseFailoverLeader`, fallback used only without a replica-position source
  - `internal/cluster/autoscaler.go` — logs CPU, memory, disk and lag threshold warnings; changes nothing
  - `internal/cluster/router.go`
  - `internal/cluster/membership.go` (plus `membership_gossip.go`, `membership_heartbeat.go`, `membership_seed.go`)
  - `internal/cluster/transport.go` — mutual TLS for the membership and Raft ports
  - `internal/cluster/memberlist_adapter.go` — not connected: the server refuses `--use-memberlist`
  - `internal/cluster/raft.go`
  - `internal/cluster/voters.go` — keeps the Raft voters in step with the members
  - `internal/cluster/hashring.go`
- Main flow:
  - Membership events update the ring, which proposes replicas and a preferred leader per partition.
  - The metadata log is snapshotted every 128 entries (checked every 60 s) and when a node stops, keeping 1024 entries after a snapshot. A node that starts restores its snapshot and acts on the committed assignments only once its copy is current (`RaftNode.MetadataCurrent`): as a follower, once it has heard from the leader and applied everything committed, with the commit index settled for a second; as the leader, after a barrier at the start of each term. Until then it takes up and gives up nothing, `LeadershipReady` is false, and as the Raft leader it decides nothing. A snapshot restored on a running node reports the assignments and node removals it carries, as applying their entries would have. Up to v0.12.2 the threshold was Raft's default of 8,192 entries, which a cluster rarely reaches: every start replayed the whole log, which only grew, and the node acted on each assignment it went through on the way.
  - The Raft-committed assignment is the only source of leadership: each node leads what is committed to it, follows what it is a replica of, and releases the rest (`reconcileLocalLeadership`). A partition with no committed assignment has no leader.
  - The Raft leader commits ring placement (`syncClusterState`). A move of a live leader is a staged handoff: the intent is committed, the leader refuses publishes, and leadership changes once the target's log ends at the same entry; a handoff that takes too long is abandoned.
  - A dead leader is replaced by a fenced election: the Raft leader first commits that the partition has no leader at a new epoch, asks the replicas where their logs end (`ReplicationService.Position` with `fence_epoch`; each replica refuses older leaders before it answers), and commits the most complete one at a higher epoch. It needs `replicas - minISR + 1` answers (`cleanElectionQuorum`), and, when minISR is above 1, waits rather than elect with fewer.
  - A committed leader can be older than its node's log: a node that lost its disk and was started again under its name before the others saw it go is still named leader of what it led. Before taking a leadership up, a node asks the other replicas where their logs end and does not lead while one holds more (`mayTakeUp`), unless the election that chose it shows the extra entries were never acknowledged: a fenced election that heard from enough replicas records where the chosen node's log ended and the fence epoch (`PartitionInfo.Elected`), and entries beyond that log of a term before the fence were on too few replicas to have been acknowledged. That is the old leader cut off from the Raft leader but not from the elected node; without the record the partition had no leader until the link came back. A node that has never held the partition also waits until another replica has answered. The Raft leader holds the same fenced election for a partition whose leader is alive, does not lead it, and holds less of the log than another replica (`replaceLeadersThatDoNotLead`). Before v0.12.1 such a node led with its empty log, and its followers removed their logs to match it.
  - A replica that placement drops is not removed at once: it goes on the partition's *retiring* list (`PartitionInfo.Retiring`, `retiringAfter`), and elections ask it and count it (`electionMembers`). The leader stops replicating to it before it takes up the new assignment (`reconcileLocalLeadership`), and `releaseRetired` clears the list once enough remaining replicas hold the leader's log. Until then, if the leader and a retiring replica both fail, the partition waits rather than elect a replica that may lack acknowledged writes.
  - Each node logs under-replication for the partitions it leads (`updateReplicaOffsets`, `noteInSync`); the admin topology reads in-sync replicas from each partition's leader (`ReplicationService.LeaderReport`).
  - `cronos-admin cluster remove-node <node-id>` removes a node that is lost for good from Raft and from every node's member list; a running node is refused.
- Reliability decisions:
  - Configured virtual nodes reduce leadership skew.
  - Join/rebalance includes state transfer hooks to avoid empty ownership.
  - Raft persistence via Bolt-backed log store.
  - Durable format requirements activate term-start commitment only after all
    assigned replicas, handoff targets and voters are capable. Lifecycle
    operations are separately opt-in and require majority acknowledgements.
    Requirements constrain future elections, placement and replacement voters;
    incompatible downgrade is unsupported.
  - Membership and Raft ports use the replication mTLS certificates; certificates, keys and CAs are re-read when their files change (`internal/tlsfiles`).

### 6.10 Cluster Rebalance Flow

```mermaid
flowchart LR
    NodeJoin[Node joins or leaves]
    Membership[Membership service emits event]
    Router[Router updates hash ring placement]
    RaftSync["Raft leader commits placement<br/>leader moves by staged handoff"]
    Promote["Each node acts on the committed assignment<br/>reconcileLocalLeadership"]
    Follower[Leader adds followers; followers catch up]
    Sync["Joining node: bulk snapshot install<br/>SyncPartitionFromLeader"]
    Healthy[Cluster converged]

    NodeJoin --> Membership --> Router --> RaftSync --> Promote --> Follower --> Healthy
    NodeJoin -.-> Sync -.-> Follower
```

### 6.11 Replication (intra-cluster and cross-region)

- Purpose: keep intra-cluster followers in sync for durability, and push
  events to remote regions for geo-resilience.
- Key files:
  - `internal/replication/leader.go` (plus `leader_replicate.go`, `leader_quorum.go`, `leader_maintenance.go`) — `Leader.Replicate`, `Leader.catchUpFollower`, `FollowerInfo` and ISR/quorum accounting.
  - `internal/replication/follower.go` — `Follower.InstallSnapshot`, `Follower.dialCredentials`.
  - `internal/replication/mtls.go` — `MTLSConfig`, `BuildClientTLS` (re-reads certificate, key and CA when their files change), `BuildClientTLSConfig`, `BuildServerTLSConfig`.
  - `internal/replication/region.go` — `CrossRegionReplicator`, per-region batched async push (experimental).
  - `internal/api/replication_server.go` — `ReplicationServiceHandler.Append`, `.Sync`, `.Snapshot`, `.Position`, `.LeaderReport`, `.SyncConsumerProgress`, `.MessageIDs`.
  - `internal/api/internal_grpc_server.go` — `InternalGRPCServer` on the dedicated internal listener (default `:7947`).
  - `internal/api/crossregion_server.go` — `CrossRegionServiceServer`.
  - `internal/partition/manager.go` (plus `manager_create.go`, `manager_routing.go`, `manager_runtime.go`) — `PartitionManager.SyncPartitionFromLeader` (trigger for bulk install).
  - `internal/cluster/manager.go` — `Manager.JoinCluster` (calls `SyncPartitionFromLeader` on join; the cluster router also calls it during partition moves).
- Main flow:
  - **Happy path** — `Leader.Replicate(events)` fans a contiguous batch out to
    connected followers. Legacy partitions use `Append`; term-start partitions
    use `AppendTermStart`, naming the formats, with no plain-append fallback.
    Requests carry offset/term matching and a batch CRC32.
  - **Quorum** — `Leader.Replicate` returns success to the client only after `min-insync-replicas` replicas **including the leader** have appended via `WAL.AppendReplicatedBatch`. In `every_event` and `batch` fsync modes a follower syncs the batch before it acknowledges (`batch` through group commit); only `periodic` acknowledges before the data is on disk, and production mode refuses `periodic`. The leader sends a publish to its followers while its own sync of it runs, and counts itself among the replicas only as far as its log is durable (`WAL.DurableThrough`).
  - **Incremental catch-up** — when a follower reports `NextOffset < events[0].Offset`, `Leader.catchUpFollower` slices `[from, to)` from the leader's WAL into `batchSize`-sized chunks and replays them through `Append`. The leader also serves the server-streaming `ReplicationService.Sync` RPC, which no node calls.
  - **Bulk install** — `Follower.InstallSnapshot(ctx, leaderAddr, partitionID, 0)` dials the leader over the internal listener and calls `ReplicationService.Snapshot`. The leader flushes its active segment and streams each segment + sparse-index file with a `ReplicationSnapshotHeader` (per-file IEEE CRC32, first/last offset, file size, `is_index`) followed by 1 MB data chunks and a final trailer carrying `{success, last_offset, epoch}`. The follower stages files under `<dataDir>/snapshot-staging/{segments,index}/` and checks every file's size and CRC32 against its header as it completes. An interrupted transfer resumes: staged files are reported to the leader, which answers unchanged ones with a `reuse` header. A trailer epoch below the epoch this replica has accepted is refused. `WAL.InstallCheckpoint` then swaps the logs under a journal (`snapshot-install.state`): old `segments`/`index` moved to `*.old`, staged dirs moved in, the new log loaded and verified, then `*.old` removed; a crash before completion restores the old log.
  - **Trigger** — bulk install is invoked by `PartitionManager.SyncPartitionFromLeader` under a 10-minute context, called from `Manager.JoinCluster` when a node joins, for each of its `router.GetLocalPartitions()` that it holds nothing of and once it has read the cluster state (`copiesAtJoin`; a node that holds a log is caught up as a follower instead), from the router for a partition that moves to the node and that it lacks (`claimCopy`), and by the target of an unreplicated leadership handoff (`pullForHandoff`). After formation, `Manager.reconcileLocalLeadership` runs every 5s (and when a leadership change kicks it) and idempotently wires up `PromoteToLeader` + `AddFollower` on every locally-led partition, which is what enables streaming `Append` on a healthy cluster.
  - **Cross-region (experimental)** — `CrossRegionReplicator` queues per region, batches (100 events / 100 ms), and pushes via `CrossRegionService.ReplicateEvents`. Best-effort, no ISR semantics. Runs only with `--dev --experimental-features`.
- Reliability decisions:
  - **Channel isolation** — replication traffic runs over `InternalGRPCServer` (default `:7947`), a separate listener from the public API on `:9000`. Public clients cannot reach replication.
  - **Per-batch CRC32** on `ReplicationAppendRequest` — computed by the leader and verified by the follower handler before anything is applied, along with each event's payload checksum and contiguous offsets.
  - **Per-file CRC32 and size** on `ReplicationSnapshotHeader`; the follower verifies every file and aborts on a mismatch, leaving the local log untouched.
  - **Term fencing** in `ReplicationServiceHandler.Append`: rejects `req.Term < p.Epoch`, rejects a second leader at the current term, and on a newer term persists it to `epoch.json` (stepping down first if this node was leading) before applying the sender's entries. Elections use fence epochs (`fence_epoch` on `Position`), so a replaced leader cannot gather confirmations once the replicas have answered.
  - **Gap rejection** — the handler rejects a batch whose `ExpectedNextOffset` does not match its first event and a batch that starts beyond the local log end ("log gap: catch-up required"); `WAL.AppendReplicatedBatch` also rejects non-contiguous offsets. Both drive leader-side catch-up.
  - **Quorum durability** — `min-insync-replicas` enforced before client ack. With RF=3 / minISR=2 the leader + at least one follower must ack; cluster degradation below minISR fails closed rather than silently succeeding on leader-only.
  - **Commitment** — replica counting alone cannot commit earlier-term entries.
    A term-start leader appends/fsyncs a current-term record and gets it onto the
    required replicas, including on idle partitions. Readers, held writes,
    pruning and export share this boundary. A retried publish of an entry
    below the marker is replicated through the marker (`Leader.termStartAfter`
    inside `Leader.Replicate`), so it is acknowledged only once committed.
    Mixed clusters retain legacy accounting until capability agreement.
  - **Lifecycle recovery** — snapshots transfer a validated recovery file bound
    to the WAL generation. Import clears old completions, makes dead letters
    durable, and syncs matching progress before serving; a crash after the WAL
    swap resumes that import on open.
  - **Journaled swap** during snapshot install — WAL closed before rename; every crash point recovers to one complete generation (`RecoverSnapshot` on WAL open).
  - **mTLS between nodes** — `--replication-tls-enabled` plus `--replication-tls-{ca,cert,key}-file`, all three required. The same certificates secure the membership and Raft ports (`internal/cluster/transport.go`). Server enforces `tls.RequireAndVerifyClientCert`; both sides pin against the cluster CA. Certificates, keys and CAs are re-read when their files change, so they are replaced without a restart. `Follower.dialCredentials` falls back to insecure credentials when the flag is off (intentional for `--dev`, refused by `config.ValidateConfig` in production).
  - **Cross-region** (experimental) is intentionally separate from intra-cluster — no ISR, last-write-wins conflict handling, fire-and-forget.
  - **Lag-driven snapshots** — the follower's append handler checks each append against the leader's log start and end it carries, and turns the append away while it copies the log (`Manager.requestSnapshot`); `SyncPartitionFromLeader` holds the partition's replication lock from before it asks for the snapshot until it is installed, so replay cannot race the copy and the installed log ends no earlier than the one it replaces. As a fallback, when it starts (once its metadata is current) and every 30 s, each node also checks the partitions it follows (`Manager.catchUpFromSnapshots`, `internal/cluster/snapshot_catchup.go`). When the follower lacks at least `--snapshot-catchup-threshold` entries (default `10000`) and at least half of the leader's log, it copies the leader's log with `SyncPartitionFromLeader` instead of replaying it: a snapshot sends the whole log, so it then sends at most twice what replay would. The leader's log start comes from the `log_start` field of the position RPC (0, which never triggers, from nodes up to v0.13.1). One copy per partition at a time, and none within 5 minutes of the last; `cronos_replication_snapshot_catchups_total{outcome}` counts them. Up to v0.13.1 the threshold was read by nothing.

### 6.12 Cross-Region Topology

Experimental: only with `--dev --experimental-features` and `CRONOS_REGIONS`.

```mermaid
flowchart TB
    subgraph RegionA
      ALeader[Leader Partition]
      AFollower1[Follower 1]
      AFollower2[Follower 2]
    end
    subgraph RegionB
      BIngress[CrossRegionService]
      BLeader[Leader Partition]
      BFollower[Follower]
    end

    ALeader -->|Change feed batch| BIngress
    BIngress -->|PublishBatch| BLeader
    BLeader -->|Replication Append| BFollower
    ALeader -->|Replication Append| AFollower1
    ALeader -->|Replication Append| AFollower2
```

### 6.13 Replay Engine

- Purpose: stream historical events by time or offset.
- Key files:
  - `internal/replay/engine.go`
  - `internal/api/handlers.go` (Replay handler)
- Main flow:
  - Replay query maps to partition WAL scans.
  - Results stream in chunks to avoid memory spikes.
- Reliability decisions:
  - Context cancellation safe exits.
  - Optional follower-read support via config gate.
  - Public replay omits term-start records and emits only active lifecycle
    copies with internal metadata removed, bounded by the committed prefix.
    It is not a physical replica inventory.

### 6.14 Transactions (2PC coordinator)

- Purpose: multi-step prepare/commit orchestration with crash recovery. **Experimental**: `TransactionService` is registered only with `--dev --experimental-features`.
- Key files:
  - `internal/tx/coordinator.go`
  - `internal/tx/transaction_handler.go`
- Main flow:
  - `tx.NewHandler(pm)` injects PartitionManager so participants write durable markers.
  - `PrepareTransaction` executes prepare-only path.
  - Commit path proceeds from prepared state with idempotent behavior.
- Reliability decisions:
  - Durable coordinator log (`tx_log.json`) for recovery replay.
  - Explicit state transitions reduce phase conflation bugs.

### 6.15 Transaction State Model

```mermaid
stateDiagram-v2
    [*] --> Pending: BeginTransaction
    Pending --> Prepared: PrepareTransaction - all participants vote yes
    Pending --> Aborted: AbortTransaction or recovery timeout
    Pending --> Committing: CommitTransaction auto-prepares
    Prepared --> Committing: CommitTransaction
    Prepared --> Aborted: AbortTransaction
    Committing --> Committed: all commit callbacks succeed
    Committing --> Committing: callback failure; recovery retries
    Committed --> [*]
    Aborted --> [*]
```

### 6.16 Schema Registry and Compatibility

- Purpose: prevent unsafe payload evolution on topic contracts with cluster-wide consistency.
- Key files:
  - `internal/schema/registry.go`, `replicated.go`, `ops.go`
  - `internal/schema/compatibility.go`
  - `internal/schema/avro.go`
  - `internal/schema/protobuf.go`
  - `internal/schema/json_schema.go`, `legacy_json_schema.go`
  - `internal/cluster/schemas.go` (Raft FSM schema commands, snapshots, `schema-registry/1` capability gate)
  - `internal/api/cluster_schemas.go`, `raft_server.go` (leader proposal, follower forwarding via `RaftService.ProposeSchema`, local-file import)
- Main flow:
  - Register schema version or update compatibility mode per topic via HTTP admin API (`POST /api/admin/schemas`, `PUT /api/admin/schema/compatibility`) or `cronos-admin schema register`.
  - In cluster mode, followers forward changes to the Raft leader over internal mTLS gRPC; the leader validates compatibility against the current FSM state, commits via optimistic concurrency control (`BaseVersion`/`BaseHash`/`BaseCompatibility`), and every node applies and mirrors to `<data-dir>/schemas` + `compatibility-modes`.
  - Publish path enforces the latest registered schema before storage (full Draft-07 / Draft 2020-12 JSON Schema core validation, Avro decoding, Protobuf validation; pre-v0.15.0 non-compiling JSON files fall back to legacy checks with a warning).
- Reliability decisions:
  - `schema-registry/1` capability gate prevents committing schema Raft entries until every voter supports them and restricts voter admission once schemas exist.
  - Background local-file importer reconciles pre-existing per-node schema directories on upgrade, setting conflicting local files aside as `*.conflict`.

### 6.17 Compliance, Retention, and Data Governance

- Purpose: automated data lifecycle enforcement and protected paths.
- Key files:
  - `internal/compliance/retention.go`
  - `internal/api/partition_handler.go` (admin compaction/retention)
- Main flow:
  - An hourly loop applies the max age and max size policies (`--retention-max-age-hours`, `--retention-max-size-gb`).
  - The retention enforcer parses each segment's header (`firstOffset`, `createdTS`) to pick candidates and always preserves the active segment per partition. It removes nothing itself: each candidate goes through the partition (`PartitionManager.RemoveRetainedSegment` then `Partition.PruneWAL`), with the same checks as compaction. In a cluster only the partition's leader removes segments, and only from the start of the log.
  - Matching `.index` files are deleted alongside reclaimed segments.
  - Partition admin RPC can trigger immediate retention and compaction actions.
- Reliability decisions:
  - Protected directories are skipped to prevent accidental cleanup.
  - The enforcer honors context cancellation so shutdown does not leave partial deletes.
  - Admin actions return explicit success/error and reclaimed counters.

### 6.18 CDC (Change Data Capture)

- Purpose: stream write-side changes to external sinks.
- Key files:
  - `internal/cdc/sink.go`
  - `internal/cdc/kafka_sink.go`
  - `internal/cdc/webhook_sink.go`
- Main flow:
  - Each partition's change feed (`internal/partition/changefeed.go`) reads the log behind the accepted watermark and hands events over in log order, on the partition's leader only.
  - `cdc.Manager.Deliver` writes each batch to every sink in order and reports failure; the feed then offers the same events again.
  - The feed's position is stored per partition (`changefeed.json`, also kept in backups) and sent to followers, so restarts and failovers continue it. A missing, malformed or out-of-range position is not taken for a newly enabled feed at the log's end: the feed replays the retained history from the log start (`openChangeFeed`), as does enabling a feed on a partition that already holds events, so sinks must tolerate duplicates.
- Reliability decisions:
  - Publishing never waits for a sink: a failing sink makes its partition's feed lag, and nothing is dropped.
  - Nothing queues in memory; events stay in the log until they are handed over.
  - Term-start controls advance feed cursors without being emitted. Lifecycle
    v1 refuses CDC and cross-region feeds: a raw publish sink has no mutation
    contract.

### 6.19 Auth and Audit

- Purpose: security and traceability.
- Key files:
  - `internal/auth/auth.go`
  - `internal/api/audit_interceptor.go`
  - `internal/audit/audit.go`
- Main flow:
  - Auth interceptors validate JWT and enforce policy.
  - Audit interceptor records important request actions.
- Reliability decisions:
  - Auth enabled requires a valid policy; production requires auth and policy.
    `--dev` does not disable explicitly enabled authentication.
  - Audit writes are guarded for thread safety.

### 6.20 SLO, Metrics, and Tracing

- Purpose: operational visibility and target tracking.
- Key files:
  - `internal/slo/slo.go`
  - `internal/api/metrics.go`
  - `internal/tracing/tracing.go`
  - `internal/tracing/grpc_interceptor.go`
- Main flow:
  - Interceptors capture request latency and errors.
  - Recorder aggregates p95/p99 and error rates.
  - Prometheus endpoint and tracing exporters expose telemetry.
- Reliability decisions:
  - Bounded recording windows prevent unbounded memory growth.
  - Tracing can degrade gracefully to no-op mode.

### 6.21 Tenant Resource Accounting

- Purpose: optional per-subject publish-rate limits. Storage, in-flight and
  cluster-wide quotas are not configurable in the shipped server.
- Key files:
  - `internal/tenant/tenant.go`
  - `internal/tenant/config.go` (`Accountant.LoadRateLimits`)
  - `internal/api/handlers.go` (tenant extraction and accounting hooks)
- Main flow:
  - `--tenant-limits-file` (`CRONOS_TENANT_LIMITS_FILE`) names a JSON object
    that maps a JWT subject to `max_events_per_second` (at least 1). It is read
    at startup only, and startup refuses it without authentication.
  - With limits configured, identity is the JWT subject (`default` without
    claims), publishes use receipt-based reservations, and each subject has a
    per-node token bucket with one second of burst.
  - Without the file, publishing skips the accountant and usage reports zero
    with `limits_configured: false`.
- Reliability decisions:
  - Reservation/refund regressions cover the accountant. The limits are per
    node and cover publish rate only, so this is not tenant isolation. See
    [tenant architecture](architecture/features/tenant.md).

### 6.22 Admin Dashboard and CLI

- Purpose: operator-facing visibility and control without writing custom clients.
- Key files:
  - `internal/api/admin_handler.go` — gRPC `AdminService` implementation (topology, partition health, replication lag, consumer groups, schemas, tenant usage, retention, compaction). `TriggerRebalance` checks admin permission and returns `Unimplemented`; leadership reconciles automatically after membership changes.
  - `internal/api/web_handler.go` — HTTP JSON proxy for `AdminService` and SPA static file serving.
  - `web/dashboard/*` — React 19 + Vite admin dashboard. `make build` (or the container build) copies its `dist/` into `internal/api/web/dist/`, which `web_handler.go` embeds with `//go:embed`; a plain `go build` embeds the files checked in there.
  - `cmd/admin/main.go` — `cronos-admin` gRPC CLI.
- Main flow:
  - The dashboard calls `/api/admin/*` endpoints served by the JSON proxy.
  - With auth disabled the proxy allows anonymous requests; with auth enabled,
    including in dev mode, it validates the bearer JWT and admin permission.
  - The dashboard polls topology/health/lag endpoints and renders snapshot bar charts for replication and consumer lag.
- Reliability decisions:
  - The SPA is built into the Go binary, so the UI is always version-locked to the server (a plain `go build` serves the checked-in build of `internal/api/web/dist`).
  - Background refetches keep existing data visible to avoid scroll jumps.
  - Read-only accessors in `internal/schema` and `internal/tenant` limit the admin surface while reusing existing registries.

## 7. Reliability and Production Decisions

### 7.1 Operational Feedback Loops

```mermaid
flowchart TB
    WAL[WAL segments] --> Compaction["Compaction: segments whose events are<br/>finished by every group and exported"]
    WAL --> Retention["Retention by age and size<br/>through PruneWAL; leader-only in a cluster"]
    WAL --> Backup[Backup scheduler snapshots]
    Disk[Disk monitor threshold] --> Compaction
    Metrics[SLO and Prometheus metrics] --> Alerts["Alerting; autoscaler logs threshold warnings"]
    Traces[OpenTelemetry traces] --> Metrics
    Audit[Audit logs] --> Compliance[Compliance reviews]
    Retention --> Compliance
```

### 7.2 Reliability Matrix

- Durability:
  - WAL v2 (term + payload checksum, segment boundary evidence) + CRC32 + fsync modes + backup scheduler (`cronos-admin restore`) + atomic metadata writes.
- Correctness:
  - Dedup, schema validation, epoch checks, current-term commitment and lifecycle
    recovery. Transactions remain experimental and unsupported in production.
- Backpressure:
  - Credits, admission control, memory guard (`--max-memory-percent`), rate
    limiters and backpressure metrics. Only per-subject publish rates are
    configurable (`--tenant-limits-file`); other per-tenant quotas are not.
  - A restart schedules only future timers; due events are read from the log at consumer pace.
  - Events held back by flow control are redelivered from the WAL when credits return; redrive needs a connected subscriber ([delivery.md](architecture/features/delivery.md), [ARCHITECTURE known limitations](../ARCHITECTURE.md#known-limitations)).
- Fault isolation:
  - Circuit breaker, retry queue, DLQ, service-level error boundaries.
- Operability:
  - Health endpoints, metrics, tracing, audit logs, periodic stats, admin dashboard; topology ISR from each partition's leader (`LeaderReport`); `cronos-admin cluster remove-node`; certificate hot reload; HTTP TLS.
  - **Gap (documented):** the `TriggerRebalance` admin RPC returns `Unimplemented` and the dashboard action is disabled; membership-driven rebalance works ([cluster.md](architecture/features/cluster.md)).
- Replication catch-up:
  - Join bulk snapshot + incremental follower catch-up, and a snapshot for a follower that falls far behind ([replication.md](architecture/features/replication.md)).

## 8. Debugging and Navigation Playbook

### 8.1 "Publish succeeded but not delivered"

1. Check API validation and dedup path in `internal/api/handlers.go`.
2. Confirm WAL append and offsets in `internal/storage/wal.go`.
3. Check schedule timestamp and wheel placement in `internal/scheduler/scheduler.go`.
4. Inspect worker/dispatcher flow in `internal/delivery/worker.go` and `internal/delivery/dispatcher.go`.
5. Verify subscriber credits and ack behavior.

### 8.2 "Node ownership or routing looks wrong"

1. Inspect router assignments in `internal/cluster/router.go`.
2. Check cluster member health in `internal/cluster/membership.go`.
3. Verify raft metadata state in `internal/cluster/raft.go` and manager sync in `internal/cluster/manager.go`.
4. Confirm `virtual-nodes` and replication settings in config.

### 8.3 "High duplicate rates or dedup false positives"

1. Review bloom capacity and TTL in config.
2. Inspect dedup backend behavior in `internal/dedup/bloom_store.go` and `internal/dedup/pebble_store.go`.
3. Validate message_id generation quality from producers.

### 8.4 "Replay inconsistent between nodes"

1. Check follower-read flag and ownership checks in replay path.
2. Verify replication lag and ISR status.
3. Compare partition high-watermarks and local WAL state.

## 9. Extension Points for Future Development

- New external sinks:
  - Add implementation under `internal/cdc` and register via startup wiring.
- New auth policy backend:
  - Extend `internal/auth` policy layer and interceptor path.
- New storage policy:
  - Extend WAL compaction/retention rules and backup integration.
- New tenant controls:
  - Add policy dimensions in `internal/tenant` and enforce in handlers.
- New cluster balancing strategy:
  - Extend hash ring weighting and move planner in `internal/cluster`.

## 10. Suggested Reading Order

For a developer new to the codebase:

1. `cmd/api/main.go` (composition and lifecycle).
2. `internal/api/grpc_server.go` (public API listener, interceptors), `internal/api/internal_grpc_server.go` (internal replication + Raft listener), and `internal/api/handlers.go` (entry points).
3. `internal/partition/manager.go` (system core assembly).
4. `internal/storage/wal.go` and `internal/scheduler/scheduler.go` (data and time model).
5. `internal/delivery/dispatcher.go` and `internal/consumer/group.go` (delivery and ack semantics).
6. `internal/cluster/manager.go`, `router.go`, `raft.go` (distributed control plane).
7. `internal/replication/*` (leader/follower/mTLS/region) and `internal/api/replication_server.go` (advanced reliability paths).
8. `internal/compliance`, `internal/schema`, `internal/slo`, `internal/tracing` (operational hardening).

---

If you keep this document open while stepping through `cmd/api/main.go` and the API handlers, every major production flow in CronosDB becomes straightforward to trace and reason about.
