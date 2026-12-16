# CronosDB v0.16.0

This release delivers a deep concurrency and reliability hardening pass across
the Go SDK (`pkg/client/...`) and core server subsystems (`internal/delivery`,
`internal/scheduler`, `internal/tx`, and `internal/cluster`), adds the Schema
Registry HTTP Admin API and `cronos-admin schema` CLI, adds automatic Docker
Hub `:latest` tagging on stable releases, fixes a 32-bit storage build issue,
decomposes the remaining oversized core files cleanly into focused in-package
files, and expands end-to-end acceptance and fault-injection test coverage.
It is not 1.0: the release gates of the
[1.0 readiness review](RELEASE_READINESS_1.0.0_2026-10-28.md) are still open
(a passing 24-hour soak, a soak on separate hosts, power-loss testing on real
disks, recovery and upgrade drills at production size).

## Who should upgrade

Every deployment (single-node and clustered) and every Go SDK consumer.
Applications using `pkg/client` benefit from hardened connection pooling,
topology-aware leader routing, half-open circuit breaker recovery without
wedging, safe hedged publishes, and consumer ack/reconnect fixes. Server nodes
benefit from delivery dispatcher, scheduler, transaction coordinator, and
cluster leadership/membership/router/Raft hardening, plus the new schema admin
HTTP endpoints and `cronos-admin schema` tooling.

The supported upgrade from v0.15.0 is unchanged: stop every node, replace the
binary or image, and start them again; data directories are kept. Nothing is
converted at startup. Rolling upgrade and rollback with v0.15.0 remain
compatible; see [Compatibility](#compatibility) below.

## What behaves differently

- **New Schema Registry HTTP Admin endpoints and `cronos-admin schema` CLI.**
  - `POST /api/admin/schema/validate` validates a schema definition (and
    optional sample payload) against the node's strict validator and topic
    compatibility rules without persisting.
  - `PUT /api/admin/schema/compatibility` updates a topic's compatibility mode
    (`NONE`, `BACKWARD`, `FORWARD`, `FULL`) at runtime.
  - `cronos-admin schema validate`, `cronos-admin schema check-dir [--strict]`,
    and `cronos-admin schema register [--dry-run]` provide offline schema
    compilation/auditing and online HTTP admin registration.
- **Docker Hub `:latest` is updated automatically by the release workflow** on
  stable `vX.Y.Z` tags alongside `johnny711dock/cronos-db:<X.Y.Z>`, pointing to
  the exact same signed and attested multi-platform index as `ghcr.io`.
- **Go SDK (`pkg/client`) hardening.**
  - Per-address circuit breakers limit half-open probes cleanly, release probe
    slots on caller cancellation (`ReleaseProbe`), and treat reachable
    `not leader` / `overloaded` responses as healthy so recovering nodes are
    never wedged out.
  - Metadata refresh immediately wakes on `MarkStale()`, prunes stale `served`
    routing entries on leader/topology changes, and avoids DNS IP expansion
    when TLS SAN verification is active without an explicit `ServerName`.

## Changes

- **Go SDK hardening & structural splits (`pkg/client/...`).**
  - Fixed concurrency, routing, ack, circuit-breaker, connection-pool,
    metadata-refresh, error-classification, and hedging issues across
    `pkg/client` and `pkg/client/internal/{circuitbreaker,connpool,errs,hedging,metadata}`.
  - Added regression test suites across `pkg/client` and all internal client
    subpackages.
  - Split `producer.go` (`producer_message.go`, `producer.go`,
    `producer_async.go`) and `consumer.go` (`consumer_config.go`,
    `consumer.go`, `consumer_ack.go`) with zero behavior change.

- **Schema Registry HTTP Admin API, CLI, and release polish.**
  - Added `internal/schema/ops.go` (`ParseType`, `ParseCompatibilityMode`,
    `ValidateDefinition`, `ValidatePayload`, `AuditDir`), HTTP handlers in
    `internal/api/admin_handler.go` / `internal/api/web_handler.go`, and
    `cmd/admin/schema_cmd.go`.
  - Updated `.github/workflows/release.yml` to tag `johnny711dock/cronos-db:latest`
    on stable `vX.Y.Z` tags and verify digest equality with the signed index.
  - Fixed a 32-bit integer overflow in `internal/storage/segment_write.go`.

- **Core subsystem hardening (`delivery`, `scheduler`, `tx`, `cluster`).**
  - **Delivery (`internal/delivery`):** made `Dispatcher.dlq` an
    `atomic.Pointer`, enforced `shard.mu -> retryMu` lock order across
    subscribe/retry tracking, tracked retries before `sendRetry` while preserving
    `CreditsConsumed`, replaced blocking NACK sleeps with non-blocking retry
    scheduling, moved `sendToDLQ` and `Stream.Send` off locks, switched
    `GetStats` to read-only `circuitBreaker.IsOpen()`, cleared maps/heaps on
    `Close()`, and added graceful `sync.WaitGroup` shutdowns to `Worker` and
    `DeadLetterQueue`.
  - **Scheduler (`internal/scheduler`):** closed `coldStore` on recovery error,
    prevented wall-clock step-back from misrouting budgeted hot events,
    recreated `workerDone` on restart, forced a final checkpoint on `Stop()`,
    fixed the `hydratorInterval` data race, added `startTimeMs` to
    `GetNextEventTime()`, locked `overflowWheel.mu` in `TimingWheel` add/rollback,
    clamped negative/`MaxInt64` cold-store keys, enforced global-before-partition
    lock order during hydration, and evicted stale non-wheel items in
    `reserveEarlier`.
  - **Transactions (`internal/tx`):** added per-transaction mutexes and bounded
    completed-tx pruning, persisted `txLog` before mutating transaction status
    with rollback on failure, moved `Begin` disk sync off `c.mu`, reattached real
    `PartitionParticipant`s in `RecoverPreparedLocks`, added prepared-tx timeout
    and backoff shift clamps in `recover()`, and added `sync.WaitGroup`/`sync.Once`
    shutdowns plus `Handler.Close()`.
  - **Cluster (`internal/cluster`):** enforced `metadataCurrent()` and
    `isHeldBack()` in `IsPartitionWritable`, fenced departing leaders in
    `advanceTransfers`, preserved same-rack fallback replicas in `HashRing`,
    included retiring replicas in capability checks, added `Router.Stop()` and
    Raft-committed routing with deadlock-free `GetLeaderPartitions()`, fixed
    Raft/Manager partial-init cleanup and `Start()`/`Stop()` deadlocks, made
    rebalance syncs non-blocking, propagated `Rack`/`Zone`/`Region` across
    membership/memberlist, and enforced copy-on-write `*Node` immutability with
    synchronized gossip connections.

- **Maintainability & acceptance testing.**
  - Split `internal/delivery/dispatcher.go`, `internal/cluster/leadership.go`,
    `internal/cluster/membership.go`, `internal/storage/wal.go`,
    `internal/replication/leader.go`, and `internal/partition/manager.go` into
    focused in-package files with zero behavior change, and updated live
    architecture documentation pointers.
  - Added three end-to-end / fault-injection acceptance tests:
    `TestProducerHedgingAndFailoverAcrossLeaderStepDown`,
    `TestConsumerReconnectCheckpointResumeAndSyncManualAckAcrossLeaderStepDown`,
    and `TestSchemaRegistryHTTPAdminAndCLIEndToEnd`.

## Compatibility

- **On disk:** WAL, consumer progress, dedup, DLQ, schema storage, and cluster
  metadata formats are unchanged from v0.15.0.
- **Wire:** gRPC services and wire formats are backward compatible with v0.15.0;
  two additive HTTP admin routes (`POST /api/admin/schema/validate`,
  `PUT /api/admin/schema/compatibility`) were added.
- **Flags:** none removed or renamed.

## Verification

- **CI on the release code (`production-checks`, PR #66 run 49779139519 on
  `a4bc82c`):** all 6 jobs passed — `go` (Rust `cargo test --locked`,
  `go test -race` with `CGO_ENABLED=1`, pure-Go `CGO_ENABLED=0`, 5-platform
  release cross-builds), `fault-campaign` (full 3-node acceptance and fault
  campaign including the 3 new SDK/schema acceptance tests),
  `dashboard-and-chart`, `go-security` (`govulncheck` + `cargo audit`),
  `production-chart-startup` (Trivy image scan, `TestNetworkPartitions`,
  memory-limited restart, Kubernetes kind smoke test), and `GitGuardian`.
- **Local runs (`go1.26.12`, `cargo 1.95.0`):**
  - Windows `amd64` / `386` (`CGO_ENABLED=0`): `gofmt`, `git diff --check`,
    `go vet` (default and `-tags acceptance`), `cmd/api` and `cmd/admin` builds,
    `GOARCH=386 ./internal/storage` build, all 18 touched package test suites,
    `TestLeaderReplacedByAnEmptyNode`, and all 3 new acceptance tests passed.
  - Linux WSL: Rust `cargo test --locked` and `--release --locked`,
    `CGO_ENABLED=1 go vet`, `CGO_ENABLED=1 go test -race -count=1` across all
    18 touched packages with zero data races, `CGO_ENABLED=0` builds and tests,
    and all 3 new acceptance tests passed.
