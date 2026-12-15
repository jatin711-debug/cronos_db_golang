# CronosDB v0.14.3

This release hardens the storage, scheduling, replication, security, and API
surfaces: it adds crash-safe dead-letter queue (DLQ) compaction outside publish
and retention locks, consolidates single and batch publishing onto one
durability and replication pipeline, fixes timing-wheel overflow and cascade
cancellation bugs, drains replication leader workers cleanly on shutdown,
clears orphaned cold-store entries during hydration, and hardens the Rust FFI,
CDC webhooks, JWT validation, schema caching, and per-topic rate limiting. It
also builds with Go 1.26.12 and `golang.org/x/net` v0.64.0 for five standard
library and `x/net` security advisories published since v0.14.2. It changes no
flag or client API.
It is not 1.0: the release gates of the
[1.0 readiness review](RELEASE_READINESS_1.0.0_2026-10-28.md) are still open
(a passing 24-hour soak, a soak on separate hosts, power-loss testing on real
disks, recovery and upgrade drills at production size).

## Who should upgrade

Every deployment (single-node and clustered). All nodes gain the Go 1.26.12 and
`golang.org/x/net` v0.64.0 security fixes, timing-wheel and publish-path
integrity fixes, JWT `exp` enforcement, webhook/schema/FFI hardening, and
crash-safe DLQ compaction.

The supported upgrade from v0.14.2 is unchanged: stop every node, replace the
binary or image, and start them again; data directories are kept. Nothing is
converted at startup. Going back to v0.14.2 is the same procedure; see
[Compatibility](#compatibility) below for DLQ compacted snapshot files.

## What behaves differently

- **JWTs must carry an `exp` claim**, and optional issuer (`iss`) and audience
  (`aud`) checks are supported when configured. Tokens without an expiration
  claim are now rejected.
- **CDC webhook sinks reject non-`http(s)` URLs, disable HTTP redirects,
  require 2xx responses, drain response bodies for keep-alive reuse, and
  support optional HMAC-SHA256 signing.**
- **Admin HTTP responses include browser security headers**, and invalid
  retention query parameters return `400 Bad Request` instead of being ignored.
- **Single-event `Publish` no longer falls back to a topic-hashed partition**
  when opening its key-assigned partition fails, matching `PublishBatch` so
  retries always hit the same partition and dedup store.
- **DLQ compaction runs outside `ReplicateMu`/retention locks** and writes
  checksummed version-2 snapshot segments once all expected replicas have
  acknowledged the exact queue version.

## Changes

- **Crash-safe, lock-free DLQ compaction and replication safety.**
  - Compacted DLQ segments carry a checksummed version-2 snapshot header
    (sequence number, exact snapshot byte size, and CRC32) that atomically
    supersedes older segments on rename, preventing removed deliveries from
    reappearing after a crash mid-cleanup or a failed unlink (such as a locked
    file on Windows).
  - Compaction streams records rather than loading every segment into RAM,
    retries failed unlinks oldest-first without rewriting live data, ignores
    bounded in-memory cache evictions (`maxSize`) and normal 64 MiB segment
    rotation when checking whether compaction is needed, and refuses to compact
    damaged journals without aborting WAL retention sweeps.
  - Compaction runs outside `ReplicateMu`, `pruneMu`, `lifecycleMu`, and the
    partition manager lock, gated on exact queue version (`CompactIfCurrent`)
    and acknowledgement by all expected replicas (`DeadLettersReplicatedBy`).
  - Replication exports omit payloads already tombstoned while still sending
    their tombstones so an interrupted multi-page transfer cannot resurrect a
    removed delivery on an already-compacted replica.

- **Unified publish and retry durability path.**
  - Consolidated `Publish` and `PublishBatch` onto a shared pipeline
    (`internal/api/publish.go`) covering validation, dedup and tenant-quota
    rollback, WAL append, replication acknowledgement waits, scheduling, and
    dedup completion recording.
  - Both RPCs now register active publish tokens (`AcquirePublish` /
    `RegisterPublish`) before touching partition stores so a concurrent release
    or shutdown cannot close stores mid-publish.
  - Fixed `--max-schedule-ahead` nanosecond duration overflow that let extreme
    timestamps bypass the schedule-ahead limit.

- **Timing wheel, scheduler hydration, and shutdown hardening.**
  - Widened `TimingWheel.tickMs` to `int64` so far-future timestamps (up to
    `math.MaxInt64`) do not wrap overflow wheels, avoided allocating unused
    100K expired channels on overflow wheels, fixed doubly-linked list
    corruption when canceling a cascaded timer, made `AddTimers` atomic on
    error, and released hot budget reservations when batch scheduling fails.
  - Reset stale cold-store entries on replicated partition startup and delete
    orphaned cold-store offsets during hydration to prevent follower log spam
    and head-of-line blocking.
  - `Leader.Stop()` now rejects new followers, sends, and progress readers,
    closes follower connections, and waits for all in-flight workers before
    partition stores close; fixed follower send-queue insertion ordering,
    atomic `Epoch` reads in `GetStats()`, and race-free
    `Partition.ReplicationLeader()` accessors.

- **Security and performance hardening across FFI, APIs, schemas, and storage.**
  - Added `runtime.KeepAlive`, null-pointer, empty-key, and parameter guards to
    the Rust bloom-filter FFI and Go cgo wrappers.
  - Wired public gRPC `MaxConnectionIdle`, `MaxConnectionAge`, and
    `MaxConnectionAgeGrace` into server keepalive parameters, made per-IP rate
    limits configurable, enforced per-topic rate limits across mixed
    `PublishBatch` requests with atomic refund on rejection, replaced string
    map keys with struct keys, and bounded total topic rate-limiter buckets.
  - Cached compiled JSON and Avro schemas at register/load time, validated
    schema topic names against path traversal, persisted schema files
    atomically, preallocated AEAD cipher buffers, and tightened backup file and
    directory permissions to `0700`/`0600`.
  - Allowed for remote node clock differences in `TestSoak`'s early-delivery
    check for multi-host runs.

## Security

- **Go 1.26.12** (from Go 1.26.11) and **`golang.org/x/net` v0.64.0** (from
  v0.62.0, with updated `golang.org/x/{mod,sync,sys,text,tools}`): addresses
  `GO-2026-7052`, `GO-2026-7051`, `GO-2026-7049`, `GO-2026-7039`, and
  `GO-2026-7037` in `net/http`, `net/http/httputil`, `mime/multipart`, and
  `golang.org/x/net`.
- **JWT `exp` required**, optional `iss`/`aud` validation, webhook redirect
  blocking and HMAC-SHA256 signing, admin HTTP security headers, schema path
  traversal validation, `0700`/`0600` backup permissions, and Rust FFI
  null/bounds hardening.

## Compatibility

- **On disk:** WAL, consumer progress, dedup, and cluster metadata formats are
  unchanged. Compacted DLQ segments write header version 2 (`seq`, exact
  snapshot `size`, CRC32 in the existing 64-byte header) with the same
  per-record framing as version 1. Older builds (such as v0.14.2) skip the
  64-byte DLQ header and read the records normally; because superseded segments
  are unlinked oldest-first and cleanup stops on the first error, later
  tombstones remain intact if downgraded mid-cleanup.
- **Wire & cluster metadata:** unchanged.
- **Flags:** none removed or renamed. Public gRPC keepalive idle/age settings
  are now wired into the server keepalive parameters, and JWTs without an
  `exp` claim are rejected when auth is enabled.

## Verification

- New regression tests covering crash-safe DLQ snapshot compaction, partial
  unlink cleanup (including Windows `CreateFile` lock contention), damaged DLQ
  preservation without blocking WAL retention, follower-ack gating across
  unattached replicas, interrupted DLQ replication transfers, cross-RPC single
  and batch publish retries, partition-open failure routing, `--max-schedule-ahead`
  overflow, far-future timing-wheel wraparound, cascaded timer removal, atomic
  `AddTimers` rollback, budget reservation release on failed batch schedule,
  leader shutdown worker draining, epoch-stats concurrency, orphaned cold-store
  hydration, Rust FFI bounds/null checks, webhook security, JWT claims, schema
  hardening, and per-topic batch rate limiting.
- **CI (`production-checks`)** on PR #58 (run 49528851009): all jobs passed,
  including Rust `cargo test --locked`, `go test -race` (`CGO_ENABLED=1`),
  pure-Go `go test` (`CGO_ENABLED=0`), 5-platform binary builds,
  `fault-campaign`, `dashboard-and-chart` (tests, build, `npm audit`, chart
  checks), `go-security` (`govulncheck` v1.11.0 + `cargo audit`), and
  `production-chart-startup` (Trivy image scan, container network partitions,
  memory-limited restart, and Kubernetes kind production chart smoke test).
- **Local Linux WSL verification** on the same fixes: full `-race` (`CGO_ENABLED=1`)
  and pure-Go (`CGO_ENABLED=0`) unit suites (36/36 packages), 20/20 runnable
  acceptance tests including `TestFaultCampaign`, `TestRollingUpgradeAndRollback`
  against `v0.14.2`, and `TestPowerLoss` under LazyFS in both `every_event` and
  `batch` fsync modes; plus Windows `amd64` tests including
  `TestDLQCompactionLockedOldFile`.

The release workflow (run 49536401680) built both images from the tag, scanned
them, ran the network-partition and memory-limited restart tests on the amd64
image and started the arm64 one, then published them as one index,
`sha256:b55d217d26bff2429e8e0d32f25ebb0a3b34a6ab39ecd40e38b40e32131fa165`, with attested provenance, an SPDX SBOM and a cosign signature. The
index was copied unchanged, signature and attestations included, to
`johnny711dock/cronos-db:0.14.3` and `:latest`. `gh attestation verify` accepts
its provenance and its SBOM under both names.

## Known limits

Unchanged from v0.14.2, and this release makes no new capacity claim. The 1.0
readiness gates (a passing 24-hour soak, a 24–72 hour soak on separate hosts,
power-loss testing on real disks, and production-sized recovery and upgrade
drills) remain open.
