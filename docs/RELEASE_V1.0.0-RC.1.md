# CronosDB v1.0.0-rc.1 (Pre-release)

`v1.0.0-rc.1` is the first release candidate for CronosDB 1.0.0. It builds on
[v0.16.0](RELEASE_V0.16.0.md) by adding **Raft-replicated topic schemas and
compatibility modes** (`schema-registry/1`) with follower forwarding,
rolling-upgrade capability gating, persisted compatibility modes, and automatic
migration of pre-existing node-local schema files.

This is a **pre-release candidate** intended for 24–72 hour multi-host soak
validation, rolling upgrade/rollback drills from `v0.16.0`, and production-size
backup/restore and power-loss verification prior to cutting `v1.0.0`. Default
stable installs (`:latest`, Helm chart `0.16.0`) remain on `v0.16.0`.

## What's new since v0.16.0

- **Cluster-wide Raft-replicated Schema Registry (`schema-registry/1`).**
  - Topic schemas and compatibility modes are committed to the cluster Raft
    metadata log (`CommandTypeAppendSchemas`, `CommandTypeSetSchemaCompatibility`)
    and included in Raft snapshots (`internal/cluster/schemas.go`, `raft.go`).
  - Optimistic concurrency control (`BaseVersion`, `BaseHash`,
    `BaseCompatibility` → `ErrSchemaConflict`) prevents lost concurrent schema
    updates.
  - `ClusterFSM.AppliedIndex()` tracks the true post-apply index (after both
    FSM mutation and `onSchemaChange` listener execution, preserved across
    snapshots), guaranteeing read-your-writes on followers via
    `WaitSchemaApplied`.
  - Any cluster node accepts `POST /api/admin/schemas` and
    `PUT /api/admin/schema/compatibility` (or `cronos-admin schema register`):
    followers forward writes to the Raft leader over internal mTLS gRPC
    (`RaftService.ProposeSchema`) and wait for local apply before responding.
  - Every node mirrors committed schemas into `<data-dir>/schemas` and
    persists compatibility modes in `<data-dir>/schemas/compatibility-modes`
    (fixing restart loss of compatibility modes in both standalone and cluster
    deployments).
- **Rolling-upgrade safety & automatic local-file migration.**
  - Schema writes are gated on every Raft voter advertising
    `schema-registry/1` (`FailedPrecondition` during mixed-version rolling
    upgrades until all voters are upgraded). Once the cluster holds schemas,
    only voters advertising `schema-registry/1` are admitted.
  - After upgrading from `v0.16.0` (where schemas were node-local), each node's
    background importer (`ClusterSchemas.Start`) reconciles its local
    `<data-dir>/schemas` files into Raft automatically; identical versions are
    settled cleanly and any locally diverging definition is set aside as
    `<name>.conflict` while the cluster's schema is enforced.
- **Test stability.**
  - Buffered `dialStarted` and added prompt context cancellation in
    `TestPool_SlowAddNodeDoesNotBlockHealthyLookups`.

## Compatibility

- **On disk:** WAL, consumer progress, dedup, DLQ, and existing
  `<data-dir>/schemas/<topic>_v<N>.json` files are backward compatible with
  `v0.16.0`. A new `<data-dir>/schemas/compatibility-modes` file is written
  alongside schema JSON files.
- **Wire:** Adds internal `RaftService.ProposeSchema` RPC on the mutual-TLS
  internal cluster port. Public client gRPC and HTTP Admin API contracts are
  unchanged.
- **Rolling upgrade from v0.16.0:** Upgrade all nodes one by one; during the
  mixed window, existing local schemas continue to be enforced and new cluster
  schema writes return `FailedPrecondition` until all voters advertise
  `schema-registry/1`, after which pre-existing local schemas are imported
  automatically.

## Verification

- **CI on PR #68 (`production-checks`, run 49855360888 on `df870b0`):** all 6
  jobs passed — `go` (Rust `cargo test --locked`, `CGO_ENABLED=1 go test -race`,
  pure-Go `CGO_ENABLED=0`, 5-platform cross-builds), `fault-campaign`
  (including the updated 3-node Raft-replicated schema acceptance test with
  follower forwarding, leader/follower verification, and follower restart),
  `dashboard-and-chart`, `go-security` (`govulncheck` + `cargo audit`),
  `production-chart-startup`, and `GitGuardian`.
- **Nightly CI on `v0.16.0` base (`nightly-acceptance`, run 49819959914 on
  `50eb58a`):** all 5 active jobs passed — `power-loss`, `upgrade`,
  `containers`, `processes`, and `remote-soak`.
- **Local cross-platform runs (`go1.26.12`, `cargo 1.95.0`):**
  - Windows `amd64` (`CGO_ENABLED=0`): `gofmt`, `git diff --check`, `go vet`
    (default + acceptance), `cmd/api` & `cmd/admin` builds, `internal/schema`,
    `internal/cluster` (plus 5x stress on
    `TestRaft_SchemasReplicateAndSurviveARestart`), `internal/api`,
    `cmd/admin`, `cmd/api`, `pkg/client/internal/connpool` (50x stress), and
    live 3-node `TestSchemaRegistryHTTPAdminAndCLIEndToEnd`.
  - Linux WSL: Rust `cargo test --locked` & `--release --locked`,
    `CGO_ENABLED=1 go vet`, `CGO_ENABLED=1 go test -race -count=1` across
    `internal/schema`, `internal/cluster` (plus 5x `-race` stress),
    `internal/api`, `cmd/admin`, `cmd/api`, `CGO_ENABLED=0` builds & tests,
    and live 3-node `TestSchemaRegistryHTTPAdminAndCLIEndToEnd`.

## Remaining exit criteria for `v1.0.0`

Per [RELEASE_READINESS_1.0.0_2026-10-28.md](RELEASE_READINESS_1.0.0_2026-10-28.md):
1. Passing 24–72 hour multi-host soak on `v1.0.0-rc.1` (verifying flat RSS,
   disk bounds, and tail lateness under load + faults + slow consumers).
2. Passing `nightly-acceptance` run on `v1.0.0-rc.1` (`baseline=v0.16.0`).
3. Real-host power-cut test and multi-GB backup/restore + snapshot refill drill.
