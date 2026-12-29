# Transactions (2PC) Architecture

> **Experimental. Not supported in production.** Transactions are disabled by
> default. The `TransactionService` is registered only when the server runs
> with `--dev --experimental-features`; without `--dev`,
> `--experimental-features` is refused at start ("transactions, online
> splitting and cross-region replication are not supported in production",
> `internal/config/config.go`). Nothing on this page is a supported guarantee.

`--event-lifecycle` cannot be combined with `--experimental-features`; lifecycle
v1 does not support transactions, online splitting or cross-region replication.
See [compatibility](../../RETENTION_AND_EVENT_LIFECYCLE.md#change-feeds-and-migration).

## Purpose

The transaction module is an experimental two-phase commit coordinator: it
runs prepare and commit phases across partition participants.

## Key Files

- [internal/tx/coordinator.go](../../../internal/tx/coordinator.go)
- [internal/tx/transaction_handler.go](../../../internal/tx/transaction_handler.go)
- [proto/events.proto](../../../proto/events.proto)

## Main Flow

1. Transaction request enters transaction service handler.
2. Coordinator Prepare path executes phase-1 state transition and participant checks.
3. Commit path applies phase-2 commit operations from prepared state.
4. After a restart the transactions in `tx_log.json` are loaded again, and a recovery loop finishes or aborts them.

## Design of the Experimental Implementation

These describe what the code does. They are not tested or supported as
guarantees.

- Prepare and commit are separate phases.
- State transitions are written to `tx_log.json` in the data directory, so the
  coordinator can find in-flight transactions after a restart.
- `tx.NewHandler(pm)` gives the coordinator the **PartitionManager**, so
  Begin/Prepare/Commit write to real partitions. `cmd/api/main.go` creates it
  only with `--experimental-features`.
- With `--auth-enabled`, the handler applies no per-RPC authorization: any
  authenticated subject can begin, prepare, commit or abort (`transaction_handler.go`).
- A recovery loop (every 30 s) re-drives Commit for Committing transactions and
  aborts Pending and Prepared ones past their timeout: a vote to prepare is not
  a decision to commit. Whether this holds
  up across crashes, failovers and replicated partitions has not been
  verified.

## Debug Pointers

- State transition bugs: [internal/tx/coordinator.go](../../../internal/tx/coordinator.go)
- RPC mapping and validation: [internal/tx/transaction_handler.go](../../../internal/tx/transaction_handler.go)

## Diagrams

### Transaction state machine

```mermaid
stateDiagram-v2
    [*] --> Pending : BeginTransaction
    Pending --> Prepared : PrepareTransaction - all participants vote yes
    Pending --> Aborted : any vote no / AbortTransaction / recovery timeout
    Pending --> Committing : CommitTransaction auto-prepares when Pending
    Prepared --> Committing : CommitTransaction
    Prepared --> Aborted : AbortTransaction / recovery timeout
    Committing --> Committed : all participant commit markers written
    Committing --> Committing : commit callback failure - stays Committing, recovery loop retries with backoff
    Committed --> [*]
    Aborted --> [*]

    note right of Committing
        Coordinator statuses are exactly: Pending, Prepared,
        Committing, Committed, Aborted. There are no
        FailedCommit or Recovering states: the recovery loop
        (30s ticker) re-drives Commit for Committing
        transactions and aborts Pending and Prepared
        transactions that exceeded their timeout.
    end note
```

### Related diagrams

- [System overview](../README.md#system-overview)
