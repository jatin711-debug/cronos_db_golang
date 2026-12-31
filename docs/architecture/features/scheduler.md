# Scheduler and Timing Wheel Architecture

## Purpose

The scheduler controls when events become deliverable, using a hot timing wheel and cold store hydration under a node-wide payload budget.

## Key Files

- [internal/scheduler/scheduler.go](../../../internal/scheduler/scheduler.go)
- [internal/scheduler/timing_wheel.go](../../../internal/scheduler/timing_wheel.go)
- [internal/scheduler/cold_store.go](../../../internal/scheduler/cold_store.go)

## Main Flow

1. Publish path schedules events by schedule timestamp.
2. Near-future events live in hot timing wheel slots.
3. Far-future events and payloads over the memory budget are staged as references in the cold store.
4. Hydrator moves due-near events into hot wheel.
5. Ready events are emitted to the worker queue.

## Production Decisions

- Hierarchical wheel gives near O(1) scheduling behavior.
- Defaults: **`-tick-ms=10`**, **`-wheel-size=600`** (6s root span); hot window default 60 minutes.
- **The wheel follows the clock.** Each ticker fire (`worker` in `scheduler.go`) calls `advanceWheel`, which moves the wheel to the tick the wall clock has reached, expiring a slot only once the clock has passed its end, so nothing fires early. Up to 1,000 ticks are taken per fire, so catching up after a stall does not hold `tickMu` for the whole distance. Before v0.10.0 the wheel advanced one tick per fire, and every stall (hydration pass, GC pause, CPU throttling) delayed every later event permanently.
- `PartitionService.GetSchedulerStatus` reports a local partition's active timers, ready events, tick and wheel size; `avg_delay_ms` and `max_delay_ms` are always 0 (`partition_handler.go`). It needs only a valid token.
- Adaptive hydrator interval (5s–5min) manages cold-store scan pressure.
- `--scheduler-memory` defaults to 64 MiB across all partitions (minimum 32 MiB). Payloads, metadata and timer/accounting overhead count toward this budget. It excludes worker queues, Pebble caches and temporary WAL read buffers, so it is not an RSS limit.
- Hydration scans at most 1,024 references per pass, with WAL payload reads serialized across partitions. Within a partition, earlier work can evict later timers back to disk. Draining ready events wakes hydration.
- `--hot-window-minutes=0` disables time-based cold routing; budget overflow still uses cold references.
- **Crash recovery:** restore `timer_state.json` when present and rebase `currentTick` from the wall clock. The retained log is then read from its first offset for the events that are not due yet, and only those are scheduled ([timers.go](../../../internal/partition/timers.go)). Segments whose events are all due are passed over. A replicated partition does this when its node becomes leader, not at start. It happens in the background while the partition takes publishes and subscriptions, so an event that comes due before it was read is delivered late (`cronos_partition_timers_loading`). Events that came due while the node was down are not queued: they stay in the log, and a subscription reads what its group has not finished from the log when it starts, at the pace its consumers take it (`redriveRetained` in `internal/api/subscribe.go`). Nothing is dropped, and the backlog is not loaded into memory at start.
- Ready-queue and wheel size admission limits reject publish under overload (`ResourceExhausted`).
- In lifecycle mode, reconstruction and delivery consult the partition's active
  event index. Canceled and superseded copies, stale timers and internal
  term-start records are not delivered. The partition holds the same gate
  across the active-state check and send that a mutation takes while appending,
  so a cancellation cannot race between that check and delivery. A staged
  successor stays behind the accepted boundary. See the
  [lifecycle contract](../../RETENTION_AND_EVENT_LIFECYCLE.md).

## Debug Pointers

- Delayed or early trigger issues: [internal/scheduler/timing_wheel.go](../../../internal/scheduler/timing_wheel.go)
- Hydration lag / recovery: [internal/scheduler/scheduler.go](../../../internal/scheduler/scheduler.go)
- Partition WAL timer replay: [internal/partition/replay.go](../../../internal/partition/replay.go)

## Diagrams

### Scheduler hot-cold path

```mermaid
flowchart LR
    Publish[Publish event] --> Decision{Within hot window?}
    Decision -- yes --> HotWheel[Hot timing wheel]
    Decision -- no --> ColdStore[Cold store]
    ColdStore --> Hydrator[Hydrator scan]
    Hydrator --> HotWheel
    HotWheel --> Tick[Scheduler tick]
    Tick --> Ready[Ready queue]
    Ready --> Worker[Delivery worker]
```

### Related diagrams

- [Publish flow](api.md#publish-flow)
