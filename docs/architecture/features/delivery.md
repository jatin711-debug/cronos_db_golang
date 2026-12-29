# Delivery Pipeline Architecture

## Purpose

The delivery module moves scheduled events to subscribers with backpressure, retry, and dead-letter safety.

## Key Files

- [internal/delivery/worker.go](../../../internal/delivery/worker.go) — scheduler-driven worker that drains ready events.
- [internal/delivery/dispatcher.go](../../../internal/delivery/dispatcher.go), [internal/delivery/dispatch.go](../../../internal/delivery/dispatch.go) — 32-shard dispatcher with credit-based flow control.
- [internal/delivery/sender.go](../../../internal/delivery/sender.go) — the queue and sender of each subscription, and the end of one whose consumer stopped reading.
- [internal/delivery/retry_queue.go](../../../internal/delivery/retry_queue.go) — non-blocking min-heap retry queue ordered by `retryAt`.
- [internal/delivery/circuit_breaker.go](../../../internal/delivery/circuit_breaker.go) — per-subscription circuit breaker (Closed→Open→HalfOpen).
- [internal/delivery/dlq.go](../../../internal/delivery/dlq.go), [internal/delivery/dlq_segment.go](../../../internal/delivery/dlq_segment.go), [internal/delivery/dlq_journal.go](../../../internal/delivery/dlq_journal.go) — append-only DLQ segments with crash-safe snapshot compaction (binary, CRC32, 64MB rotation).
- [internal/delivery/dlq_operator.go](../../../internal/delivery/dlq_operator.go), [internal/delivery/redeliver.go](../../../internal/delivery/redeliver.go) — listing and deleting dead letters, and delivering them again.
- [internal/delivery/expiry.go](../../../internal/delivery/expiry.go) — the ack deadlines of the deliveries that consumers hold.

## Main Flow

1. Worker is notified by scheduler when events become ready.
2. Dispatcher assigns deliveries to subscriptions, and each subscription's sender writes them to its stream.
3. Ack success commits progress; failures move to retry queue.
4. Retries use backoff and circuit breaker protections.
5. Exhausted retries move to the DLQ, where an operator lists, retries or deletes them.

## Production Decisions

- **Lifecycle delivery gate:** canceled and superseded copies are suppressed,
  including stale wheel/ready-queue entries. A staged mutation freezes its
  predecessor without releasing retention; the successor cannot be delivered
  until accepted. The active-state check shares a gate with mutations, which
  is not held during the send; an event on its way to a consumer cannot be
  changed.
  Acks always refer to the delivered physical offset. Lifecycle operations only
  change future work; they cannot recall work already sent to a consumer. See
  the [contract](../../RETENTION_AND_EVENT_LIFECYCLE.md).

- **A consumer that does not read holds up only itself.** Dispatching queues a delivery and never waits for a stream. One goroutine for each subscription writes its deliveries in the order they were dispatched, repeats included, and ends when none is left. What waits for a stream is bounded at 8 MiB for each subscription, besides its credits. A stream that does not take one message for the ack timeout, and at least 10 s, loses its subscription: the consumer gets `ResourceExhausted` and subscribes again, and its deliveries go back to the group without counting as an attempt. The ack deadline runs from when the stream has taken a delivery.
- **A slow consumer is not a failing one** ([pace.go](../../../internal/delivery/pace.go)). The ack timeout of a delivery runs from when it was sent, or from the consumer's last answer if that was to a delivery sent before it. A delivery that the consumer passed over, or hangs on, times out as before. A delivery has at most 16 events until the consumer has acknowledged one. After that it has as many as the consumer has shown to get through in a quarter of the timeout, at most twice as many as before and 512 at most, and half as many when one has timed out. An ack that comes while a delivery waits to be sent again is accepted. Up to v1.0.0-rc.1 a consumer with more in hand than it handled within the timeout had events delivered twice, and dead-lettered although it had handled them.
- The circuit breaker pauses a subscription whose sends fail or whose consumer refuses deliveries (nack). A send that succeeds counts as a success, and so does an ack; a delivery that is not acknowledged in time counts as neither. After the pause every delivery is tried again: the first success closes the breaker and the first failure opens it again.
- Retry queue is non-blocking and deadline ordered (no inline sleep in timeout loop).
- Dispatcher sharding reduces lock contention in high concurrency.
- **DLQ is constructed per partition** at create time (`NewEncryptedDeadLetterQueue` + `NewDispatcherWithDLQ` in `partition.Manager`) so poison messages are not silently dropped.
- **DLQ journal replication** copies failed payloads and removal tombstones in bounded pages. Followers sync before acknowledging; completion transfer and retention wait for the copies. See [upgrade behavior](../../HARDENING_V0.7.0.md#completion-and-dead-letter-replication).
- **A dead letter has an ID of its own**, made of its delivery, consumer group, offset and time of failure, and the same on every replica. A removal names the one dead letter it is about. Up to v1.0.0-rc.1 it named the delivery, and hid every other one of that name: of another group whose consumers used the same subscription ID, and of the same event when it failed again later. Those removals still count as they did, and an older follower reads the new ones as it read its own.
- **The DLQ keeps no payloads in memory**, only where each entry is in the journal. The events of a batch are written with one fsync.
- **Operators work on dead letters** through `AdminService` (`ListDeadLetters`, `GetDeadLetter`, `RetryDeadLetters`, `DeleteDeadLetters`) and [`cronos-admin dead-letters`](../../ADMINISTRATION.md#cronos-admin-command-reference), on the partition's leader only: a follower's copy can lag, and what is removed from it would come back. `cronos_dead_letters` is the number per partition.
- **A retried dead letter is delivered from the queue, not from the log**, where its event is complete for the group and may be pruned. It goes to a consumer of its group that subscribes to its topic, one to a delivery, within the credits, the in-flight cap and the circuit breaker, and is repeated like any other delivery. It is removed when it is acknowledged. If it fails again it stays as it is. If its consumer leaves or its stream fails, it waits for the next one. That it was asked for is kept in memory, and ends with the node's leadership.
- **DLQ entries are encrypted** with the partition's key when encryption at rest is on: a dead-lettered event is stored whole, payload included. Entries written before encryption was switched on are still read. An encrypted entry that cannot be opened, because the key is wrong or missing, stops the partition from starting.
- **A damaged DLQ file loses only the damaged records.** Records that fail their checksum are counted and logged with their file, and the counts are part of the queue's stats (`CorruptRecords`, `UnreadableBytes`). A file that cannot be read at all is an error. Compaction refuses to rewrite a damaged journal so forensic evidence stays intact.
- **DLQ compaction uses crash-safe snapshot segments (header version 2).** Compaction streams live records into a new segment carrying a checksummed snapshot header (`seq`, exact snapshot `size`, CRC32), renames it into place atomically, and removes superseded files oldest-first so interrupted cleanup or partial unlink failures cannot resurrect removed entries. On replicated partitions compaction runs outside `ReplicateMu`/retention locks and only after all expected replicas have durably acknowledged the exact queue version; once the leader compacts at that version, it sets additive `compact_dead_letters` on `SyncConsumerProgress` so caught-up followers compact their own journals outside `ReplicateMu` as well (older followers ignore the field safely). Replication exports omit payloads that are already tombstoned while still sending their tombstones so an interrupted transfer cannot resurrect a delivery on a compacted replica. Downgrade compatibility: version 2 segments use the same per-record framing as version 1, and older binaries skip the 64-byte header; because superseded segments are unlinked oldest-first and cleanup stops on the first error, later tombstones remain readable if downgraded mid-cleanup.
- **A subscription ends when its node stops leading the partition**, with an error that says so, and the consumer reconnects to the node that leads now. The dispatcher of a node that no longer leads delivers nothing.
- **A batch goes out in offset order**, and is acknowledged with the offset after its highest event; the server refuses any other. Up to v0.6.0 a batch could go out in the order the scheduler handed its events over, and a client acknowledged the offset after its last event, so every acknowledgement of an out-of-order batch was refused, its redeliveries' too, and the subscription's credits stayed taken until it reconnected. The client also reports refused acknowledgements to its error hook (`consumer.ack`), and ends a subscription whose ack stream fails, so the reconnect opens both streams again.
- Credit-based flow control and in-flight limits protect memory under slow consumers.
- Publish-side admission (ready-queue / wheel / memory) lives in [partition/backpressure.go](../../../internal/partition/backpressure.go).

## Redrive under backpressure

Delivery is push-first: the scheduler hands ready events to the worker, and the
dispatcher sends them to a subscriber with credits. Anything that path cannot
hand over is redelivered from the WAL.

| Mechanism | Behavior |
|-----------|----------|
| Credits | No credit → the event is held back, counted in `cronos_dispatcher_backpressure_skips_total{reason="no_credits"}`, and its offset is queued for redrive |
| Slow stream | Deliveries for a subscription that is behind with reading are held back beyond 8 MiB, counted with `reason="slow_stream"`, and queued for redrive |
| In-flight cap | Cap hit → same, with `reason="in_flight_cap"` |
| Worker queue | The worker keeps at most 10,000 ready events (64 MiB); the rest are queued for redrive for every group, `reason="worker_capacity"` |
| Disconnect / failed send | Unacked deliveries of that subscriber are queued for redrive to the rest of its group, including those that timed out and were waiting to be sent to it again. A delivery that cannot be sent again goes back to the group the same way; neither counts as an attempt |
| Not replicated yet | An entry beyond the offset the required replicas hold is held back, counted with `reason="not_replicated"`, and queued for redrive. The subscription's own log reader stops at that offset |
| Circuit breaker | Open circuit skips send without burning credits |
| Poison path | After max retries → **DLQ**, and the event is recorded complete for the group so it is not delivered again. An attempt is a delivery the consumer failed, or did not acknowledge in time while still connected |

Each subscription runs `redriveRetained` (`internal/api/subscribe.go`), which reads
the WAL from three sources in priority order:

1. **Queued ranges** — offsets the dispatcher reported as held back
   (`Dispatcher.RequestRedrive`), re-read as soon as an ack returns credits.
2. **Backlog** — records between the group's committed offset and the end of the
   log when the subscription started, read once at the pace credits allow.
3. **Sweep** — 256 records every 500 ms from the group's first incomplete offset,
   as a safety net for anything not explicitly queued.

An ack returns its delivery's credits as soon as the server has read it
(`Dispatcher.ReleaseAckedCredits`), before the completion is recorded: the
record is a durable write, and the consumer's next window is on its way while
the disk syncs. The delivery itself counts as on its way until the completion
is recorded, so its events are not handed out again in between, and the
`AckResponse` is sent only once the write is durable. The acks of every
consumer stream of a partition that arrive during one such write are recorded
together by the next (`GroupManager.CommitDeliveries`).

The dispatcher skips records already completed or in flight for the group, so a
range offered twice is not delivered twice.

### Limits

- Redrive runs inside a subscription stream. A group with no connected
  subscriber makes no progress until one connects.
- Redelivery does not preserve offset order, and duplicates remain possible
  after a crash or ack timeout (at-least-once).
- Completion records are written on the partition leader and sent to its
  followers (see [replication.md](replication.md)); a follower's copy trails
  the leader's.

### Operator guidance

1. Watch `cronos_dispatcher_backpressure_skips_total`: it counts events deferred to
   redrive. Sustained growth means consumers are slower than publishers. With
   the reason `slow_stream`, a consumer does not read what it is sent; the log
   line `has not taken a delivery for ... and is ended` names it.
2. Ensure consumers ack; acks return credits and resume redrive.
3. Scale consumer concurrency or credits (`max_buffer_size`) when a backlog builds.
4. Set `--ack-timeout` above the time a consumer needs for one event. Its
   credits can be more than it handles within the timeout: waiting behind other
   deliveries does not count.

Canonical cross-link: [ARCHITECTURE.md § Known Limitations](../../../ARCHITECTURE.md#known-limitations).

## Debug Pointers

- Delivery stalling: [internal/delivery/worker.go](../../../internal/delivery/worker.go)
- Retry storms: [internal/delivery/retry_queue.go](../../../internal/delivery/retry_queue.go)
- Subscriber instability: [internal/delivery/circuit_breaker.go](../../../internal/delivery/circuit_breaker.go)
- Backpressure skips: [internal/delivery/dispatcher.go](../../../internal/delivery/dispatcher.go) + Prometheus metric above

## Diagrams

### Delivery state machine

```mermaid
stateDiagram-v2
    direction LR

    [*] --> Pending
    Pending --> Queued: assigned to a subscription
    Queued --> Delivered: stream send ok
    Delivered --> Acked: ack success
    Acked --> [*]

    Queued --> Pending: send failed or subscription ended
    Delivered --> Pending: subscription ended
    Delivered --> RetryQueued: nack or ack timeout
    RetryQueued --> Queued: retry_at reached
    RetryQueued --> Pending: subscription ended
    Delivered --> DLQ: nack or ack timeout after max retries
    DLQ --> [*]

    note right of RetryQueued
        The circuit breaker is per-subscription, not
        per-delivery: after the failure threshold it opens
        (gating dispatch via CanTry), lets deliveries
        through again after the open duration, and closes
        on the first success.
    end note
```

### Related diagrams

- [Publish flow](api.md#publish-flow)
