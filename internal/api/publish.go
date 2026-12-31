package api

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/jatin711-debug/cronos_db_golang/internal/auth"
	"github.com/jatin711-debug/cronos_db_golang/internal/dedup"
	"github.com/jatin711-debug/cronos_db_golang/internal/metrics"
	"github.com/jatin711-debug/cronos_db_golang/internal/partition"
	"github.com/jatin711-debug/cronos_db_golang/internal/storage"
	"github.com/jatin711-debug/cronos_db_golang/internal/tenant"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

var (
	errReplicationUnavailable = errors.New("replication leader is not ready; retry against the partition leader")
	errRecordPublish          = errors.New("record publish completion")
)

func partitionKeyOf(event *types.Event) string {
	if key := event.Meta["partition_key"]; key != "" {
		return key
	}
	return event.GetMessageId()
}

func (h *EventServiceHandler) validatePublishEvent(ctx context.Context, event *types.Event) error {
	switch {
	case event == nil:
		return errors.New("event is nil")
	case event.MessageId == "":
		return errors.New("message_id is required")
	case len(event.MessageId) > 128:
		return errors.New("message_id exceeds 128 characters")
	case len(event.Topic) > 255:
		return errors.New("topic exceeds 255 characters")
	case len(event.Payload) > 4*1024*1024:
		return errors.New("payload exceeds 4MB limit")
	case event.ScheduleTs <= 0:
		return errors.New("schedule_ts is required")
	case len(event.Payload) == 0:
		return errors.New("payload is required")
	}
	if err := h.checkScheduleAhead(event.ScheduleTs); err != nil {
		return err
	}
	return h.checkEventSize(ctx, event)
}

// durableAckEnabled returns true if the event explicitly requests a durable fsync
// before the publish response is returned. This lets clients opt into stronger
// durability guarantees per event without changing the gRPC API.
func durableAckEnabled(e *types.Event) bool {
	if e == nil || e.Meta == nil {
		return false
	}
	return e.Meta["cronos.durable_ack"] == "true"
}

// anyDurableAck returns true if any event in the batch requests a durable fsync.
func anyDurableAck(events []*types.Event) bool {
	for _, e := range events {
		if durableAckEnabled(e) {
			return true
		}
	}
	return false
}

// publishTenant returns the tenant a publish is charged to: the subject of its
// token, or "default" without one.
func publishTenant(ctx context.Context) tenant.ID {
	if claims, ok := auth.ClaimsFromContext(ctx); ok {
		return tenant.ID(claims.Subject)
	}
	return tenant.ID("default")
}

// checkEventSize checks that event fits in a log record as it will be stored:
// with tenant quotas configured, a publish tags its events with their tenant.
func (h *EventServiceHandler) checkEventSize(ctx context.Context, event *types.Event) error {
	size := storage.EventRecordSize(event)
	if h.tenantAccountant != nil && h.tenantAccountant.HasConfiguredLimits() {
		id := string(publishTenant(ctx))
		if old, ok := event.Meta["tenant_id"]; ok {
			size += len(id) - len(old)
		} else {
			size += 2 + len("tenant_id") + 2 + len(id)
		}
	}
	return storage.CheckRecordSize(size)
}

func tagPublishTenant(event *types.Event, id tenant.ID) {
	if event.Meta == nil {
		event.Meta = make(map[string]string, 1)
	}
	event.Meta["tenant_id"] = string(id)
}

type duplicateKind int

const (
	// duplicateAccepted: the earlier publish completed.
	duplicateAccepted duplicateKind = iota
	// duplicateInProgress: another publish holds the ID and has not finished.
	duplicateInProgress
	// duplicateAppended: the earlier publish left its event in the log without
	// being accepted, so this one finishes it.
	duplicateAppended
	// duplicateReleased: the earlier event is no longer in the log. Its record
	// was dropped and this publish now holds the ID as a new one.
	duplicateReleased
)

// classifyDuplicate looks up what became of the earlier publish of event's
// message ID on its topic. For duplicateAppended it returns that publish's
// event as read from the log.
func classifyDuplicate(p *partition.Partition, event *types.Event) (duplicateKind, *types.Event, error) {
	key := dedup.EventKey(event)
	outcome, offset, found, err := p.DedupStore.Outcome(key)
	if err != nil || !found {
		// Not found: the holder released the ID between the claim attempt and
		// this lookup. The caller's retry will claim it.
		return duplicateInProgress, nil, err
	}
	switch outcome {
	case dedup.Accepted:
		return duplicateAccepted, nil, nil
	case dedup.Claimed:
		return duplicateInProgress, nil, nil
	}

	logged, inLog, err := p.LoggedEvent(event.GetTopic(), event.GetMessageId(), offset)
	if err != nil {
		return duplicateInProgress, nil, err
	}
	if inLog {
		return duplicateAppended, logged, nil
	}
	// The log does not hold the earlier event any more, for instance because a
	// newer leader replaced this node's unreplicated tail. That publish cannot
	// complete, so its record must not keep refusing the ID.
	released, err := p.DedupStore.ReleaseIf(key, dedup.AppendedAt(offset))
	if err != nil || !released {
		return duplicateInProgress, nil, err
	}
	taken, err := p.DedupStore.IsDuplicate(key, dedup.ClaimedOffset)
	if err != nil || taken {
		return duplicateInProgress, nil, err
	}
	return duplicateReleased, nil, nil
}

// finishPriorPublishes completes earlier publishes whose events, logged, are
// already in the partition's log. Nothing is appended: the log is replicated
// as far as the last of them, which covers the others because followers hold a
// prefix of it, and the partition then schedules and accepts them.
//
// It waits for the replicas no longer than ctx, the request's. The events stay in
// the log either way.
func (h *EventServiceHandler) finishPriorPublishes(ctx context.Context, p *partition.Partition, logged []*types.Event, durable bool) error {
	// A log that failed cannot say whether those events are durable.
	if err := p.Wal.Failure(); err != nil {
		return err
	}
	last := logged[0]
	for _, event := range logged[1:] {
		if event.Offset > last.Offset {
			last = event
		}
	}
	if h.partitionManager.ReplicationRequired() {
		p.ReplicateMu.Lock()
		leader := p.ReplicationLeader()
		if leader == nil {
			p.ReplicateMu.Unlock()
			return errReplicationUnavailable
		}
		pending, err := leader.StartReplication([]*types.Event{last})
		p.ReplicateMu.Unlock()
		if err == nil {
			err = pending.Wait(ctx)
		}
		if err != nil {
			return fmt.Errorf("replication: %w", err)
		}
	}
	if durable {
		if err := p.Wal.Flush(); err != nil {
			return fmt.Errorf("durable fsync: %w", err)
		}
	}
	return p.AcceptAppended(logged)
}

// acceptEarlierPublishes is called by a publish that has just been replicated
// as required, with the offset of its first event. Whatever the partition
// holds below that offset is therefore replicated too.
func acceptEarlierPublishes(p *partition.Partition, firstOffset int64) {
	if !p.HasUnaccepted() {
		return
	}
	if err := p.AcceptThrough(firstOffset - 1); err != nil {
		slog.Warn("accepting earlier publishes failed", "partition", p.ID, "through", firstOffset-1, "error", err)
	}
}

// rollbackPublish is only for a request that did not reach the log. A
// reservation may cover multiple partitions. Refund just this one's share.
func rollbackPublish(p *partition.Partition, events []*types.Event, claimed bool, reservation *tenant.PublishReservation) {
	if reservation != nil {
		var bytes int64
		for _, event := range events {
			bytes += int64(len(event.Payload))
		}
		reservation.Refund(int64(len(events)), bytes)
	}
	if !claimed {
		return
	}
	for _, event := range events {
		// Only a claim: another replica may have sent the ID meanwhile, as that of
		// an event that was accepted long ago (see partition.recordSentIDs).
		if _, err := p.DedupStore.ReleaseIf(dedup.EventKey(event), dedup.ClaimedOffset); err != nil {
			slog.Warn("rolling back publish claims failed", "partition", p.ID, "message_id", event.GetMessageId(), "count", len(events), "error", err)
			return
		}
	}
}

// appendPublish reports whether the events reached the log even on failure.
// On a leader the WAL append and enqueue must run in offset order. Both
// waits happen after unlocking, so concurrent publishes can share a sync.
//
// The wait for the replicas ends with ctx, the request's: nobody is left to be
// told then, and with a replica that is being filled again publishes would come
// faster than it takes them. The caller holds such events as not accepted, and
// they are finished once the replicas have them.
func (h *EventServiceHandler) appendPublish(ctx context.Context, p *partition.Partition, events []*types.Event) (appended bool, err error) {
	if !h.partitionManager.ReplicationRequired() {
		if err := p.Wal.AppendBatch(events); err != nil {
			return storage.EventsAppended(err), fmt.Errorf("append to WAL: %w", err)
		}
		return true, nil
	}

	p.ReplicateMu.Lock()
	leader := p.ReplicationLeader()
	if leader == nil {
		p.ReplicateMu.Unlock()
		return false, errReplicationUnavailable
	}
	durable, err := p.Wal.AppendBatchDeferred(events)
	if err != nil {
		p.ReplicateMu.Unlock()
		return storage.EventsAppended(err), fmt.Errorf("append to WAL: %w", err)
	}
	pending, replErr := leader.StartReplication(events)
	p.ReplicateMu.Unlock()

	// A deferred append must always finish its local sync, even if the
	// leader was already unable to queue enough replicas.
	if err := durable.Wait(); err != nil {
		return true, fmt.Errorf("append to WAL: %w", err)
	}
	if replErr == nil {
		replErr = pending.Wait(ctx)
	}
	if replErr != nil {
		return true, fmt.Errorf("replication: %w", replErr)
	}
	return true, nil
}

// publishNew finishes the new events for one partition, for either RPC.
// Once appended, failed events stay held at their original offsets so a
// retry can finish them without another charge or another log entry.
func (h *EventServiceHandler) publishNew(ctx context.Context, p *partition.Partition, events []*types.Event, claimed bool, reservation *tenant.PublishReservation) error {
	appended, err := h.appendPublish(ctx, p, events)
	if err != nil && !appended {
		rollbackPublish(p, events, claimed, reservation)
		return err
	}
	if err == nil && anyDurableAck(events) {
		if syncErr := p.Wal.Flush(); syncErr != nil {
			err = fmt.Errorf("durable fsync: %w", syncErr)
		}
	}
	if err == nil {
		acceptEarlierPublishes(p, events[0].Offset)
		if len(events) == 1 {
			err = p.Scheduler.Schedule(events[0])
		} else {
			err = p.Scheduler.ScheduleBatch(events)
		}
		if err != nil {
			err = fmt.Errorf("schedule events: %w", err)
		}
	}
	if err != nil {
		p.HoldUnaccepted(events, claimed)
		return err
	}

	// Already scheduled. A dedup store failure must never enqueue the
	// events for scheduling a second time.
	if claimed {
		if err := recordPublish(p, events); err != nil {
			p.NoteUnrecordedIDs()
			return fmt.Errorf("%w: %w", errRecordPublish, err)
		}
	}
	metrics.AddEventsAccepted(p.ID, len(events))
	return nil
}

func recordPublish(p *partition.Partition, events []*types.Event) error {
	if len(events) == 1 {
		event := events[0]
		return p.DedupStore.Put(dedup.EventKey(event), event.Offset, event.CreatedTs)
	}
	ids := make([]string, len(events))
	offsets := make([]int64, len(events))
	createdTS := make([]int64, len(events))
	for i, event := range events {
		ids[i], offsets[i], createdTS[i] = dedup.EventKey(event), event.Offset, event.CreatedTs
	}
	return p.DedupStore.PutBatch(ids, offsets, createdTS)
}
