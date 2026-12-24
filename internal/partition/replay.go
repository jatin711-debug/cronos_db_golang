package partition

import (
	"context"
	"errors"
	"fmt"
	"log"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/internal/dedup"
	"github.com/jatin711-debug/cronos_db_golang/internal/lifecycle"
	"github.com/jatin711-debug/cronos_db_golang/internal/logcontrol"
	"github.com/jatin711-debug/cronos_db_golang/internal/storage"
)

// GetReplayError says what this partition could not recover from its log, if
// anything. It then takes no publish, follows no leader and does not lead
// until a later attempt succeeds (see recoverAgain).
func (p *Partition) GetReplayError() error {
	for _, held := range [...]*atomic.Pointer[error]{&p.replayErr, &p.timersErr, &p.dedupErr} {
		if err := held.Load(); err != nil {
			return *err
		}
	}
	return nil
}

// setReplayError stores an error that has failed the log as well. It stays
// until the node is restarted.
func (p *Partition) setReplayError(err error) {
	p.replayErr.Store(&err)
}

// recoverDedupFromWAL replays a byte-bounded suffix after a durable checkpoint.
// Without a matching checkpoint it scans the entire retained log. No event
// count is evidence of durability, especially on a newly promoted follower.
//
// A scan of more than was needed is safe: it takes no claim away, leaves the
// ones whose publish was accepted as they are, and skips events whose claim
// has expired.
func (pm *PartitionManager) recoverDedupFromWAL(partition *Partition) (retErr error) {
	defer func() { pm.noteRecovery(partition, &partition.dedupErr, retErr) }()
	if partition.DedupStore == nil || partition.Wal == nil {
		return nil
	}
	lastOffset := partition.Wal.GetLastOffset()
	if lastOffset < 0 {
		return nil
	}

	startOffset := partition.Wal.GetFirstOffset()
	point, err := partition.DedupStore.LoadRecoveryPoint()
	if err != nil {
		return fmt.Errorf("load dedup recovery point: %w", err)
	}
	if point != nil && point.Offset >= startOffset && point.Offset <= lastOffset {
		event, err := partition.Wal.ReadEvent(point.Offset)
		switch {
		case errors.Is(err, storage.ErrEventNotInLog):
			// Retention removed the segment that held it. A standalone log
			// without lifecycle records is not only pruned from its start, so
			// this offset can be gone while older ones remain. The checkpoint
			// cannot be checked against the log, and does not count.
		case err != nil:
			return fmt.Errorf("validate dedup recovery point: %w", err)
		case event.Term == point.Term && event.MessageId == point.MessageID:
			startOffset = point.Offset + 1
		}
	}

	ttlMs := int64(pm.config.DedupTTLHours) * 60 * 60 * 1000
	minCreatedTS := int64(0)
	if ttlMs > 0 {
		minCreatedTS = time.Now().UnixMilli() - ttlMs
	}

	recovered := 0
	// The next checkpoint is the last event the walk came by. The one at
	// lastOffset may have been pruned.
	var reached *dedup.RecoveryPoint
	for from := startOffset; from <= lastOffset; {
		to := min(from+logWalkEvents-1, lastOffset)
		events, err := partition.Wal.ReadEventsWithin(from, to, logWalkBytes)
		if err != nil {
			return fmt.Errorf("partition %d dedup recovery read %d-%d: %w", partition.ID, from, to, err)
		}
		if len(events) == 0 {
			from = to + 1 // removed from the log meanwhile
			continue
		}
		last := events[len(events)-1]
		from = last.Offset + 1
		reached = &dedup.RecoveryPoint{Offset: last.Offset, Term: last.Term, MessageID: last.MessageId}
		for _, ev := range events {
			if logcontrol.IsTermStart(ev) {
				if err := logcontrol.ValidateTermStart(ev); err != nil {
					return err
				}
				if err := partition.enableTermStart(); err != nil {
					return err
				}
				continue
			}
			if lifecycle.HasReservedMeta(ev) {
				if partition.eventIndex() == nil {
					return fmt.Errorf("lifecycle WAL requires --event-lifecycle")
				}
				// A durable replacement proves the logical publish existed. Seed
				// its ID as accepted if the original was pruned or this is a restore.
				if minCreatedTS == 0 || ev.CreatedTs == 0 || ev.CreatedTs >= minCreatedTS {
					if err := partition.DedupStore.Put(dedup.EventKey(ev), ev.Offset, ev.CreatedTs); err != nil {
						return fmt.Errorf("recover lifecycle dedup: %w", err)
					}
				}
				continue
			}
			mid := ev.GetMessageId()
			if mid == "" {
				continue
			}
			// Skip entries already past the dedup TTL — they carry no dedup value.
			if minCreatedTS > 0 && ev.GetCreatedTs() > 0 && ev.GetCreatedTs() < minCreatedTS {
				continue
			}
			key := dedup.EventKey(ev)
			stored, exists, err := partition.DedupStore.GetOffset(key)
			if err != nil {
				return fmt.Errorf("dedup recovery lookup %q: %w", mid, err)
			}
			if outcome, _ := dedup.DecodeOffset(stored); exists && (outcome == dedup.Accepted || stored == dedup.AppendedAt(ev.Offset)) {
				continue
			}
			// The log holds the event, which does not show that its publish
			// was accepted. Recording where it is lets a retry finish that
			// publish instead of appending the event a second time.
			if err := partition.DedupStore.Put(key, dedup.AppendedAt(ev.Offset), ev.GetCreatedTs()); err != nil {
				return fmt.Errorf("dedup recovery put %q: %w", mid, err)
			}
			recovered++
		}
	}
	if recovered > 0 {
		log.Printf("[Partition %d] Dedup recovery: re-seeded %d message IDs from WAL tail (offsets %d-%d)",
			partition.ID, recovered, startOffset, lastOffset)
	}
	if reached != nil {
		if err := partition.DedupStore.SaveRecoveryPoint(*reached); err != nil {
			return fmt.Errorf("save dedup recovery point: %w", err)
		}
	}
	return nil
}

// logWalkBytes and logWalkEvents bound one read of a walk through the log at
// a start or a promotion: about this many bytes of records, and no more than
// this many events. Such a walk used to read ten thousand events at a time,
// which is megabytes of small events and gigabytes of large ones.
const (
	logWalkBytes  = 16 << 20
	logWalkEvents = 10_000
)

// replayWALTimers walks the log and schedules the events that are not due
// yet, which restores the timers a stopped node lost.
//
// Events that are due already are left where they are. A subscription reads
// what its group has not finished from the log when it starts, at the pace
// its consumers take it (redriveRetained), and nothing is delivered without
// one. Queuing them here as well put the whole undelivered backlog in memory
// at every start, where nothing bounded it: a node with more waiting on disk
// than it has memory did not come back.
func (pm *PartitionManager) replayWALTimers(partition *Partition) (retErr error) {
	defer func() { pm.noteRecovery(partition, &partition.timersErr, retErr) }()
	// Every event in the log is scheduled below, held or not.
	partition.dropHeld()
	// What was scheduled before goes first. It was read from the log as it
	// was then, and the log may have been cut and written again since.
	if err := partition.resetSchedule(); err != nil {
		return err
	}
	lastOffset := partition.Wal.GetLastOffset()
	if lastOffset < 0 {
		return nil // Empty WAL, nothing to replay
	}

	startOffset := partition.Wal.GetFirstOffset()

	now := time.Now().UnixMilli()
	scheduledCount := 0
	maturedCount := 0
	lastScheduled := startOffset - 1

	for batchStart := startOffset; batchStart <= lastOffset; {
		batchEnd := min(batchStart+logWalkEvents-1, lastOffset)

		events, err := partition.Wal.ReadEventsWithin(batchStart, batchEnd, logWalkBytes)
		if err != nil {
			err = fmt.Errorf("WAL replay failed at offsets %d-%d: %w", batchStart, batchEnd, err)
			slog.Warn("WAL replay failed", "partition", partition.ID, "start_offset", batchStart, "end_offset", batchEnd, "error", err)
			return err
		}
		if len(events) == 0 {
			batchStart = batchEnd + 1 // removed from the log meanwhile
			continue
		}
		batchStart = events[len(events)-1].Offset + 1

		for _, event := range events {
			lastScheduled = event.Offset
			if !partition.ActiveEvent(event) {
				continue
			}
			if event.GetScheduleTs() <= now {
				maturedCount++ // a subscription reads it from the log
				continue
			}
			if err := partition.Scheduler.Schedule(event); err != nil {
				slog.Warn("WAL replay scheduler error", "partition", partition.ID, "offset", event.Offset, "error", err)
				continue
			}
			scheduledCount++
		}
	}

	log.Printf("[Partition %d] WAL replay complete: %d future events re-scheduled, %d already due left in the log for subscriptions (offsets %d-%d)",
		partition.ID, scheduledCount, maturedCount, startOffset, lastScheduled)
	return nil
}

// RunCompaction prunes segments whose events have durable completion records
// for every matching group (exported for external callers).
func (p *Partition) RunCompaction() {
	p.runCompaction()
}

// runCompaction uses per-event completion, the same gate as manual retention.
func (p *Partition) runCompaction() {
	if p.replicated && !p.IsLeader() {
		p.retryFollowerDLQCleanup()
		return // a replica follows its leader's log start
	}
	deleted, err := p.PruneWAL(context.Background(), storage.PruneOptions{AllCompleted: true})
	if err != nil {
		log.Printf("[Partition %d] WAL compaction error: %v", p.ID, err)
	} else if deleted > 0 {
		log.Printf("[Partition %d] Compacted %d completed WAL segments", p.ID, deleted)
	}
}
