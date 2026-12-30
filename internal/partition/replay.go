package partition

import (
	"context"
	"fmt"
	"log"
	"sync/atomic"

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

// recoverDedupFromWAL is recoverDedup, with the point it got to made durable.
func (pm *PartitionManager) recoverDedupFromWAL(partition *Partition) error {
	if err := pm.recoverDedup(partition); err != nil {
		return err
	}
	if partition.DedupStore == nil {
		return nil
	}
	if err := partition.saveDedupPoint(); err != nil {
		pm.noteRecovery(partition, &partition.dedupErr, err)
		return err
	}
	return nil
}

// recoverDedup reads the log from the point up to which the dedup store has the
// message IDs in it. Without such a point it reads the entire retained log. No
// event count is evidence of durability, especially on a newly promoted
// follower.
//
// A scan of more than was needed is safe: it takes no claim away, leaves the
// ones whose publish was accepted as they are, and skips events whose claim
// has expired.
func (pm *PartitionManager) recoverDedup(partition *Partition) (retErr error) {
	defer func() { pm.noteRecovery(partition, &partition.dedupErr, retErr) }()
	if partition.DedupStore == nil || partition.Wal == nil {
		return nil
	}
	partition.dedupProgress.mu.Lock()
	defer partition.dedupProgress.mu.Unlock()
	// What was published before this, and not recorded, is read now.
	partition.dedupProgress.mark = nil
	partition.idsUnrecorded.Store(false)
	lastOffset := partition.Wal.GetLastOffset()
	startOffset, err := partition.dedupStart()
	if err != nil {
		return err
	}

	minCreatedTS := pm.oldestDedupTS()
	recovered, appended := 0, int64(-1) // and the first that is known only to be appended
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
			if outcome, _ := dedup.DecodeOffset(stored); exists && outcome == dedup.Accepted {
				continue
			}
			if appended < 0 {
				appended = ev.Offset
			}
			if exists && stored == dedup.AppendedAt(ev.Offset) {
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
		// The last event the walk came by. The one at lastOffset may have been
		// pruned.
		if appended >= 0 {
			partition.appendedThrough(appended, last.Offset)
		}
		partition.dedupReached(&dedup.RecoveryPoint{Offset: last.Offset, Term: last.Term, MessageID: last.MessageId})
	}
	if partition.dedupProgress.reached == nil {
		// The log is empty. This names no entry, so it counts for nothing once
		// the log has been replaced (see logHolds).
		partition.dedupReached(&dedup.RecoveryPoint{Offset: lastOffset})
	}
	if recovered > 0 {
		log.Printf("[Partition %d] Dedup recovery: re-seeded %d message IDs from WAL tail (offsets %d-%d)",
			partition.ID, recovered, startOffset, lastOffset)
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
