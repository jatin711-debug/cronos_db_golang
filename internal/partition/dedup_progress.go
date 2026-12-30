package partition

import (
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/internal/dedup"
	"github.com/jatin711-debug/cronos_db_golang/internal/logcontrol"
	"github.com/jatin711-debug/cronos_db_golang/internal/storage"
	"github.com/jatin711-debug/cronos_db_golang/pkg/utils"
)

// A leader has to know the message IDs in its log before it takes a publish, or
// it would accept one a second time. A follower does not record them as it
// appends. Up to v1.0.0-rc.2 a node that was made leader read the log for them
// from where it had last started or led, which after weeks of following is all
// of it: seconds for each million events, and the partition took no publish
// until it was done.
//
// A follower now records them behind the log, in the background, so that what
// is left to read when it is made leader is what came in during the last
// moments. It records the IDs of committed entries only, which the leader tells
// it of (committed_end). Such an entry is in the log of every later leader, so
// its publish is accepted, whatever its producer heard of it. IDs of the
// entries after that are recorded by the promotion, which reads them all
// (recoverDedup), as those of publishes that may not be.

const (
	// dedupFollowInterval is how often a follower looks for committed entries
	// whose message IDs are not recorded.
	dedupFollowInterval = 2 * time.Second
	// dedupSaveInterval is how often the point it has got to is made durable,
	// which flushes the dedup store. A crash costs the reading since then.
	dedupSaveInterval = time.Minute
	// dedupFollowPause is how long a follower waits after it could not read its
	// log or write its dedup store. A promotion does not depend on it.
	dedupFollowPause = 30 * time.Second
	// dedupFollowBatch is how many IDs are written to the dedup store at once.
	dedupFollowBatch = 1000
)

// dedupProgress says how far into the log the dedup store has the message IDs.
type dedupProgress struct {
	// mu is held while the log is read for message IDs, and while it is cut or
	// replaced. It comes after ReplicateMu and the mark of the partition (see
	// settling).
	mu sync.Mutex
	// reached is the last entry whose ID, with those before it, is in the
	// store; nil when that is not known in this process.
	reached *dedup.RecoveryPoint

	// saveMu serializes making a point durable. It is taken without mu, which
	// a promotion waits for.
	saveMu sync.Mutex
	saved  dedup.RecoveryPoint
}

// NoteCommitted records what the leader of the partition says is committed: the
// entries before committedEnd. through is the last entry of this replica's log
// that is known to be the leader's as well.
func (p *Partition) NoteCommitted(committedEnd, through int64) {
	next := min(committedEnd, through+1)
	for {
		known := p.committedNext.Load()
		if next <= known || p.committedNext.CompareAndSwap(known, next) {
			return
		}
	}
}

// oldestDedupTS returns the creation time before which a message ID has
// expired, 0 when they do not.
func (pm *PartitionManager) oldestDedupTS() int64 {
	if pm.config.DedupTTLHours <= 0 {
		return 0
	}
	return time.Now().Add(-time.Duration(pm.config.DedupTTLHours) * time.Hour).UnixMilli()
}

// dedupStart returns the first offset of the log whose message ID may not be in
// the dedup store. The caller holds dedupProgress.mu.
func (p *Partition) dedupStart() (int64, error) {
	if holds, err := p.logHolds(p.dedupProgress.reached); holds || err != nil {
		return p.dedupProgress.reached.Offset + 1, err
	}
	durable, err := p.DedupStore.LoadRecoveryPoint()
	if err != nil {
		return 0, fmt.Errorf("load dedup recovery point: %w", err)
	}
	if holds, err := p.logHolds(durable); holds || err != nil {
		return durable.Offset + 1, err
	}
	return p.Wal.GetFirstOffset(), nil
}

// logHolds reports whether the entry that point names is in the log. If it is,
// so are the entries that were before it.
func (p *Partition) logHolds(point *dedup.RecoveryPoint) (bool, error) {
	if point == nil || point.Offset < p.Wal.GetFirstOffset() || point.Offset > p.Wal.GetLastOffset() {
		return false, nil
	}
	event, err := p.Wal.ReadEvent(point.Offset)
	if errors.Is(err, storage.ErrEventNotInLog) {
		// Retention removed the segment that held it. A standalone log
		// without lifecycle records is not only pruned from its start, so
		// this offset can be gone while older ones remain. The point cannot
		// be checked against the log, and does not count.
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("validate dedup recovery point: %w", err)
	}
	return event.Term == point.Term && event.MessageId == point.MessageID, nil
}

// dedupLogCut is called when the log was cut at offset, with dedupProgress.mu
// held. The IDs of the entries that stay are in the store as before.
func (p *Partition) dedupLogCut(offset int64) {
	for {
		known := p.committedNext.Load()
		if known <= offset || p.committedNext.CompareAndSwap(known, offset) {
			break
		}
	}
	reached := p.dedupProgress.reached
	if reached == nil || reached.Offset < offset {
		return
	}
	p.dedupProgress.reached = nil
	if last := p.Wal.GetLastOffset(); last >= 0 && last < offset {
		if event, err := p.Wal.ReadEvent(last); err == nil {
			p.dedupProgress.reached = &dedup.RecoveryPoint{Offset: last, Term: event.Term, MessageID: event.MessageId}
		}
	}
}

// saveDedupPoint makes the point that was reached durable.
func (p *Partition) saveDedupPoint() error {
	p.dedupProgress.saveMu.Lock()
	defer p.dedupProgress.saveMu.Unlock()
	p.dedupProgress.mu.Lock()
	reached := p.dedupProgress.reached
	p.dedupProgress.mu.Unlock()
	if reached == nil || *reached == p.dedupProgress.saved {
		return nil
	}
	if err := p.DedupStore.SaveRecoveryPoint(*reached); err != nil {
		return fmt.Errorf("save dedup recovery point: %w", err)
	}
	p.dedupProgress.saved = *reached
	return nil
}

// maintainDedup starts what goes on in the background for the dedup store of a
// partition as long as it is open. A replica that only follows is open without
// being started.
func (pm *PartitionManager) maintainDedup(partition *Partition) {
	if partition.replicated {
		partition.background.Add(1)
		utils.GoSafe("partition-dedup-follow", func() {
			defer partition.background.Done()
			pm.followDedup(partition)
		})
	}
	partition.background.Add(1)
	utils.GoSafe("partition-dedup-prune-loop", func() {
		defer partition.background.Done()
		ticker := time.NewTicker(time.Hour)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				pruned, err := partition.DedupStore.PruneExpired()
				if err != nil {
					log.Printf("[Partition %d] Dedup prune error: %v", partition.ID, err)
				} else if pruned > 0 {
					log.Printf("[Partition %d] Pruned %d expired dedup entries", partition.ID, pruned)
				}
			case <-partition.deliveryQuit:
				return
			}
		}
	})
}

// followDedup records the message IDs of a partition that this node follows,
// until the partition is stopped. One partition at a time does so.
func (pm *PartitionManager) followDedup(partition *Partition) {
	saved := time.Now()
	for wait := dedupFollowInterval; ; {
		select {
		case <-time.After(wait):
		case <-partition.deliveryQuit:
			// The next start continues here.
			if err := partition.saveDedupPoint(); err != nil {
				log.Printf("[Partition %d] %v", partition.ID, err)
			}
			return
		}
		wait = dedupFollowInterval
		err := pm.recordCommittedIDs(partition)
		if err == nil && time.Since(saved) >= dedupSaveInterval {
			err = partition.saveDedupPoint()
			saved = time.Now()
		}
		if err != nil {
			log.Printf("[Partition %d] Recording the message IDs of the log it follows: %v", partition.ID, err)
			wait = dedupFollowPause
		}
	}
}

// recordCommittedIDs brings the dedup store up to the last committed entry.
func (pm *PartitionManager) recordCommittedIDs(partition *Partition) error {
	for {
		select {
		case pm.dedupWalks <- struct{}{}:
		case <-partition.deliveryQuit:
			return nil
		}
		more, err := pm.recordCommittedChunk(partition)
		<-pm.dedupWalks
		if err != nil || !more {
			return err
		}
	}
}

// recordCommittedChunk reads one piece of the log. more is false when there are
// no further committed entries, or this node leads: a leader records an ID when
// it takes the publish.
func (pm *PartitionManager) recordCommittedChunk(partition *Partition) (more bool, err error) {
	// A promotion takes mu before the node leads, so it does not begin to lead
	// during this.
	if !partition.dedupProgress.mu.TryLock() {
		return false, nil // a promotion, or a copy of the leader's log
	}
	defer partition.dedupProgress.mu.Unlock()
	through := min(partition.committedNext.Load()-1, partition.Wal.GetLastOffset())
	if reached := partition.dedupProgress.reached; partition.IsLeader() || through < 0 || (reached != nil && reached.Offset >= through) {
		return false, nil
	}
	from, err := partition.dedupStart()
	if err != nil || from > through {
		return false, err
	}
	to := min(from+logWalkEvents-1, through)
	events, err := partition.Wal.ReadEventsWithin(from, to, logWalkBytes)
	if err != nil {
		return false, fmt.Errorf("read offsets %d-%d: %w", from, to, err)
	}
	if len(events) == 0 {
		return false, nil // removed from the log meanwhile; the next pass begins at its start
	}

	oldest := pm.oldestDedupTS()
	keys := make([]string, 0, dedupFollowBatch)
	offsets, created := make([]int64, 0, dedupFollowBatch), make([]int64, 0, dedupFollowBatch)
	for i, event := range events {
		expired := oldest > 0 && event.GetCreatedTs() > 0 && event.GetCreatedTs() < oldest
		if event.GetMessageId() != "" && !expired && !logcontrol.IsTermStart(event) {
			keys = append(keys, dedup.EventKey(event))
			offsets, created = append(offsets, event.Offset), append(created, event.GetCreatedTs())
		}
		if len(keys) == dedupFollowBatch || (i == len(events)-1 && len(keys) > 0) {
			if err := partition.DedupStore.PutBatch(keys, offsets, created); err != nil {
				return false, fmt.Errorf("record the IDs of offsets %d-%d: %w", offsets[0], event.Offset, err)
			}
			keys, offsets, created = keys[:0], offsets[:0], created[:0]
		}
	}
	last := events[len(events)-1]
	partition.dedupProgress.reached = &dedup.RecoveryPoint{Offset: last.Offset, Term: last.Term, MessageID: last.MessageId}
	return last.Offset < through, nil
}
