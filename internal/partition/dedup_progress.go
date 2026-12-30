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
//
// A leader records an ID with its publish, and only has to know up to which
// entry that is done (recordedWhileLeading). Without that it would begin again
// where its leadership began, once another node had taken over from it or it had
// been restarted. The same goes for a standalone partition.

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
	// store; nil when that is not known in this process. Set it with
	// Partition.dedupReached.
	reached *dedup.RecoveryPoint
	// mark is an entry that a leader waits to call reached.
	mark *publishMark
	// appended are the entries whose IDs a recovery has read from the log, as
	// those of publishes that may not have been accepted; nil for none. See
	// settleAppended.
	appended *offsetRange

	// saveMu serializes making a point durable. It is taken without mu, which
	// a promotion waits for.
	saveMu sync.Mutex
	saved  dedup.RecoveryPoint
}

// offsetRange is a run of log offsets, both ends included.
type offsetRange struct{ from, to int64 }

// publishMark is an entry of the log of a leader, and the phase in which the
// publishes began that may have appended it or an earlier one.
type publishMark struct {
	point dedup.RecoveryPoint
	phase uint64
}

// dedupReached sets how far the dedup store has the message IDs, nil when that
// is not known. The caller holds dedupProgress.mu.
func (p *Partition) dedupReached(point *dedup.RecoveryPoint) {
	p.dedupProgress.reached = point
	if point == nil {
		p.dedupNext.Store(-1)
	} else {
		p.dedupNext.Store(point.Offset + 1)
	}
}

// replaceLog calls install, which puts a copy of the leader's log in the place of
// this replica's. Nobody reads the log for message IDs meanwhile: part of what
// was read would be of the one log, and part of the other.
func (p *Partition) replaceLog(install func() error) error {
	d := &p.dedupProgress
	d.mu.Lock()
	defer d.mu.Unlock()
	err := install()
	d.mark = nil
	if holds, holdsErr := p.logHolds(d.reached); holdsErr != nil || !holds {
		// The IDs are read again, as those of committed entries.
		d.appended = nil
		p.dedupReached(nil)
	}
	return err
}

// appendedThrough notes that a recovery has stored the IDs of the entries from
// from to to as appended. The caller holds dedupProgress.mu.
func (p *Partition) appendedThrough(from, to int64) {
	if known := p.dedupProgress.appended; known != nil {
		from, to = min(from, known.from), max(to, known.to)
	}
	p.dedupProgress.appended = &offsetRange{from, to}
}

// NoteUnrecordedIDs is called when a publish could not write its message IDs to
// the dedup store, before EndPublish. They are read from the log when it is
// recovered the next time.
func (p *Partition) NoteUnrecordedIDs() { p.idsUnrecorded.Store(true) }

// enterPhase counts a publish as begun in the present phase, which it returns as
// 0 or 1.
func (p *Partition) enterPhase() uint64 {
	for {
		phase := p.publishPhase.Load()
		p.inPhase[phase&1].Add(1)
		// Counted before the phase ended, or else nobody waited for this one.
		if p.publishPhase.Load() == phase {
			return phase & 1
		}
		p.inPhase[phase&1].Add(-1)
	}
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
	if holds, err := p.logHolds(p.dedupProgress.reached); err != nil {
		return 0, err
	} else if holds {
		return p.dedupProgress.reached.Offset + 1, nil
	}
	p.dedupReached(nil)
	durable, err := p.DedupStore.LoadRecoveryPoint()
	if err != nil {
		return 0, fmt.Errorf("load dedup recovery point: %w", err)
	}
	if holds, err := p.logHolds(durable); err != nil {
		return 0, err
	} else if holds {
		if durable.AppendedNext > 0 {
			p.appendedThrough(durable.AppendedNext-1, durable.Offset)
		}
		p.dedupReached(&dedup.RecoveryPoint{Offset: durable.Offset, Term: durable.Term, MessageID: durable.MessageID})
		return durable.Offset + 1, nil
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
	p.dedupProgress.mark = nil
	if appended := p.dedupProgress.appended; appended != nil {
		if appended.to = min(appended.to, offset-1); appended.to < appended.from {
			p.dedupProgress.appended = nil
		}
	}
	reached := p.dedupProgress.reached
	if reached == nil || reached.Offset < offset {
		return
	}
	p.dedupReached(nil)
	if last := p.Wal.GetLastOffset(); last >= 0 && last < offset {
		if event, err := p.Wal.ReadEvent(last); err == nil {
			p.dedupReached(&dedup.RecoveryPoint{Offset: last, Term: event.Term, MessageID: event.MessageId})
		}
	}
}

// saveDedupPoint makes the point that was reached durable.
func (p *Partition) saveDedupPoint() error {
	p.dedupProgress.saveMu.Lock()
	defer p.dedupProgress.saveMu.Unlock()
	p.dedupProgress.mu.Lock()
	reached := p.dedupProgress.reached
	if reached == nil {
		p.dedupProgress.mu.Unlock()
		return nil
	}
	point := *reached
	if appended := p.dedupProgress.appended; appended != nil {
		point.AppendedNext = appended.from + 1
	}
	p.dedupProgress.mu.Unlock()
	if point == p.dedupProgress.saved {
		return nil
	}
	// An ID that is known after a crash belongs to an event that is in the log
	// after it.
	if err := p.Wal.Flush(); err != nil {
		return fmt.Errorf("sync the log before its message IDs: %w", err)
	}
	if err := p.DedupStore.SaveRecoveryPoint(point); err != nil {
		return fmt.Errorf("save dedup recovery point: %w", err)
	}
	p.dedupProgress.saved = point
	return nil
}

// maintainDedup starts what goes on in the background for the dedup store of a
// partition as long as it is open. A replica that only follows is open without
// being started.
func (pm *PartitionManager) maintainDedup(partition *Partition) {
	partition.background.Add(1)
	utils.GoSafe("partition-dedup-follow", func() {
		defer partition.background.Done()
		pm.followDedup(partition)
	})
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

// followDedup keeps up with how far into the log the dedup store has the message
// IDs until the partition closes: it records them for a partition that this node
// follows, and finds out for one that it leads.
func (pm *PartitionManager) followDedup(partition *Partition) {
	saved := time.Now()
	for wait := time.Duration(0); ; {
		select {
		case <-time.After(wait):
		case <-partition.deliveryQuit:
			// The next start continues here. The first call waits for publishes
			// that have ended by now, unless one is stuck.
			err := errors.Join(partition.recordedWhileLeading(), partition.recordedWhileLeading(), partition.saveDedupPoint())
			if err != nil {
				log.Printf("[Partition %d] %v", partition.ID, err)
			}
			return
		}
		wait = dedupFollowInterval
		err := partition.recordedWhileLeading()
		if err == nil {
			err = pm.recordCommittedIDs(partition)
		}
		if err == nil {
			err = pm.settleAppended(partition)
		}
		if err == nil && time.Since(saved) >= dedupSaveInterval {
			err = partition.saveDedupPoint()
			saved = time.Now()
		}
		if err != nil {
			log.Printf("[Partition %d] Recording the message IDs of the log: %v", partition.ID, err)
			wait = dedupFollowPause
		}
	}
}

// recordedWhileLeading moves the point up to which the message IDs are recorded
// along with the log of a partition that this node leads, or that is not
// replicated.
//
// Publishes record their IDs in any order after they have appended. So it takes
// note of the last committed entry and begins a new phase. Once every publish
// that began in the phase before has ended, those that appended up to that entry
// have, and have recorded their IDs.
func (p *Partition) recordedWhileLeading() error {
	d := &p.dedupProgress
	if !d.mu.TryLock() {
		return nil // a recovery, or a copy of the leader's log
	}
	defer d.mu.Unlock()
	if p.replicated && !p.IsLeader() {
		d.mark = nil
		return nil
	}
	last := p.committedThrough()
	if d.reached == nil {
		return nil // not recovered yet
	}
	if d.mark != nil {
		if p.inPhase[d.mark.phase&1].Load() > 0 {
			return nil
		}
		// In this order: a publish says that its IDs are not recorded before
		// it ends.
		if p.idsUnrecorded.Load() {
			return nil
		}
		if d.mark.point.Offset > d.reached.Offset {
			point := d.mark.point
			p.dedupReached(&point)
		}
		d.mark = nil
	}
	if last <= d.reached.Offset {
		return nil
	}
	// The entry comes first, and then the end of the phase: whoever appended it
	// had begun by now.
	event, err := p.Wal.ReadEvent(last)
	if errors.Is(err, storage.ErrEventNotInLog) {
		return nil // removed already; there will be another
	}
	if err != nil {
		return fmt.Errorf("read offset %d: %w", last, err)
	}
	phase := p.publishPhase.Load()
	if p.inPhase[(phase+1)&1].Load() > 0 {
		// Publishes of the phase before this one, whose mark was given up. The
		// next phase would be counted along with them.
		return nil
	}
	p.publishPhase.Store(phase + 1)
	d.mark = &publishMark{point: dedup.RecoveryPoint{Offset: last, Term: event.Term, MessageID: event.MessageId}, phase: phase}
	return nil
}

// committedThrough is the last entry that is known to be in the log for good, -1
// for none: the publishes of those before it are accepted, whatever their
// producers heard of them.
func (p *Partition) committedThrough() int64 {
	last := p.Wal.GetLastOffset()
	if !p.replicated {
		return last
	}
	if p.IsLeader() {
		if leader := p.replQuorum.Load(); leader != nil {
			return min(last, leader.CommittedEnd()-1)
		}
		return -1
	}
	return min(last, p.committedNext.Load()-1)
}

// settleAppended records the IDs that a recovery has read from the log as those
// of accepted publishes, once their entries stay in the log: when this node may
// deliver them, or its leader says that they are committed. A retry finishes a
// publish that is only known to be appended, by its entry in the log. When that
// has been delivered and removed, it takes the publish for one that was never
// kept, and accepts the event a second time.
func (pm *PartitionManager) settleAppended(partition *Partition) error {
	d := &partition.dedupProgress
	kept := func() int64 {
		if partition.replicated && !partition.IsLeader() {
			return partition.committedThrough()
		}
		return partition.DeliverableThrough()
	}
	step := func() (more bool, err error) {
		if !d.mu.TryLock() {
			return false, nil
		}
		defer d.mu.Unlock()
		if d.appended == nil {
			return false, nil
		}
		from := max(d.appended.from, partition.Wal.GetFirstOffset())
		to := min(d.appended.to, kept())
		if from <= to {
			to = min(to, from+logWalkEvents-1)
			events, err := partition.Wal.ReadEventsWithin(from, to, logWalkBytes)
			if err != nil {
				return false, fmt.Errorf("read offsets %d-%d: %w", from, to, err)
			}
			if len(events) > 0 {
				to = events[len(events)-1].Offset
				partition.heldMu.Lock()
				partition.recordAccepted(events)
				partition.heldMu.Unlock()
			}
			from = to + 1
		}
		if d.appended.from = from; from > d.appended.to {
			d.appended = nil
		}
		return d.appended != nil && from <= kept(), nil
	}
	for {
		select {
		case pm.dedupWalks <- struct{}{}:
		case <-partition.deliveryQuit:
			return nil
		}
		more, err := step()
		<-pm.dedupWalks
		if err != nil || !more {
			return err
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
	if !partition.replicated || partition.IsLeader() {
		return false, nil
	}
	through := partition.committedThrough()
	reached := partition.dedupProgress.reached
	if reached != nil && (through < 0 || reached.Offset >= through) {
		return false, nil
	}
	// Also when nothing is known to be committed yet: it says how far the store
	// is, which others ask for (see ReplicaPosition.IDsNext).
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
	partition.dedupReached(&dedup.RecoveryPoint{Offset: last.Offset, Term: last.Term, MessageID: last.MessageId})
	return last.Offset < through, nil
}
