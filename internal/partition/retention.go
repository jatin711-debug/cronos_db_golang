package partition

import (
	"context"
	"errors"
	"fmt"
	"log"
	"math"
	"path/filepath"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/internal/metrics"
	"github.com/jatin711-debug/cronos_db_golang/internal/storage"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

// How a partition gets rid of log entries.
//
// A segment may go when nothing needs any entry in it any more: every entry
// is due, at least one consumer group takes it and every group that does has
// finished it, the change feed has exported it, and its message ID is on disk
// as that of an accepted publish (idsDurable). That holds for a partition with
// one replica and with several.
//
// With several replicas two more things are settled here.
//
// Who decides. The leader does, from its own records. A follower's copy of
// the consumer progress trails the leader's, so a follower deciding for
// itself would keep entries the leader has dropped, and the logs of a
// partition would start at different places for no reason. A follower removes
// what the leader tells it to: every append names the offset the leader's log
// starts at (FollowLogStart). It does that once it has recorded the message IDs
// of those entries.
//
// What may go. Only the oldest segments, so that the log stays one unbroken
// range of offsets. Replicas are compared, caught up and elected by where a
// log ends, which means nothing unless everything before the end is there.
// The price is that one entry that cannot go yet, an event scheduled far
// ahead for instance, keeps every later segment as well.
//
// A replica whose log ends before the leader's begins cannot be sent what it
// is missing. It does not need it either: those entries were finished before
// they were removed. It restarts its log at the leader's start. That is also
// how a replica that lost its disk gets back in.

// PruneWAL is the common safety boundary for background and operator pruning.
// It returns how many segments were removed.
func (p *Partition) PruneWAL(ctx context.Context, opts storage.PruneOptions) (int, error) {
	if !p.holdStores() {
		return 0, nil
	}
	defer p.releaseStores()
	if p.ConsumerGroup == nil || p.Wal == nil {
		return 0, nil
	}
	deleted, err := p.pruneLog(ctx, opts)
	if err != nil || p.DLQ == nil || !p.DLQ.NeedsCompaction() {
		return deleted, err
	}
	// The DLQ owns its journal lock. Do not hold ReplicateMu, pruneMu or
	// lifecycleMu across a scan, rewrite, or sync of the journal.
	if err := ctx.Err(); err != nil {
		return deleted, err
	}
	version := p.DLQ.Version()
	if p.Replicated() && !p.IsLeader() {
		return deleted, nil
	}
	leader := p.replQuorum.Load()
	if p.expectedFollowers > 0 && version != 0 {
		if leader == nil || !leader.DeadLettersReplicatedBy(version, p.expectedFollowers) {
			return deleted, nil
		}
	}
	if err := p.DLQ.CompactIfCurrent(version); err != nil {
		// WAL pruning already completed; do not abort multi-partition compaction
		// or compliance retention sweeps over a DLQ compaction/cleanup error.
		log.Printf("[Partition %d] DLQ compaction failed: %v", p.ID, err)
	} else if leader != nil && p.expectedFollowers > 0 && version != 0 && p.DLQ.Version() == version {
		leader.MarkDeadLettersCompacted(version)
	}
	return deleted, nil
}

// CompactFollowerDLQ compacts a follower's DLQ journal after the leader has
// confirmed every expected replica holds the tombstones through its compaction
// point. Callers must not hold ReplicateMu so incoming WAL appends stay
// unblocked during the rewrite.
func (p *Partition) CompactFollowerDLQ(version uint64) error {
	if !p.holdStores() {
		return nil
	}
	defer p.releaseStores()
	if p.IsLeader() || p.DLQ == nil || !p.DLQ.NeedsCompaction() {
		return nil
	}
	return p.DLQ.CompactIfCurrent(version)
}

func (p *Partition) retryFollowerDLQCleanup() {
	if !p.holdStores() {
		return
	}
	defer p.releaseStores()
	if p.DLQ == nil {
		return
	}
	if err := p.DLQ.RetryCleanup(); err != nil {
		log.Printf("[Partition %d] Follower DLQ cleanup failed: %v", p.ID, err)
	}
}

// pruneLog removes the segments nothing needs any more.
//
// It reads the segments that may go from beginning to end, which takes long,
// and holds none of the partition's locks but pruneMu for it. It used to hold
// ReplicateMu, which every publish to a replicated partition takes, and
// lifecycleMu, which every delivery in lifecycle mode takes.
//
// What it has seen of an event stays true while it reads on. An event that was
// finished, due, or replaced stays that, and what was accepted stays in the
// log, as long as this node leads without a break: another leader can cut the
// log and write other events at the same offsets. (For a group created during
// a pass, see GroupManager.WithRetentionCheck.) So before a segment goes, the
// locks are taken, and the leadership is checked again together with what is
// not a matter of single events.
//
// pruneMu comes before the partition's other locks.
func (p *Partition) pruneLog(ctx context.Context, opts storage.PruneOptions) (int, error) {
	p.pruneMu.Lock()
	defer p.pruneMu.Unlock()
	epoch := p.Epoch()
	if p.eventIndex() != nil {
		if err := p.Wal.Failure(); err != nil {
			return 0, err
		}
		opts.PrefixOnly = true
	}
	if p.replicated {
		if !p.IsLeader() {
			return 0, fmt.Errorf("partition %d is led by another node, which decides what is removed from its log", p.ID)
		}
		opts.PrefixOnly = true
	}
	// The change feed is one more reader that has to be done with an event
	// before it may go. Compaction removes a segment as soon as every consumer
	// group has finished it, which can be minutes after it was written; a sink
	// that was down for that long would otherwise never see those events.
	exported, feeding := p.ChangeFeedPosition()
	// Nothing above the accepted watermark goes: a replicated entry is only
	// known to be the partition's once it is on enough replicas.
	accepted := p.acceptedAndIndexed()
	idsDurable, err := p.idsDurable()
	if err != nil {
		return 0, err
	}
	terminal := func(event *types.Event) bool {
		if p.eventIndex() == nil {
			return p.terminalEvent(event, accepted)
		}
		p.lifecycleMu.RLock()
		defer p.lifecycleMu.RUnlock()
		return p.mayPrune(epoch) == nil && p.terminalEvent(event, accepted)
	}
	if p.eventIndex() != nil || p.TermStartEnabled() {
		opts.Terminal = terminal
	}
	var blocker *types.Event
	var blockerReason string
	var ended error // set once this node may not judge the log any more
	now := time.Now().UnixMilli()
	defer func() {
		if blocker == nil {
			metrics.SetRetentionBlocker(p.ID, -1, "", 0, 0)
			return
		}
		age := float64(0)
		if blocker.CreatedTs > 0 {
			age = float64(now-blocker.CreatedTs) / 1000
		}
		metrics.SetRetentionBlocker(p.ID, blocker.Offset, blockerReason, age, p.closedBytesFrom(blocker.Offset))
	}()

	deleted, err := p.ConsumerGroup.WithRetentionCheck(func(eligible func(*types.Event) bool) (int, error) {
		if err := p.evacuateFuture(ctx, opts, epoch, eligible); err != nil {
			return 0, err
		}
		// A successful standalone evacuation fsynced its new copies. Capture
		// their acceptance before proving that the original segment may go.
		if p.eventIndex() != nil {
			accepted = p.acceptedAndIndexed()
		}
		check := func(event *types.Event) bool {
			// Index lookup can fail the WAL. Observe that failure in this
			// very predicate, before an otherwise-completed segment is removed.
			isTerminal := terminal(event)
			reason := ""
			switch ended = p.mayPrune(epoch); {
			case p.Wal.Failure() != nil:
				reason = "log_failure"
			case ended != nil:
				return false
			case p.expectedFollowers > 0 && !p.deadLettersSafeToPrune():
				reason = "dead_letter_replication"
			case (p.replicated || p.eventIndex() != nil) && event.Offset > accepted:
				reason = "unaccepted"
			case feeding && event.Offset > exported:
				reason = "change_feed"
			case isTerminal:
				// Canceled/superseded records have no consumer obligation.
			case event.ScheduleTs > now:
				reason = "future_schedule"
			case !eligible(event):
				reason = "consumer_completion"
			}
			if reason == "" && event.Offset >= idsDurable {
				reason = "message_ids"
			}
			if reason != "" && (blocker == nil || event.Offset < blocker.Offset) {
				blocker, blockerReason = event, reason
			}
			return reason == ""
		}
		if opts.PrefixOnly && p.pruneWaitsAt >= p.Wal.GetFirstOffset() {
			// The entry that stopped the last attempt is asked first. Without
			// this, a log that cannot be pruned yet is read up to that entry
			// again on every attempt.
			if waiting, err := p.Wal.ReadEvent(p.pruneWaitsAt); err == nil && !check(waiting) {
				return 0, ended
			}
		}
		p.pruneWaitsAt = -1
		opts.Commit = func(last int64, remove func() (bool, error)) (bool, error) {
			defer p.lockForPruning()()
			if err := p.mayPrune(epoch); err != nil {
				return false, err
			}
			if (p.replicated || p.eventIndex() != nil) && last > p.AcceptedThrough() {
				return false, nil
			}
			if p.expectedFollowers > 0 && !p.deadLettersSafeToPrune() {
				return false, nil
			}
			removed, err := remove()
			if removed && err == nil {
				err = p.noteLogStart()
			}
			return removed, err
		}
		return p.Wal.Prune(ctx, opts, func(event *types.Event) bool {
			if check(event) {
				return true
			}
			p.pruneWaitsAt = event.Offset
			return false
		})
	})
	if err == nil {
		err = ended
	}
	if deleted > 0 {
		metrics.AddSegmentsRemoved(p.ID, deleted)
	}
	if err == nil {
		err = p.Wal.Failure()
	}
	return deleted, err
}

// idsDurable returns the offset before which the message IDs of the log are on
// disk as those of accepted publishes, which retention goes by: from an entry
// that is gone, nobody can read its ID again after a crash. It first brings that
// up to the closed segments as far as it can. What was published in the last
// moments, or read from the log by a recovery and not settled yet, is left for
// the next pass.
func (p *Partition) idsDurable() (int64, error) {
	if p.DedupStore == nil {
		return math.MaxInt64, nil
	}
	segments := p.Wal.GetSegments()
	if len(segments) == 0 {
		return 0, nil
	}
	if next := p.idsDurableTo(); next >= segments[len(segments)-1].GetFirstOffset() {
		return next, nil
	}
	// The first call takes note of an entry, the second finds that the publishes
	// before have ended, unless there are some all the time.
	if err := errors.Join(p.recordedWhileLeading(), p.recordedWhileLeading(), p.saveSettledIDs()); err != nil {
		return 0, err
	}
	return p.idsDurableTo(), nil
}

// lockForPruning keeps publishes, mutations, deliveries and requests of another
// leader out while a segment is removed. The caller calls the function it
// returns when it is done.
func (p *Partition) lockForPruning() (unlock func()) {
	replicated := p.Replicated()
	if replicated {
		p.ReplicateMu.Lock()
	}
	gated := p.eventIndex() != nil
	if gated {
		p.lifecycleMu.Lock()
	}
	return func() {
		if gated {
			p.lifecycleMu.Unlock()
		}
		if replicated {
			p.ReplicateMu.Unlock()
		}
	}
}

// mayPrune returns why a pass that began at epoch has to end, or nil. Holding
// ReplicateMu, or lifecycleMu at least for reading in lifecycle mode, the
// answer nil means that no other leader has touched the log or its index since
// the pass began: a node stops leading before it takes what another one sends.
func (p *Partition) mayPrune(epoch int64) error {
	if err := p.Wal.Failure(); err != nil {
		return err
	}
	if p.replicated && (!p.IsLeader() || p.Epoch() != epoch) {
		return fmt.Errorf("the leadership of partition %d changed while its log was being pruned", p.ID)
	}
	return nil
}

// acceptedAndIndexed is AcceptedThrough at a moment when no mutation is between
// its append and its entry in the lifecycle index.
func (p *Partition) acceptedAndIndexed() int64 {
	if p.eventIndex() != nil {
		p.lifecycleMu.RLock()
		defer p.lifecycleMu.RUnlock()
	}
	return p.AcceptedThrough()
}

// noteLogStart makes the lifecycle index and the consumer groups forget what
// was before the start of the log. The caller holds what lockForPruning takes.
func (p *Partition) noteLogStart() error {
	start := p.Wal.GetFirstOffset()
	if index := p.eventIndex(); index != nil {
		if err := index.DropBefore(start); err != nil {
			return p.Wal.Fail(err)
		}
	}
	return p.ConsumerGroup.SetLogStart(p.ID, start)
}

// closedBytesFrom returns the size of the closed log segments from the one
// that holds offset on: what retention has to keep while the entry at offset
// blocks it. The active segment is never removed, so it does not count.
func (p *Partition) closedBytesFrom(offset int64) int64 {
	segments := p.Wal.GetSegments()
	if len(segments) > 0 {
		segments = segments[:len(segments)-1] // the active segment
	}
	var total int64
	for _, seg := range segments {
		if seg.GetLastOffset() >= offset {
			total += seg.GetSize()
		}
	}
	return total
}

func (p *Partition) deadLettersSafeToPrune() bool {
	if p.DLQ == nil {
		return true
	}
	version := p.DLQ.Version()
	if version == 0 {
		return true
	}
	leader := p.replQuorum.Load()
	return leader != nil && leader.DeadLettersReplicated(version)
}

// FollowLogStart brings this replica's log in line with where its leader's
// starts. The caller holds ReplicateMu and has accepted the sender as leader.
//
// Entries below start are removed, whole segments at a time, once their message
// IDs are on disk: until then this replica is the one it can read them from (see
// dropReleased). If this log ends before start, it is emptied and restarted
// there: the entries in between cannot be had any more, and were finished before
// the leader removed them. Either way they count as complete for every consumer
// group from here on, which is what keeps this replica from looking for them if
// it leads next.
func (p *Partition) FollowLogStart(start int64) error { return p.followLogStart(start, false) }

// RestartLogAt empties this replica's log, which ends before start, and restarts
// it there, where the leader's starts. The caller holds ReplicateMu and has
// accepted the sender as leader.
func (p *Partition) RestartLogAt(start int64) error {
	if next := p.Wal.GetNextOffset(); next > start {
		return fmt.Errorf("the log ends at offset %d and cannot restart at %d", next-1, start)
	}
	return p.followLogStart(start, true)
}

func (p *Partition) followLogStart(start int64, restart bool) (followErr error) {
	if p.eventIndex() != nil {
		p.lifecycleMu.Lock()
		defer p.lifecycleMu.Unlock()
		defer func() {
			if followErr != nil {
				p.Wal.Fail(followErr)
			}
		}()
	}
	if start <= 0 || (start <= p.logStartFollowed.Load() && !restart) || p.Wal == nil {
		return nil
	}
	if p.IsLeader() {
		return nil // a leader answers to nobody about its own log
	}
	next := p.Wal.GetNextOffset()
	restart = restart || next < start
	waits := !restart && p.DedupStore != nil && p.idsDurableTo() < start
	if !restart && !p.committedStays && p.agreedEnd() < start {
		// The IDs can be those of entries that only this replica had. The rest of
		// the request shows it, or else the log is restarted.
		waits = true
	}
	switch {
	case restart:
		log.Printf("[Partition %d] This replica's log ends at offset %d and the leader's starts at %d; restarting it there", p.ID, next-1, start)
		if err := p.replaceLog(p.Epoch(), func() error { return p.Wal.ResetTo(start) }); err != nil {
			return err
		}
		p.dropHeld()
	case waits:
		if start <= p.logStartSeen.Load() {
			return nil // all but the dropping is done
		}
	default:
		dropped, err := p.Wal.DropBelow(start)
		if err != nil {
			return err
		}
		if dropped > 0 {
			metrics.AddSegmentsRemoved(p.ID, dropped)
			log.Printf("[Partition %d] Removed %d log segments below offset %d, which the leader has released", p.ID, dropped, start)
		}
	}
	if p.eventIndex() != nil {
		if err := p.eventIndex().DropBefore(p.Wal.GetFirstOffset()); err != nil {
			return err
		}
	}
	if p.ConsumerGroup != nil {
		if err := p.ConsumerGroup.SetLogStart(p.ID, start); err != nil {
			return err
		}
	}
	p.logStartSeen.Store(max(start, p.logStartSeen.Load()))
	if !waits {
		p.logStartFollowed.Store(start)
	}
	return nil
}

// dropReleased removes what the leader has released and this replica kept for
// the message IDs, once these are recorded.
func (p *Partition) dropReleased() error {
	start := p.logStartSeen.Load()
	if start <= p.logStartFollowed.Load() || p.dedupSettled.Load() < start {
		return nil // nothing to do, or not yet
	}
	if p.idsDurableTo() < start {
		if err := p.saveSettledIDs(); err != nil {
			return err
		}
	}
	if !p.ReplicateMu.TryLock() {
		return nil // an append or a copy is at work: the next pass will
	}
	defer p.ReplicateMu.Unlock()
	return p.FollowLogStart(start)
}

// RemoveRetainedSegment lets the policy planner request deletion without ever
// unlinking files behind a live WAL. Unloaded partitions are preserved.
func (pm *PartitionManager) RemoveRetainedSegment(ctx context.Context, path string) (bool, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return false, err
	}
	// Promotion takes ReplicateMu before the manager lock. PruneWAL pins
	// the stores itself so it can run without holding the manager lock.
	for _, p := range pm.ListPartitions() {
		candidate, err := filepath.Abs(filepath.Join(p.DataDir, "segments", filepath.Base(path)))
		if err != nil {
			return false, err
		}
		if candidate != abs {
			continue
		}
		if p.replicated && !p.IsLeader() {
			return false, nil // the leader decides; this replica follows it
		}
		n, err := p.PruneWAL(ctx, storage.PruneOptions{Filename: filepath.Base(path)})
		return n > 0, err
	}
	return false, nil
}
