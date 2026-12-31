package partition

import (
	"errors"
	"fmt"
	"log"
	"math"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/internal/metrics"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"github.com/jatin711-debug/cronos_db_golang/pkg/utils"
)

// The timers of a partition are kept in memory, and by the node that delivers
// its events: the leader, or the only node there is. One that takes that up
// reads the log for the events that are not due yet. Segments whose events are
// all due are passed over; the others take as long to read as they are large,
// seconds for each GiB and more from a slow disk.
//
// It does this beside its other work. Up to v1.0.0-rc.2 a partition took no
// publish and no subscription before its timers were loaded, so a failover
// lasted as long as it took to read the log of every partition that the lost
// node had led. Nothing but the timers needs that. What is published meanwhile
// has later offsets than what is read here and gets its timer when it is
// published. An event that comes due before the walk has reached it is
// delivered then, as late as every event of the partition used to be. If a
// subscription has read it from the log by then, the dispatcher does not
// deliver it a second time.
//
// Events that are due when the walk begins are left where they are. A
// subscription reads what its group has not finished from the log when it
// starts, at the pace its consumers take it (redriveRetained), and nothing is
// delivered without one. Queuing them here as well put the whole undelivered
// backlog in memory at every start, where nothing bounded it: a node with more
// waiting on disk than it has memory did not come back.

// timerBatch is how many events are scheduled in one step. The scheduler's
// clock waits for the length of it.
const timerBatch = 1000

// timerWalk is one walk through the log for its timers.
type timerWalk struct {
	from, through int64
	// now is when the walk began. Events due by then are left in the log.
	now int64
	// resets is the state of the scheduler that the walk is for. It ends when
	// the schedule is cleared, as it is on a demotion and before another walk.
	resets uint64

	begun time.Time
	// failedAt is where in the log the last read failed.
	failedAt             int64
	read, scheduled, due int
}

var (
	errWalkOver    = errors.New("the schedule was cleared")
	errWalkStopped = errors.New("the partition is being stopped")
)

// beginTimerWalk clears the schedule and returns the walk that fills it again.
// It is called before this node delivers any event of the partition or takes
// any publish for it.
func (pm *PartitionManager) beginTimerWalk(partition *Partition) (*timerWalk, error) {
	// Every event in the log is scheduled by the walk, held or not.
	partition.dropHeld()
	// What was scheduled before goes first. It was read from the log as it
	// was then, and the log may have been cut and written again since.
	if err := partition.resetSchedule(); err != nil {
		return nil, err
	}
	begun := time.Now()
	return &timerWalk{
		from:     partition.Wal.GetFirstOffset(),
		through:  partition.Wal.GetLastOffset(),
		now:      begun.UnixMilli(),
		resets:   partition.Scheduler.Resets(),
		begun:    begun,
		failedAt: -1,
	}, nil
}

// step reads one piece of the log and schedules what is in it. done is true at
// the end of the walk.
func (w *timerWalk) step(partition *Partition) (done bool, err error) {
	if w.from > w.through {
		return true, nil
	}
	from, last, more := partition.Wal.TimeSpan(w.from, w.through, w.now+1, math.MaxInt64)
	if !more {
		return true, nil
	}
	to := min(from+logWalkEvents-1, last)
	events, err := partition.Wal.ReadEventsWithin(from, to, logWalkBytes)
	if err != nil {
		if partition.Scheduler.Resets() != w.resets {
			return false, errWalkOver // the log may be another one by now
		}
		return false, fmt.Errorf("read the log at offsets %d-%d for its timers: %w", from, to, err)
	}
	future := make([]*types.Event, 0, timerBatch)
	due := 0
	for _, event := range events {
		if !partition.ActiveEvent(event) {
			continue
		}
		if event.GetScheduleTs() <= w.now {
			due++ // a subscription reads it from the log
			continue
		}
		if future = append(future, event); len(future) == timerBatch {
			if err := w.schedule(partition, future); err != nil {
				return false, err
			}
			future = future[:0]
		}
	}
	if err := w.schedule(partition, future); err != nil {
		return false, err
	}
	w.due += due
	w.read += len(events)
	if len(events) == 0 {
		w.from = to + 1 // removed from the log meanwhile
	} else {
		w.from = events[len(events)-1].Offset + 1
	}
	return false, nil
}

func (w *timerWalk) schedule(partition *Partition, events []*types.Event) error {
	current, err := partition.Scheduler.ScheduleUnlessReset(events, w.resets)
	if !current {
		return errWalkOver
	}
	if err == nil {
		w.scheduled += len(events)
		return nil
	}
	// One that cannot be scheduled does not keep the others from it.
	failed := 0
	for i := range events {
		current, oneErr := partition.Scheduler.ScheduleUnlessReset(events[i:i+1], w.resets)
		if !current {
			return errWalkOver
		}
		if oneErr != nil {
			failed++
			err = oneErr
			continue
		}
		w.scheduled++
	}
	if failed > 0 {
		log.Printf("[Partition %d] The timers of %d events between offsets %d and %d could not be set: %v",
			partition.ID, failed, events[0].Offset, events[len(events)-1].Offset, err)
	}
	return nil
}

func (w *timerWalk) finished(partition *Partition) {
	if w.through < 0 {
		return // an empty log
	}
	log.Printf("[Partition %d] Timers loaded in %v: %d events of the log up to offset %d are not due yet; %d were read, and %d of those are due and left for subscriptions",
		partition.ID, time.Since(w.begun).Round(time.Millisecond), w.scheduled, w.through, w.read, w.due)
}

// replayWALTimers schedules the events of the log that are not due yet and
// returns when that is done. It is how a partition that is closed because it
// could not do so tries again.
func (pm *PartitionManager) replayWALTimers(partition *Partition) (retErr error) {
	defer func() { pm.noteRecovery(partition, &partition.timersErr, retErr) }()
	walk, err := pm.beginTimerWalk(partition)
	if err != nil {
		return err
	}
	for {
		done, err := walk.step(partition)
		if err != nil {
			return err
		}
		if done {
			walk.finished(partition)
			return nil
		}
	}
}

// timerWalkRetries is how often a walk in the background tries to read the same
// piece of the log again: after timerWalkPause, twice as long, and so on.
const (
	timerWalkRetries = 3
	timerWalkPause   = time.Second
)

// loadTimers schedules the events of the log that are not due yet, in the
// background. The caller has marked the partition (see settling), so it is not
// being stopped.
func (pm *PartitionManager) loadTimers(partition *Partition) error {
	walk, err := pm.beginTimerWalk(partition)
	pm.noteRecovery(partition, &partition.timersErr, err)
	if err != nil {
		return err
	}
	partition.setTimerWalk(nil, walk)
	partition.background.Add(1)
	utils.GoSafe("partition-timers", func() {
		defer partition.background.Done()
		defer partition.setTimerWalk(walk, nil)
		switch err := pm.runTimerWalk(partition, walk); {
		case err == nil:
			walk.finished(partition)
			partition.promotions.note(time.Now(), nil)
		case errors.Is(err, errWalkOver), errors.Is(err, errWalkStopped):
		default:
			pm.timersFailed(partition, walk, err)
		}
	})
	return nil
}

// TimersLoading reports whether the log is being read for its timers.
func (p *Partition) TimersLoading() bool {
	p.timersMu.Lock()
	defer p.timersMu.Unlock()
	return p.timers != nil
}

// setTimerWalk replaces the walk that is under way. With ended set, it does so
// only if that is still the one.
func (p *Partition) setTimerWalk(ended, walk *timerWalk) {
	p.timersMu.Lock()
	defer p.timersMu.Unlock()
	if ended != nil && p.timers != ended {
		return
	}
	p.timers = walk
	metrics.SetTimersLoading(p.ID, walk != nil)
}

// runTimerWalk goes through the log. One partition at a time does so, and
// beside those that are being opened or promoted, which do not wait for it: a
// node that takes over many partitions leads them all first. One after the
// other, the first ones are done sooner than if they shared the disk.
func (pm *PartitionManager) runTimerWalk(partition *Partition, walk *timerWalk) error {
	for failures := 0; ; {
		err := pm.walkForTimers(partition, walk)
		if err == nil || errors.Is(err, errWalkOver) || errors.Is(err, errWalkStopped) {
			return err
		}
		if walk.from > walk.failedAt {
			failures, walk.failedAt = 0, walk.from // it got further than the last time
		}
		if failures++; failures > timerWalkRetries {
			return err
		}
		log.Printf("[Partition %d] %v; trying again", partition.ID, err)
		select {
		case <-time.After(pm.timerWalkPause << (failures - 1)):
		case <-partition.deliveryQuit:
			return errWalkStopped
		}
	}
}

// walkForTimers takes the turn and walks until the end or an error.
func (pm *PartitionManager) walkForTimers(partition *Partition, walk *timerWalk) error {
	select {
	case pm.timerWalks <- struct{}{}:
		defer func() { <-pm.timerWalks }()
	case <-partition.deliveryQuit:
		return errWalkStopped
	}
	for {
		select {
		case <-partition.deliveryQuit:
			return errWalkStopped
		default:
		}
		if done, err := walk.step(partition); done || err != nil {
			return err
		}
	}
}

// timersFailed is called when the log could not be read for its timers. Events
// would not be delivered in time: a leader steps down, for a replica that can
// read its log to take over, and a partition without replicas closes. Both are
// tried again (see promotionPacing and recoverAgain).
func (pm *PartitionManager) timersFailed(partition *Partition, walk *timerWalk, err error) {
	pm.lockSettled(partition.ID)
	defer pm.mu.Unlock()
	if pm.partitions[partition.ID] != partition || partition.stopping || partition.Scheduler.Resets() != walk.resets {
		return
	}
	log.Printf("[Partition %d] Its timers could not be loaded: %v", partition.ID, err)
	partition.promotions.note(time.Now(), err)
	if partition.replicated {
		pm.demoteLocked(partition)
	}
	pm.noteRecovery(partition, &partition.timersErr, err)
}
