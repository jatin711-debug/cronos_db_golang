package partition

import (
	"fmt"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/utils"
)

// The first new attempt to recover a partition is made soon, since most often
// one read has failed once. Later ones are made less often: each may read the
// whole log.
const (
	recoveryRetryFirst = time.Second
	recoveryRetryMax   = 30 * time.Second
)

// noteRecovery stores how an attempt at one part of a partition's recovery
// from its log ended, and has a failed one made again.
//
// A partition takes no publish, follows no leader and does not lead as long
// as such an error is held. It used to be held until the node was restarted,
// even if one read had failed once: a standalone partition stayed shut, and a
// replica whose promotion had failed followed no other leader either.
func (pm *PartitionManager) noteRecovery(partition *Partition, part *atomic.Pointer[error], err error) {
	if err == nil {
		part.Store(nil)
		return
	}
	part.Store(&err)
	pm.recoverAgain(partition)
}

// recoverAgain makes new attempts at what a partition could not recover, until
// one succeeds or the partition is stopped. It does not wait for them. What
// has failed the log itself is not tried again.
func (pm *PartitionManager) recoverAgain(partition *Partition) {
	if !partition.recovering.CompareAndSwap(false, true) {
		return
	}
	utils.GoSafe("partition-recovery", func() {
		for wait := recoveryRetryFirst; pm.recoverAfter(partition, wait); wait = min(2*wait, recoveryRetryMax) {
		}
		partition.recovering.Store(false)
		if partition.recoverable() {
			pm.recoverAgain(partition) // failed again since the last look
		}
	})
}

// recoverable reports whether another attempt at the recovery can help.
func (p *Partition) recoverable() bool {
	select {
	case <-p.deliveryQuit:
		return false
	default:
		return p.replayErr.Load() == nil && p.GetReplayError() != nil
	}
}

// recoverAfter waits and makes one attempt. It reports whether another one is
// needed.
func (pm *PartitionManager) recoverAfter(partition *Partition, wait time.Duration) (again bool) {
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-partition.deliveryQuit:
		return false
	}

	// As exclusive as a promotion: no append and no change of leadership.
	partition.ReplicateMu.Lock()
	defer partition.ReplicateMu.Unlock()
	pm.lockSettled(partition.ID)
	if pm.partitions[partition.ID] != partition || partition.stopping {
		pm.mu.Unlock()
		return false
	}
	work := pm.settleLocked(partition.ID)
	pm.mu.Unlock()
	defer pm.settled(partition.ID, work)
	if !partition.recoverable() {
		return false // recovered meanwhile, by a start or a promotion
	}
	defer pm.walkLog()()

	log.Printf("[Partition %d] Recovering from the log again after: %v", partition.ID, partition.GetReplayError())
	if err := pm.recoverMarked(partition); err != nil {
		log.Printf("[Partition %d] Recovery failed again: %v", partition.ID, err)
		return partition.recoverable()
	}
	log.Printf("[Partition %d] Recovered", partition.ID)
	return false
}

func (pm *PartitionManager) recoverMarked(partition *Partition) error {
	if !partition.started {
		return pm.startPartitionInternal(partition)
	}
	if partition.replicated && !partition.IsLeader() {
		// It schedules its log when it is made leader. What a failed
		// promotion left scheduled goes.
		if err := pm.clearSchedule(partition); err != nil {
			return err
		}
	} else if err := pm.replayWALTimers(partition); err != nil {
		return err
	}
	if err := pm.recoverDedupFromWAL(partition); err != nil {
		return err
	}
	return partition.GetReplayError()
}

// clearSchedule is resetSchedule for a replica that does not lead, which has
// nothing to schedule: with it done, its timers are as they should be.
func (pm *PartitionManager) clearSchedule(partition *Partition) error {
	err := partition.resetSchedule()
	pm.noteRecovery(partition, &partition.timersErr, err)
	return err
}

// The second promotion in a row that could not read the log is followed by a
// pause of promotionRetryFirst, and each further one by twice the last pause.
const (
	promotionRetryFirst = 10 * time.Second
	promotionRetryMax   = 5 * time.Minute
)

// promotionPacing spaces out promotions that fail on the log.
//
// A leader walks the whole log for its timers. The recovery that follows a
// failed walk does not: a replica that does not lead has nothing to schedule,
// so it is fit to follow again although the log still cannot be read to its
// end. The cluster asks for the promotion every few seconds as long as this
// node is the committed leader, and with a record that cannot be read each of
// them walked the log up to there. So a promotion counts as a success only once
// the timers are loaded.
type promotionPacing struct {
	mu       sync.Mutex
	failures int
	next     time.Time
	last     error
}

// wait returns an error while it is too early for another attempt.
func (p *promotionPacing) wait(now time.Time) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if left := p.next.Sub(now); left > 0 {
		return fmt.Errorf("%d promotions in a row failed; the next attempt is in %v: %w", p.failures, left.Round(time.Second), p.last)
	}
	return nil
}

// note records how reading the log for a promotion ended. The first failure
// costs no pause: most often one read has failed once.
func (p *promotionPacing) note(now time.Time, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err == nil {
		p.failures, p.next, p.last = 0, time.Time{}, nil
		return
	}
	p.failures++
	p.last = err
	if p.failures < 2 {
		return
	}
	pause := promotionRetryMax
	if doublings := p.failures - 2; doublings < 5 { // 10 s, doubled 5 times, is past the maximum
		pause = promotionRetryFirst << doublings
	}
	p.next = now.Add(pause)
}
