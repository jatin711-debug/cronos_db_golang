package partition

import (
	"log"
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
