package partition

import "fmt"

// Opening a partition reads its log, starting it does so again for its timers
// and its message IDs, and so does making this node its leader. That takes as
// long as the log is long. It used to be done with the manager lock held, which
// every publish and every lookup of any partition takes: a node that took up
// one partition with a long log answered for none of the others until it had.
//
// A partition such work is done on is marked instead, and the manager lock is
// held only to set the mark and to clear it. Whoever asks for that partition by
// its ID waits until the mark is gone (lockSettled, rLockSettled), so the work
// is as exclusive for that partition as it was. The open partitions go on.
//
// A partition is listed once it is open, so ListPartitions leaves out one that
// is being opened. What must not miss any uses settledPartitions.
//
// The mark comes after ReplicateMu in the order of locks, and before pm.mu: a
// request that holds a partition's ReplicateMu may wait for its mark, and the
// work done under the mark must not wait for ReplicateMu.

// settling is the mark of a partition that is being opened, started or
// promoted.
type settling struct {
	// done is closed when the mark is gone.
	done chan struct{}
	// partition is the one being opened, once it is created.
	partition *Partition
	// err is why the partition could not be opened. Those who waited for it
	// get it too, instead of each trying the same again. It is set before done
	// is closed.
	err error
}

// maxLogWalks is how many partitions are opened, started or promoted at the
// same time. Each reads its log in pieces of logWalkBytes and more memory goes
// to the events in them, so doing it for all partitions at once, as requests
// for them arrive after a start, can take more than the node has. Two let the
// others go on while one has a long log.
const maxLogWalks = 2

// settleLocked marks a partition. The caller holds pm.mu, has made sure that
// it is not marked, and must call settled.
func (pm *PartitionManager) settleLocked(partitionID int32) *settling {
	work := &settling{done: make(chan struct{})}
	pm.settling[partitionID] = work
	return work
}

// settled removes the mark, and lists the partition if it was being opened.
func (pm *PartitionManager) settled(partitionID int32, work *settling) {
	pm.mu.Lock()
	if work.partition != nil {
		pm.partitions[partitionID] = work.partition
	}
	delete(pm.settling, partitionID)
	pm.mu.Unlock()
	close(work.done)
}

// lockSettled takes the manager lock at a moment when the partition is not
// marked. It may be called with the partition's ReplicateMu held.
func (pm *PartitionManager) lockSettled(partitionID int32) {
	for {
		pm.mu.Lock()
		work := pm.settling[partitionID]
		if work == nil {
			return
		}
		pm.mu.Unlock()
		<-work.done
	}
}

// rLockSettled is lockSettled for reading.
func (pm *PartitionManager) rLockSettled(partitionID int32) {
	for {
		pm.mu.RLock()
		work := pm.settling[partitionID]
		if work == nil {
			return
		}
		pm.mu.RUnlock()
		<-work.done
	}
}

// lockAllSettled takes the manager lock at a moment when no partition is
// marked.
func (pm *PartitionManager) lockAllSettled() {
	for {
		pm.mu.Lock()
		var work *settling
		for _, work = range pm.settling {
			break
		}
		if work == nil {
			return
		}
		pm.mu.Unlock()
		<-work.done
	}
}

// settledPartitions returns every local partition, with the ones that were
// being opened when it was called.
func (pm *PartitionManager) settledPartitions() []*Partition {
	pm.lockAllSettled()
	defer pm.mu.Unlock()
	partitions := make([]*Partition, 0, len(pm.partitions))
	for _, partition := range pm.partitions {
		partitions = append(partitions, partition)
	}
	return partitions
}

// walkLog waits for one of the maxLogWalks turns. The caller calls the function
// it returns when it is done.
func (pm *PartitionManager) walkLog() (done func()) {
	pm.logWalks <- struct{}{}
	return func() { <-pm.logWalks }
}

// openPartition returns the partition with that ID. If this node does not have
// it open, it is created and, with start set, started. opened is true for the
// caller that did so. Callers that come meanwhile wait and get the partition,
// or the error.
//
// A partition that was created but failed to start stays with the manager, and
// GetReplayError says what was wrong with its log.
func (pm *PartitionManager) openPartition(partitionID int32, topic string, start bool) (partition *Partition, opened bool, err error) {
	pm.mu.RLock()
	partition, exists := pm.partitions[partitionID]
	work := pm.settling[partitionID]
	pm.mu.RUnlock()
	if exists && work == nil {
		return partition, false, nil
	}

	pm.mu.Lock()
	for work = pm.settling[partitionID]; work != nil; work = pm.settling[partitionID] {
		pm.mu.Unlock()
		<-work.done
		if work.err != nil {
			return nil, false, work.err
		}
		pm.mu.Lock()
	}
	if partition, exists := pm.partitions[partitionID]; exists {
		pm.mu.Unlock()
		return partition, false, nil
	}
	// Its previous instance still holds the files until it has finished closing.
	if pm.releasing[partitionID] {
		pm.mu.Unlock()
		return nil, false, fmt.Errorf("partition %d is being released; retry", partitionID)
	}
	work = pm.settleLocked(partitionID)
	pm.mu.Unlock()
	defer func() {
		work.err = err
		pm.settled(partitionID, work)
	}()

	defer pm.walkLog()()
	if err := pm.createPartition(work, partitionID, topic); err != nil {
		if start {
			err = fmt.Errorf("auto-create partition: %w", err)
		}
		return nil, false, err
	}
	if start {
		if err := pm.startPartitionInternal(work.partition); err != nil {
			return nil, false, fmt.Errorf("start partition %d: %w", partitionID, err)
		}
	}
	return work.partition, true, nil
}
