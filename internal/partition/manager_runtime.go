package partition

import (
	"fmt"
	"github.com/jatin711-debug/cronos_db_golang/pkg/utils"
	"log"
	"os"
	"sync"
	"time"
)

// startPartitionInternal starts a partition's background workers. The caller
// has marked the partition (see settling) and does not hold pm.mu.
func (pm *PartitionManager) startPartitionInternal(partition *Partition) error {
	if partition.stopping {
		return fmt.Errorf("partition %d is stopping", partition.ID)
	}
	if partition.started {
		return nil
	}
	// Snapshots/checkpoints contain metadata, not the pending timer set. Rebuild
	// from retained WAL records on every start; duplicate delivery is allowed.
	//
	// A partition of a cluster does this when its node is made leader, and
	// not before. Until then it delivers nothing, the log may still change,
	// and a timer holds its event: scheduled on every replica, the events that
	// wait to come due were held in memory once for each of them.
	snapshotMgr := NewSnapshotManager(partition.DataDir, partition.ID)
	if !partition.replicated {
		if err := pm.replayWALTimers(partition); err != nil {
			return err
		}
	} else {
		// Replicated partitions only schedule timers once promoted to leader
		// (which runs replayWALTimers). Clear any pre-crash cold-store entries
		// left on disk so a follower's hydrator never loops over stale or
		// compacted offsets.
		if err := pm.clearSchedule(partition); err != nil {
			return fmt.Errorf("clear stale schedule on replicated start: %w", err)
		}
	}
	// Re-seed the dedup store from the WAL tail. The dedup Pebble store runs with
	// DisableWAL + NoSync for throughput, so claims made just before a crash may be
	// missing; the WAL is the durable record of what was actually accepted.
	if err := pm.recoverDedupFromWAL(partition); err != nil {
		return err
	}
	if err := partition.GetReplayError(); err != nil {
		return err // what was read has failed the log
	}
	partition.started = true

	// Start scheduler
	partition.Scheduler.Start()

	// Start worker
	partition.Worker.Start()

	// Start delivery loop (event-driven): consume scheduler ready signals and
	// immediately hand over batches to the worker.
	partition.background.Add(1)
	utils.GoSafe("partition-delivery-loop", func() {
		defer partition.background.Done()
		for {
			select {
			case <-partition.Scheduler.ReadySignal():
				for {
					readyEvents := partition.Scheduler.GetReadyEvents()
					if len(readyEvents) == 0 {
						break
					}
					partition.Worker.AddReadyEvents(readyEvents)
				}
			case <-partition.deliveryQuit:
				return
			}
		}
	})

	if partition.feed != nil {
		partition.background.Add(1)
		utils.GoSafe("partition-change-feed", func() {
			defer partition.background.Done()
			partition.runChangeFeed()
		})
	}

	// Start compaction loop (every ten minutes unless configured otherwise)
	compactionInterval := pm.config.CompactionInterval
	if compactionInterval <= 0 {
		compactionInterval = 10 * time.Minute
	}
	partition.background.Add(1)
	utils.GoSafe("partition-compaction-loop", func() {
		defer partition.background.Done()
		ticker := time.NewTicker(compactionInterval)
		defer ticker.Stop()

		for {
			select {
			case <-ticker.C:
				if pm.backpressureMgr != nil {
					pm.backpressureMgr.PaceRuntime()
				}
				partition.runCompaction()
			case <-partition.deliveryQuit:
				return
			}
		}
	})

	// Start dedup pruning loop (runs every hour)
	partition.background.Add(1)
	utils.GoSafe("partition-dedup-prune-loop", func() {
		defer partition.background.Done()
		ticker := time.NewTicker(1 * time.Hour)
		defer ticker.Stop()

		for {
			select {
			case <-ticker.C:
				if partition.DedupStore != nil {
					pruned, err := partition.DedupStore.PruneExpired()
					if err != nil {
						log.Printf("[Partition %d] Dedup prune error: %v", partition.ID, err)
					} else if pruned > 0 {
						log.Printf("[Partition %d] Pruned %d expired dedup entries", partition.ID, pruned)
					}
				}
			case <-partition.deliveryQuit:
				return
			}
		}
	})

	// Start periodic snapshot creation (every 5 minutes)
	partition.background.Add(1)
	utils.GoSafe("partition-snapshot-loop", func() {
		defer partition.background.Done()
		snapshotMgr.StartPeriodicSnapshots(partition, 5*time.Minute)
	})

	return nil
}

// StartPartition starts background workers (scheduler, delivery, compaction,
// snapshot) for an existing partition, replaying WAL timers as needed.
func (pm *PartitionManager) StartPartition(partitionID int32) error {
	pm.lockSettled(partitionID)
	partition, exists := pm.partitions[partitionID]
	if !exists {
		pm.mu.Unlock()
		return fmt.Errorf("partition %d not found", partitionID)
	}
	if partition.started && !partition.stopping {
		pm.mu.Unlock()
		return nil
	}
	work := pm.settleLocked(partitionID)
	pm.mu.Unlock()
	defer pm.settled(partitionID, work)

	defer pm.walkLog()()
	return pm.startPartitionInternal(partition)
}

// StopPartition gracefully stops delivery, drains in-flight work, and closes
// durable stores and the WAL for the given partition.
func (pm *PartitionManager) StopPartition(partitionID int32) error {
	partition, err := pm.GetInternalPartition(partitionID)
	if err != nil {
		return err
	}
	return pm.stopPartition(partition)
}

// stopPartition stops a partition's workers and closes its stores. A partition
// is stopped once: closing a store twice panics, and the manager keeps a
// stopped partition listed, so a release and a shutdown can both reach it. A
// second caller waits for the first and gets its result.
func (pm *PartitionManager) stopPartition(partition *Partition) error {
	partition.stopOnce.Do(func() {
		pm.lockSettled(partition.ID)
		partition.stopping = true
		if partition.stopCopies != nil {
			// A copy keeps the stores open and the replication lock taken,
			// for as long as ten minutes, and everything below waits for it.
			// What it has received is kept for the next one.
			partition.stopCopies()
		}
		pm.mu.Unlock()
		// Wait without the manager lock. An admitted publisher may still
		// need it to check ownership or to finish another partition.
		partition.publishers.Wait()
		pm.mu.Lock()
		leader := partition.ReplLeader
		partition.leader.Store(false)
		partition.ReplLeader = nil
		partition.replQuorum.Store(nil)
		pm.mu.Unlock()
		if leader != nil {
			leader.Stop()
		}
		partition.stopErr = closePartition(partition)
	})
	return partition.stopErr
}

func closePartition(partition *Partition) error {

	// Signal delivery goroutines to stop FIRST to avoid circular lock deadlock
	// Delivery goroutines read from deliveryQuit channel - closing it allows them to exit
	partition.deliveryQuitOnce.Do(func() { close(partition.deliveryQuit) })
	partition.background.Wait()

	// Stop scheduler: no new events will be added to the ready queue
	if partition.Scheduler != nil {
		partition.Scheduler.Stop()
	}

	// Stop delivery worker: let it finish processing its remaining queue
	if partition.Worker != nil {
		partition.Worker.Stop()
	}

	// Drain in-flight deliveries: wait for active deliveries to ack or timeout
	if partition.Dispatcher != nil {
		if err := partition.Dispatcher.Drain(30 * time.Second); err != nil {
			log.Printf("[Partition %d] Drain incomplete: %v", partition.ID, err)
		}
		partition.Dispatcher.Close()
	}

	// Wait for a backup that is copying the stores, and keep later ones off them.
	partition.storesMu.Lock()
	partition.storesClosed = true
	partition.storesMu.Unlock()

	// Close the dead-letter queue so its segment writer flushes and releases the
	// data directory before WAL close / temp cleanup.
	if partition.DLQ != nil {
		if err := partition.DLQ.Close(); err != nil {
			log.Printf("[Partition %d] DLQ close failed: %v", partition.ID, err)
		}
	}

	// Close durable stores before the WAL so background goroutines stop
	// touching the data directory. Otherwise snapshot/dedup/offset workers can
	// still be writing when the test's TempDir cleanup runs and we leak files
	// ("directory not empty").
	if partition.DedupStore != nil {
		if err := partition.DedupStore.Close(); err != nil {
			log.Printf("[Partition %d] Dedup store close failed: %v", partition.ID, err)
		}
	}
	if partition.ConsumerGroup != nil {
		if err := partition.ConsumerGroup.Close(); err != nil {
			log.Printf("[Partition %d] Consumer group close failed: %v", partition.ID, err)
		}
	}

	// Flush and close WAL
	if partition.eventIndex() != nil {
		if err := partition.eventIndex().Close(); err != nil {
			return fmt.Errorf("close lifecycle index: %w", err)
		}
	}
	if partition.Wal != nil {
		if err := partition.Wal.Close(); err != nil {
			return fmt.Errorf("close WAL: %w", err)
		}
	}

	return nil
}

// HoldStores pins the partition's durable stores open until ReleaseStores so
// replication handlers and snapshot installs cannot race partition shutdown or
// ReleasePartition. Callers must acquire HoldStores before ReplicateMu.
func (p *Partition) HoldStores() bool { return p.holdStores() }

// ReleaseStores releases a hold acquired via HoldStores.
func (p *Partition) ReleaseStores() { p.releaseStores() }

// holdStores keeps the partition's stores open until releaseStores. It reports
// false, holding nothing, if they are already closed.
func (p *Partition) holdStores() bool {
	p.storesMu.RLock()
	if p.storesClosed {
		p.storesMu.RUnlock()
		return false
	}
	return true
}

func (p *Partition) releaseStores() { p.storesMu.RUnlock() }

// PinPartition keeps a partition loaded on this node whether or not the
// cluster assigns it here. The node's first partition is pinned because the
// public handlers are built on its stores.
func (pm *PartitionManager) PinPartition(partitionID int32) {
	pm.mu.Lock()
	if pm.pinned == nil {
		pm.pinned = make(map[int32]bool)
	}
	pm.pinned[partitionID] = true
	pm.mu.Unlock()
}

// ReleasePartition unloads a partition that this node no longer leads or
// holds a replica of: its timers and delivery stop, its stores are closed and
// the manager forgets it. An idle partition otherwise keeps its memory, its
// file handles and its preallocated log segment for as long as the process
// runs, and its scheduler would go on firing timers for a log this node no
// longer owns.
//
// The partition's directory is removed only if its log is empty. Otherwise
// the files stay on disk, and the partition is reopened from them if it is
// assigned to this node again.
//
// It is a no-op for a partition that is not loaded or is pinned, and an error
// for one that is still leading or has a publish in flight.
func (pm *PartitionManager) ReleasePartition(partitionID int32) error {
	pm.lockSettled(partitionID)
	partition, exists := pm.partitions[partitionID]
	if !exists || pm.pinned[partitionID] {
		pm.mu.Unlock()
		return nil
	}
	if partition.IsLeader() || partition.ReplLeader != nil || partition.publishing.Load() > 0 {
		pm.mu.Unlock()
		return fmt.Errorf("partition %d is still in use", partitionID)
	}
	delete(pm.partitions, partitionID)
	if pm.releasing == nil {
		pm.releasing = make(map[int32]bool)
	}
	pm.releasing[partitionID] = true
	pm.mu.Unlock()

	err := pm.stopPartition(partition)
	empty := partition.Wal != nil && partition.Wal.GetLastOffset() < 0
	if err == nil && empty {
		err = os.RemoveAll(partition.DataDir)
	}

	pm.mu.Lock()
	delete(pm.releasing, partitionID)
	pm.mu.Unlock()
	if err != nil {
		return fmt.Errorf("release partition %d: %w", partitionID, err)
	}
	log.Printf("[PARTITION] Partition %d released: this node no longer holds it (data removed=%v)", partitionID, empty)
	return nil
}

// StopAllPartitions stops all active partitions concurrently and gracefully.
func (pm *PartitionManager) StopAllPartitions() error {
	partitions := pm.settledPartitions()

	var wg sync.WaitGroup
	errCh := make(chan error, len(partitions))

	for _, p := range partitions {
		wg.Add(1)
		go func(partitionID int32) {
			defer wg.Done()
			if err := pm.StopPartition(partitionID); err != nil {
				errCh <- fmt.Errorf("partition %d: %w", partitionID, err)
			}
		}(p.ID)
	}

	wg.Wait()
	close(errCh)

	var errs []error
	for err := range errCh {
		errs = append(errs, err)
	}

	if len(errs) > 0 {
		return fmt.Errorf("failed to stop %d partitions: %v", len(errs), errs[0])
	}
	return nil
}

// Close stops all partitions and shuts down the global fsync coalescer.
// It should be called once during application shutdown after all partitions
// have been drained.
func (pm *PartitionManager) Close() error {
	pm.mu.Lock()
	pm.closing = true // no partition is copied from its leader any more
	pm.mu.Unlock()
	var errs []error
	if err := pm.StopAllPartitions(); err != nil {
		errs = append(errs, err)
	}
	pm.peers.Close()
	if pm.fsyncCoalescer != nil {
		pm.fsyncCoalescer.Close()
		pm.fsyncCoalescer = nil
	}
	if len(errs) > 0 {
		return fmt.Errorf("partition manager close: %v", errs[0])
	}
	return nil
}
