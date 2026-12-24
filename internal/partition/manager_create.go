package partition

import (
	"context"
	"errors"
	"fmt"
	"github.com/jatin711-debug/cronos_db_golang/internal/config"
	"github.com/jatin711-debug/cronos_db_golang/internal/consumer"
	"github.com/jatin711-debug/cronos_db_golang/internal/dedup"
	"github.com/jatin711-debug/cronos_db_golang/internal/delivery"
	"github.com/jatin711-debug/cronos_db_golang/internal/lifecycle"
	"github.com/jatin711-debug/cronos_db_golang/internal/logcontrol"
	"github.com/jatin711-debug/cronos_db_golang/internal/scheduler"
	"github.com/jatin711-debug/cronos_db_golang/internal/storage"
	"github.com/jatin711-debug/cronos_db_golang/internal/tenant"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"log"
	"os"
	"path/filepath"
	"time"
)

// createPartitionLocked creates a new partition (assumes lock is held)
func (pm *PartitionManager) createPartitionLocked(partitionID int32, topic string) (createErr error) {
	termMarker := filepath.Join(pm.config.DataDir, "partitions", fmt.Sprint(partitionID), logcontrol.TermStartMarker)
	termMode := false
	if data, err := os.ReadFile(termMarker); err == nil {
		if string(data) != "1\n" {
			return fmt.Errorf("partition %d has an unsupported term-start format", partitionID)
		}
		termMode = true
	} else if !os.IsNotExist(err) {
		return err
	}
	if pm.config.EventLifecycle && ((!pm.config.ClusterEnabled && pm.config.ReplicationFactor != 1) || (pm.config.ClusterEnabled && pm.config.ReplicationFactor < 2) || pm.changeFeed != nil || pm.config.ExperimentalFeatures) {
		return fmt.Errorf("event-lifecycle requires standalone RF=1 or a replicated cluster, without a change feed or experimental features")
	}
	marker := filepath.Join(pm.config.DataDir, "partitions", fmt.Sprint(partitionID), lifecycle.Marker)
	lifecycleData := false
	if format, err := os.ReadFile(marker); err == nil {
		// In a cluster a partition is put into lifecycle mode when it comes to
		// require the format (EnableReplicatedLifecycle), not by the flag.
		if !pm.config.EventLifecycle && !pm.config.ClusterEnabled {
			return fmt.Errorf("partition %d contains lifecycle data; --event-lifecycle is required", partitionID)
		}
		if string(format) != "1\n" {
			return fmt.Errorf("partition %d has an unsupported lifecycle format", partitionID)
		}
		if err := pm.replicatedLifecycleAllowed(); pm.config.ClusterEnabled && err != nil {
			return fmt.Errorf("partition %d contains lifecycle data: %w", partitionID, err)
		}
		lifecycleData = true
	} else if !os.IsNotExist(err) {
		return err
	}
	// Its previous instance still holds the files until it has finished closing.
	if pm.releasing[partitionID] {
		return fmt.Errorf("partition %d is being released; retry", partitionID)
	}
	// Check if partition already exists
	if _, exists := pm.partitions[partitionID]; exists {
		return fmt.Errorf("partition %d already exists", partitionID)
	}

	// Create data directory
	dataDir := fmt.Sprintf("%s/partitions/%d", pm.config.DataDir, partitionID)

	// A crash while a snapshot was sent to another node leaves what was sent.
	// None is being sent now: that holds the partition's stores open, and the
	// partition is not opened again before they are closed.
	if err := os.RemoveAll(filepath.Join(dataDir, storage.ServedSnapshotDir)); err != nil {
		log.Printf("[PARTITION] Partition %d: could not remove what an earlier snapshot transfer left: %v", partitionID, err)
	}

	// Create WAL
	segmentSize := pm.config.SegmentSizeBytes
	if segmentSize <= 0 {
		segmentSize = config.DefaultSegmentSizeBytes
	}
	indexInterval := pm.config.IndexInterval
	if indexInterval <= 0 {
		indexInterval = config.DefaultIndexInterval
	}
	walConfig := &storage.WALConfig{
		SegmentSizeBytes: segmentSize,
		IndexInterval:    indexInterval,
		FsyncMode:        pm.config.FsyncMode,
		FlushIntervalMS:  pm.config.FlushIntervalMS,
	}
	var cipher *storage.SegmentCipher
	if pm.config.EncryptionEnabled && pm.config.EncryptionKeyFile != "" {
		key, err := storage.LoadMasterKey(pm.config.EncryptionKeyFile)
		if err != nil {
			return fmt.Errorf("load encryption key: %w", err)
		}
		cipher, err = storage.NewSegmentCipher(key, partitionID)
		if err != nil {
			return fmt.Errorf("create cipher: %w", err)
		}
	}
	wal, err := storage.NewWALWithCoalescer(dataDir, partitionID, walConfig, cipher, pm.fsyncCoalescer)
	if err != nil {
		return fmt.Errorf("create WAL: %w", err)
	}
	var eventIndex *lifecycle.Index
	if (pm.config.EventLifecycle && !pm.config.ClusterEnabled) || lifecycleData {
		eventIndex, err = lifecycle.Open(dataDir, pm.pebbleMem)
		if err != nil {
			wal.Close()
			return fmt.Errorf("open lifecycle index: %w", err)
		}
		if err = eventIndex.Rebuild(context.Background(), wal); err != nil {
			eventIndex.Close()
			wal.Close()
			return fmt.Errorf("rebuild lifecycle index: %w", err)
		}
	}
	// Clean up WAL on any subsequent failure
	defer func() {
		if createErr != nil {
			if eventIndex != nil {
				eventIndex.Close()
			}
			wal.Close()
		}
	}()

	// Create scheduler with two-tier cold store support
	hotWindowMinutes := pm.config.HotWindowMinutes
	sched, err := scheduler.NewScheduler(dataDir, partitionID, int32(pm.config.TickMS), int32(pm.config.WheelSize), hotWindowMinutes, wal, pm.pebbleMem)
	if err != nil {
		return fmt.Errorf("create scheduler: %w", err)
	}
	defer func() {
		if createErr != nil {
			sched.Stop()
		}
	}()
	if err := sched.SetMemoryBudget(pm.schedulerBudget, pm.config.PartitionCount, pm.pebbleMem); err != nil {
		return fmt.Errorf("configure scheduler budget: %w", err)
	}
	// Configure adaptive hydrator intervals if specified
	if pm.config.HydratorMinIntervalMs > 0 || pm.config.HydratorMaxIntervalMs > 0 {
		sched.SetHydratorIntervals(pm.config.HydratorMinIntervalMs, pm.config.HydratorMaxIntervalMs)
	}

	// Create dedup store with bloom filter for high performance
	// Expected items per partition with 1% false positive rate
	// Uses ~10MB memory per partition for bloom filter (at 10M items)
	dedupStore, err := dedup.NewBloomPebbleStore(dataDir, partitionID, int32(pm.config.DedupTTLHours), pm.config.BloomCapacity, 0.01, pm.pebbleMem)
	if err != nil {
		return fmt.Errorf("create dedup store: %w", err)
	}
	dedupManager := dedup.NewManager(dedupStore)
	defer func() {
		if createErr != nil {
			dedupManager.Close()
		}
	}()

	// Create offset store for persistent consumer offsets
	offsetStore, err := consumer.NewOffsetStore(dataDir, partitionID, pm.pebbleMem)
	if err != nil {
		return fmt.Errorf("create offset store: %w", err)
	}

	// Create consumer group manager with persistent offset store
	consumerGroup := consumer.NewGroupManagerWithStore(offsetStore)
	consumerGroup.SetMaxGroups(pm.config.MaxConsumerGroups)
	defer func() {
		if createErr != nil {
			consumerGroup.Close()
		}
	}()

	// Create dispatcher with a durable dead-letter queue so poison messages
	// (delivery failed after max retries) are captured on disk instead of being
	// silently dropped. Retry is operator-driven (no auto-retry loop) to avoid
	// re-driving genuinely-poison messages forever.
	dispatcherConfig := deliveryConfig(pm.config)
	// A dead-lettered event is stored whole, so its file is encrypted like the
	// log. (A nil *SegmentCipher must not become a non-nil interface.)
	var dlqCipher delivery.EntryCipher
	if cipher != nil {
		dlqCipher = cipher
	}
	dlq, err := delivery.NewEncryptedDeadLetterQueue(dataDir, 0, dlqCipher) // 0 → default max entries
	if err != nil {
		return fmt.Errorf("create dead-letter queue: %w", err)
	}
	dispatcher := delivery.NewDispatcherWithDLQ(dispatcherConfig, dlq)
	defer func() {
		if createErr != nil {
			dispatcher.Close()
			dlq.Close()
		}
	}()
	dispatcher.IsCompleted = func(group string, offset int64) bool { return consumerGroup.IsCompleted(group, partitionID, offset) }
	// A dead-lettered event has reached its final disposition for the group;
	// without a completion record the WAL redrive would deliver it again.
	dispatcher.OnDeadLettered = func(group string, events []*types.Event) {
		if err := consumerGroup.CommitDelivery(group, partitionID, events); err != nil {
			log.Printf("[Partition %d] record dead-letter disposition for group %s: %v", partitionID, group, err)
		}
	}

	// Create worker. Batch size of 100 amortizes DispatchBatch overhead
	// (metrics observe, map allocations, in-flight CAS, shard write-lock)
	// across many events. Round-robin fairness across subscribers within a
	// consumer group is handled by the dispatcher's per-group cursor.
	worker := delivery.NewWorker(dispatcher, 100)

	// Wire tenant delivery callback if configured
	if pm.tenantAccountant != nil {
		dispatcher.OnDeliveryComplete = func(tenantID string) {
			pm.tenantAccountant.RecordDelivery(tenant.ID(tenantID))
		}
	}

	// Create partition
	partition := &Partition{
		relocationBytes:   pm.config.WALRelocationBytes,
		diskAdmission:     pm.DiskAdmission,
		replicated:        pm.config.ClusterEnabled || pm.config.ReplicationFactor > 1,
		expectedFollowers: max(0, pm.config.ReplicationFactor-1),
		pruneWaitsAt:      -1,
		ID:                partitionID,
		Topic:             topic,
		DataDir:           dataDir,
		Wal:               wal,
		Scheduler:         sched,
		ConsumerGroup:     consumerGroup,
		DedupStore:        dedupManager,
		Dispatcher:        dispatcher,
		DLQ:               dlq,
		Worker:            worker,
		CreatedTS:         time.Now(),
		UpdatedTS:         time.Now(),
		deliveryQuit:      make(chan struct{}),
	}
	// What lies below the start of the log was finished before it was removed.
	if err = consumerGroup.SetLogStart(partitionID, wal.GetFirstOffset()); err != nil {
		return fmt.Errorf("apply log start to consumer progress: %w", err)
	}
	// And nothing is finished beyond its end: a log that came back from a
	// crash without its last entries gives their offsets to new events.
	if err = partition.forgetBeyondLog(wal.GetNextOffset(), "the log ends there"); err != nil {
		return err
	}
	dispatcher.DeliverableThrough = partition.DeliverableThrough
	partition.termStartMode.Store(termMode)
	partition.lifecycleIdx.Store(eventIndex)
	if eventIndex != nil || pm.config.ClusterEnabled || pm.config.ReplicationFactor > 1 || termMode {
		// A partition of a cluster can switch to lifecycle mode while it runs
		// (EnableReplicatedLifecycle), so its hooks are installed from the
		// start and pass every event through until it does.
		dispatcher.LockEvents = func() func() {
			if partition.eventIndex() == nil {
				return func() {}
			}
			partition.lifecycleMu.RLock()
			return partition.lifecycleMu.RUnlock
		}
		dispatcher.EventEligible = func(e *types.Event) bool {
			if logcontrol.IsTermStart(e) {
				return partition.ActiveEvent(e)
			}
			if partition.eventIndex() == nil {
				return true
			}
			return e.ScheduleTs <= time.Now().UnixMilli() && partition.ActiveEvent(e)
		}
		dispatcher.PublicEvent = func(e *types.Event) *types.Event {
			if partition.eventIndex() == nil {
				return e
			}
			return lifecycle.Public(e)
		}
	}

	if data, err := os.ReadFile(dataDir + "/epoch.json"); err == nil {
		record, err := parseLeadershipRecord(data)
		if err != nil {
			return fmt.Errorf("read partition epoch: %w", err)
		}
		partition.restoreLeadership(record)
	} else if !os.IsNotExist(err) {
		return err
	}
	if err := partition.applyRecoverySnapshot(); err != nil {
		return fmt.Errorf("recover snapshot state: %w", err)
	}
	if partition.replicated {
		// Reconcile the persisted epoch with the highest term already durable
		// in the WAL so a crash between snapshot WAL install and PersistEpoch
		// cannot regress the fence and let a deposed leader truncate the log.
		if last := wal.GetLastOffset(); last >= wal.GetFirstOffset() {
			if term, termErr := wal.GetTermForOffset(last); termErr == nil && term > partition.Epoch() {
				if err = partition.PersistEpoch(term); err != nil {
					return fmt.Errorf("reconcile partition epoch with WAL term %d: %w", term, err)
				}
			}
		}
	}
	if eventIndex != nil && !partition.replicated {
		// A lost periodic-fsync tail can reuse offsets after restart. Persist
		// a new term before assigning handles, even for the same message ID.
		generation := partition.Epoch()
		if last := wal.GetLastOffset(); last >= wal.GetFirstOffset() {
			term, termErr := wal.GetTermForOffset(last)
			// The last entry can have been pruned before lifecycle records were
			// switched on, while one before it was kept.
			if termErr != nil && !errors.Is(termErr, storage.ErrEventNotInLog) {
				return termErr
			}
			generation = max(generation, term)
		}
		if generation == 1<<63-1 {
			return fmt.Errorf("lifecycle generation exhausted")
		}
		if err = partition.AcceptLeadership(generation+1, pm.nodeID); err != nil {
			return err
		}
		wal.SetCurrentTerm(generation + 1)
	}
	if pm.changeFeed != nil {
		if err := partition.openChangeFeed(pm.changeFeed, pm.config.ClusterEnabled); err != nil {
			return err
		}
	}
	pm.partitions[partitionID] = partition

	// Set up rate limiter for this partition if configured
	if pm.backpressureMgr != nil && pm.config.MaxIngestRatePerPartition > 0 && pm.config.IngestRateBurstSize > 0 {
		pm.backpressureMgr.SetRateLimiter(partitionID, pm.config.MaxIngestRatePerPartition, pm.config.IngestRateBurstSize)
	}

	return nil
}

// CreatePartition creates a new local partition with WAL, scheduler, and
// delivery components. The partition is not started until StartPartition.
func (pm *PartitionManager) CreatePartition(partitionID int32, topic string) error {
	pm.mu.Lock()
	defer pm.mu.Unlock()

	return pm.createPartitionLocked(partitionID, topic)
}

// GetOrCreateInternalPartition gets or auto-creates and starts an internal partition by ID.
// If the partition does not exist locally, it is created with the given topic and its
// background workers (scheduler, delivery, compaction, dedup pruning) are started.
// This method is safe for concurrent use.
func (pm *PartitionManager) GetOrCreateInternalPartition(partitionID int32, topic string) (*Partition, error) {
	// Fast path: read lock for existing partition lookups.
	pm.mu.RLock()
	if partition, exists := pm.partitions[partitionID]; exists {
		pm.mu.RUnlock()
		return partition, partition.GetReplayError()
	}
	pm.mu.RUnlock()

	// Slow path: partition missing, escalate to write lock.
	pm.mu.Lock()
	defer pm.mu.Unlock()

	// Double-checked locking
	if partition, exists := pm.partitions[partitionID]; exists {
		return partition, partition.GetReplayError()
	}

	// Auto-create
	if err := pm.createPartitionLocked(partitionID, topic); err != nil {
		return nil, fmt.Errorf("auto-create partition: %w", err)
	}

	// Start the newly created partition synchronously
	partition := pm.partitions[partitionID]
	if err := pm.startPartitionInternal(partition); err != nil {
		return nil, fmt.Errorf("start partition %d: %w", partitionID, err)
	}

	return partition, nil
}

// GetOrCreatePartition ensures a local partition exists (creating it if needed)
// for replication sync. The partition is not automatically started.
func (pm *PartitionManager) GetOrCreatePartition(partitionID int32) error {
	pm.mu.Lock()
	defer pm.mu.Unlock()

	if _, exists := pm.partitions[partitionID]; exists {
		return nil
	}

	// Auto-create partition for sync (topic will be set later)
	return pm.createPartitionLocked(partitionID, fmt.Sprintf("partition-%d", partitionID))
}
