// Package partition owns local partition lifecycle: WAL, scheduling, delivery,
// consumer groups, dedup, snapshots, backpressure, disk pressure, and split.
// PartitionManager is the entry point for create/start/stop and admission control.
package partition

import (
	"context"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/internal/config"
	"github.com/jatin711-debug/cronos_db_golang/internal/consumer"
	"github.com/jatin711-debug/cronos_db_golang/internal/dedup"
	"github.com/jatin711-debug/cronos_db_golang/internal/delivery"
	"github.com/jatin711-debug/cronos_db_golang/internal/lifecycle"
	"github.com/jatin711-debug/cronos_db_golang/internal/logcontrol"
	"github.com/jatin711-debug/cronos_db_golang/internal/pebblemem"
	"github.com/jatin711-debug/cronos_db_golang/internal/replication"
	"github.com/jatin711-debug/cronos_db_golang/internal/scheduler"
	"github.com/jatin711-debug/cronos_db_golang/internal/storage"
	"github.com/jatin711-debug/cronos_db_golang/internal/tenant"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"github.com/jatin711-debug/cronos_db_golang/pkg/utils"
)

// Partition is a local data partition with its durable log, timer wheel,
// consumers, and delivery pipeline.
type Partition struct {
	// ID is the stable partition identifier (hash-derived or cluster-assigned).
	ID int32
	// Topic is the logical topic (or key label) associated with this partition.
	Topic string
	// DataDir is the on-disk root for this partition's WAL, indexes, and stores.
	DataDir string
	// Wal is the segmented write-ahead log for this partition.
	Wal *storage.WAL
	// Scheduler holds the timing wheel and ready queue for delayed delivery.
	Scheduler *scheduler.Scheduler
	// ConsumerGroup manages consumer groups and committed offsets.
	ConsumerGroup *consumer.GroupManager
	// DedupStore tracks recently accepted message IDs for exactly-once publish.
	DedupStore *dedup.Manager
	// Dispatcher delivers events to subscribers and tracks in-flight work.
	Dispatcher *delivery.Dispatcher
	// Worker pulls ready events and hands them to the Dispatcher in batches.
	Worker *delivery.Worker
	// DLQ is the durable dead-letter queue for poison messages after max retries.
	DLQ *delivery.DeadLetterQueue
	// Follower receives replicated Append RPCs when this node is not leader.
	Follower *replication.Follower
	// ReplLeader sends replication to followers when this node leads the partition.
	ReplLeader *replication.Leader
	// ReplicateMu serializes WAL append + replication for this partition when it
	// is a replication leader, so events reach followers in strict offset order
	// (Leader.Replicate requires contiguous offsets and is not safe to call
	// concurrently out of order). It is only taken on the replicated write path;
	// RF=1 / non-leader partitions (ReplLeader == nil) never acquire it, keeping
	// the single-node fast path fully pipelined.
	ReplicateMu sync.Mutex
	// leader is true while this node leads the partition. Promotion and
	// demotion change it with the manager lock held; a replication append and a
	// position request read it without that lock, so it is atomic.
	leader atomic.Bool
	// epoch is the highest leadership epoch this replica has accepted: the
	// cluster-assigned term used for split-brain fencing. Replication appends,
	// position requests, health checks and reconciliation all read it, on
	// different locks or none, so it is atomic. epochMu serializes changes to
	// it and guards the rest of the leadership record.
	epoch   atomic.Int64
	epochMu sync.Mutex
	// epochLeader is the node whose writes this replica accepts at epoch. Empty
	// when the epoch was recorded before any leader identified itself.
	epochLeader string
	// MinKey is the inclusive lower key boundary for range-partitioned keys.
	// Empty means no lower bound.
	MinKey string
	// MaxKey is the exclusive upper key boundary for range-partitioned keys.
	// Empty means no upper bound.
	MaxKey string
	// CreatedTS is when this partition instance was first created on this node.
	CreatedTS time.Time
	// UpdatedTS is when partition metadata (e.g. bounds) was last updated.
	UpdatedTS time.Time
	// deliveryQuit is closed to stop delivery, compaction, and snapshot loops.
	deliveryQuit chan struct{}
	started      bool
	background   sync.WaitGroup
	// deliveryQuitOnce ensures deliveryQuit is closed at most once.
	deliveryQuitOnce sync.Once
	// stopOnce makes stopPartition run once; stopErr is its result.
	stopOnce   sync.Once
	stopErr    error
	stopping   bool // guarded by the manager lock, prevents new publishes and promotion
	publishers sync.WaitGroup
	// storesMu keeps the stores open during backup and retention. Readers use
	// holdStores. closePartition takes it for writing before closing a store.
	storesMu     sync.RWMutex
	storesClosed bool
	// replayErr holds the last WAL timer-replay error, if any.
	replayErr atomic.Pointer[error]
	// replicated is true for a partition of a cluster or with more than one
	// replica. Its log is pruned from the start only, by its leader, and the
	// other replicas follow (see retention.go). Immutable.
	replicated bool
	// expectedFollowers includes replicas not yet connected after promotion.
	// Dropping removal records must wait for them too. Immutable.
	expectedFollowers int
	// logStartSeen is the highest log start a leader has told this replica.
	logStartSeen atomic.Int64
	// pruneMu lets one pruning pass run at a time. pruneWaitsAt, which it
	// guards, is the offset of the entry that stopped the last attempt to prune
	// from the start of the log, or -1.
	pruneMu      sync.Mutex
	pruneWaitsAt int64
	// persistedEpoch and persistedLeader mirror epoch.json (0 = nothing stored).
	// Guarded by epochMu.
	persistedEpoch  int64
	persistedLeader string
	// publishing counts publishes between BeginPublish and EndPublish.
	publishing atomic.Int64
	// held lists, in offset order, the events that are in the log but whose
	// publish was not accepted (see unaccepted.go). heldCount mirrors its
	// length for the publish path.
	heldMu    sync.Mutex
	held      []heldRange
	heldCount atomic.Int32
	// feed exports accepted events (see changefeed.go); nil when nothing
	// consumes them. It is set before the partition takes appends.
	feed *changeFeed
	// replQuorum is ReplLeader for readers that do not hold the manager lock.
	replQuorum atomic.Pointer[replication.Leader]
	// lifecycleMu gates eligibility through stream sends against durable mutations.
	lifecycleMu sync.RWMutex
	// lifecycleIdx is set once, when the partition opens in lifecycle mode or
	// a follower switches to it (EnableReplicatedLifecycle), and never unset.
	lifecycleIdx    atomic.Pointer[lifecycle.Index]
	termStartMode   atomic.Bool
	termStartEpoch  int64 // guarded by ReplicateMu; last local barrier appended
	termStartOffset int64 // guarded by ReplicateMu
	relocationBytes int64
	diskAdmission   func() error
}

// toTypesPartition converts an internal Partition to the public API representation,
// populating NextOffset and HighWatermark from the WAL when available.
// The caller must hold pm.mu (at least read-locked) while partition is valid.
func (pm *PartitionManager) toTypesPartition(partition *Partition) *types.Partition {
	if partition == nil {
		return nil
	}
	tp := &types.Partition{
		ID:        partition.ID,
		Topic:     partition.Topic,
		Active:    true,
		CreatedTS: partition.CreatedTS.UnixMilli(),
		UpdatedTS: partition.UpdatedTS.UnixMilli(),
	}
	if partition.Wal != nil {
		tp.NextOffset = partition.Wal.GetNextOffset()
		tp.HighWatermark = partition.Wal.GetHighWatermark()
	}
	return tp
}

// IsKeyInBounds returns true if key falls within the partition bounds [MinKey, MaxKey).
// If boundaries are empty, all keys are considered in bounds.
func (p *Partition) IsKeyInBounds(key string) bool {
	if p.MinKey != "" && key < p.MinKey {
		return false
	}
	if p.MaxKey != "" && key >= p.MaxKey {
		return false
	}
	return true
}

// PartitionManager manages local partitions: create/start/stop, admission
// control, leadership promotion, and recovery (snapshot + WAL replay).
type PartitionManager struct {
	mu               sync.RWMutex
	partitions       map[int32]*Partition // partitionID -> live partition
	nodeID           string               // local node identity for replication
	config           *types.Config        // shared server configuration
	pebbleMem        *pebblemem.Budget    // Pebble cache and memtable sizes; nil gives defaults
	tenantAccountant tenantAccountant     // optional delivery accounting hook
	splitting        map[int32]bool       // partitions currently undergoing split
	splittingMu      sync.RWMutex         // protects splitting map
	backpressureMgr  *BackpressureManager // memory + per-partition rate limits
	fsyncCoalescer   *storage.FsyncCoalescer
	// lifecycleRequired is the cluster's record of which partitions require
	// the lifecycle format; nil outside a cluster. Guarded by mu.
	lifecycleRequired func(partitionID int32) bool
	termStartRequired func(partitionID int32) bool
	// writable is the cluster's view of whether this node may accept publishes
	// for a partition; nil means every led partition is writable.
	writable func(partitionID int32) bool
	// changeFeed receives the accepted events of every partition; nil when
	// nothing consumes them.
	changeFeed FeedFunc
	// pinned partitions stay loaded even when this node holds no replica of
	// them; releasing marks partitions whose stores are still being closed.
	// Both are guarded by mu.
	pinned    map[int32]bool
	releasing map[int32]bool
	// snapshotThreshold and snapshotRequest are set by SetSnapshotCatchUp.
	// Guarded by mu.
	snapshotThreshold int64
	snapshotRequest   func(partitionID int32, leaderID string) bool
	// diskGuard refuses publishes while the data disk is nearly full; nil
	// when there is none.
	diskGuard       *DiskGuard
	schedulerBudget *scheduler.MemoryBudget
}

// tenantAccountant is the minimal interface needed for delivery callbacks.
type tenantAccountant interface {
	RecordDelivery(tenant tenant.ID)
}

// NewPartitionManager creates a partition manager for the given node.
// When config.FlushIntervalMS > 0, a shared FsyncCoalescer is started.
func NewPartitionManager(nodeID string, config *types.Config) *PartitionManager {
	budgetBytes := config.SchedulerMemoryBytes
	if budgetBytes <= 0 {
		budgetBytes = 64 << 20
	}
	pm := &PartitionManager{
		schedulerBudget: scheduler.NewMemoryBudget(budgetBytes),
		partitions:      make(map[int32]*Partition),
		nodeID:          nodeID,
		config:          config,
		splitting:       make(map[int32]bool),
		backpressureMgr: NewBackpressureManager(config.MaxMemoryUsagePercent, config.MemoryCheckIntervalMs, uint64(max(config.MemoryLimitBytes, 0))),
	}
	if config.FlushIntervalMS > 0 {
		pm.fsyncCoalescer = storage.NewFsyncCoalescer(time.Duration(config.FlushIntervalMS) * time.Millisecond)
	}
	return pm
}

// SetTenantAccountant configures the tenant accountant for delivery tracking.
// It also applies the callback to all existing partition dispatchers.
func (pm *PartitionManager) SetTenantAccountant(ta tenantAccountant) {
	pm.mu.Lock()
	defer pm.mu.Unlock()
	pm.tenantAccountant = ta
	for _, p := range pm.partitions {
		if p.Dispatcher != nil {
			p.Dispatcher.OnDeliveryComplete = func(tenantID string) {
				ta.RecordDelivery(tenant.ID(tenantID))
			}
		}
	}
}

// NewPartitionManagerWithCache creates a partition manager whose Pebble
// databases share mem's block cache and take their memtable sizes from it.
func NewPartitionManagerWithCache(nodeID string, config *types.Config, mem *pebblemem.Budget) *PartitionManager {
	pm := NewPartitionManager(nodeID, config)
	pm.pebbleMem = mem
	return pm
}

// deliveryConfig takes the dispatcher's settings from the server
// configuration: ack timeout, retries, backoff, credits and the circuit
// breaker. A setting left at zero keeps the dispatcher's default, which is
// what a configuration built by hand, as tests do, relies on.
func deliveryConfig(cfg *types.Config) *delivery.Config {
	c := delivery.DefaultConfig()
	if cfg.MaxRetries > 0 {
		c.MaxRetries = int32(cfg.MaxRetries)
	}
	if cfg.DefaultAckTimeout > 0 {
		c.DefaultAckTimeout = cfg.DefaultAckTimeout
	}
	if cfg.RetryBackoff > 0 {
		c.RetryBackoff = cfg.RetryBackoff
	}
	if cfg.MaxDeliveryCredits > 0 {
		c.MaxDeliveryCredits = int32(cfg.MaxDeliveryCredits)
	}
	if cfg.CircuitBreakerFailureThreshold > 0 {
		c.CircuitBreakerFailureThreshold = cfg.CircuitBreakerFailureThreshold
	}
	if cfg.CircuitBreakerMinAttempts > 0 {
		c.CircuitBreakerMinAttempts = cfg.CircuitBreakerMinAttempts
	}
	if cfg.CircuitBreakerOpenDurationMs > 0 {
		c.CircuitBreakerOpenDurationMs = cfg.CircuitBreakerOpenDurationMs
	}
	return c
}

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
			if termErr != nil {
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

// GetPartition returns the public types.Partition view for partitionID.
func (pm *PartitionManager) GetPartition(partitionID int32) (*types.Partition, error) {
	partition, err := pm.GetInternalPartition(partitionID)
	if err != nil {
		return nil, err
	}

	return pm.toTypesPartition(partition), nil
}

// GetInternalPartition returns the internal Partition object for advanced use
// (WAL access, replication wiring). Returns ErrPartitionNotFound if missing.
func (pm *PartitionManager) GetInternalPartition(partitionID int32) (*Partition, error) {
	pm.mu.RLock()
	defer pm.mu.RUnlock()

	partition, exists := pm.partitions[partitionID]
	if !exists {
		return nil, types.ErrPartitionNotFound
	}

	return partition, nil
}

// GetPartitionIDForTopic returns the stable partition ID for a topic without
// creating or starting any local partition state.
func (pm *PartitionManager) GetPartitionIDForTopic(topic string) int32 {
	return utils.HashToPartitionID(topic, pm.config.PartitionCount)
}

// GetPartitionIDForKey returns the stable partition ID for a key without
// creating or starting any local partition state.
func (pm *PartitionManager) GetPartitionIDForKey(key string) int32 {
	return utils.HashToPartitionID(key, pm.config.PartitionCount)
}

// GetPartitionForTopic gets partition for a topic using consistent hashing.
// It computes the partition ID from the topic hash (same algorithm as the
// cluster router) so that every node derives the same partition ID for a
// given topic. If the partition does not exist locally, it is auto-created.
func (pm *PartitionManager) GetPartitionForTopic(topic string) (*types.Partition, error) {
	partitionID := pm.GetPartitionIDForTopic(topic)

	// Fast path: read lock for existing partition lookups.
	pm.mu.RLock()
	if partition, exists := pm.partitions[partitionID]; exists {
		pm.mu.RUnlock()
		return pm.toTypesPartition(partition), nil
	}
	pm.mu.RUnlock()

	// Slow path: partition missing, escalate to write lock.
	pm.mu.Lock()
	defer pm.mu.Unlock()

	// Check if the computed partition already exists locally
	if partition, exists := pm.partitions[partitionID]; exists {
		return pm.toTypesPartition(partition), nil
	}

	// Auto-create the partition with the CORRECT hash-derived ID
	if err := pm.createPartitionLocked(partitionID, topic); err != nil {
		return nil, fmt.Errorf("auto-create partition: %w", err)
	}

	// Start the newly created partition synchronously (before returning)
	partition := pm.partitions[partitionID]
	if err := pm.startPartitionInternal(partition); err != nil {
		return nil, fmt.Errorf("start partition %d: %w", partitionID, err)
	}

	return &types.Partition{
		ID:            partition.ID,
		Topic:         partition.Topic,
		NextOffset:    0,
		HighWatermark: 0,
		Active:        true,
		CreatedTS:     partition.CreatedTS.UnixMilli(),
		UpdatedTS:     partition.UpdatedTS.UnixMilli(),
	}, nil
}

// GetPartitionForKey gets partition for a key using hash-based distribution.
// It uses the same SHA-256 hash algorithm as the cluster router so that all
// nodes agree on which partition owns a given key. The partition ID is
// derived from key hash modulo PartitionCount (not len(pm.partitions)),
// ensuring stable routing regardless of how many partitions are currently
// created on this node.
func (pm *PartitionManager) GetPartitionForKey(key string) (*types.Partition, error) {
	partitionID := pm.GetPartitionIDForKey(key)

	// Fast path: read lock for existing partition lookups.
	pm.mu.RLock()
	if partition, exists := pm.partitions[partitionID]; exists {
		pm.mu.RUnlock()
		return pm.toTypesPartition(partition), nil
	}
	pm.mu.RUnlock()

	// Slow path: partition missing, escalate to write lock.
	pm.mu.Lock()
	defer pm.mu.Unlock()

	// Check if the computed partition already exists locally
	if partition, exists := pm.partitions[partitionID]; exists {
		return pm.toTypesPartition(partition), nil
	}

	// Auto-create the partition with the CORRECT hash-derived ID
	if err := pm.createPartitionLocked(partitionID, key); err != nil {
		return nil, fmt.Errorf("auto-create partition: %w", err)
	}

	// Start the newly created partition synchronously (before returning)
	partition := pm.partitions[partitionID]
	if err := pm.startPartitionInternal(partition); err != nil {
		return nil, fmt.Errorf("start partition %d: %w", partitionID, err)
	}

	return &types.Partition{
		ID:            partition.ID,
		Topic:         partition.Topic,
		NextOffset:    0,
		HighWatermark: 0,
		Active:        true,
		CreatedTS:     partition.CreatedTS.UnixMilli(),
		UpdatedTS:     partition.UpdatedTS.UnixMilli(),
	}, nil
}

// SetDiskGuard makes publishes depend on g (see DiskAdmission). Set it before
// the node serves requests.
func (pm *PartitionManager) SetDiskGuard(g *DiskGuard) {
	pm.diskGuard = g
}

// DiskAdmission returns an error while the node refuses publishes because its
// data disk is nearly full.
func (pm *PartitionManager) DiskAdmission() error {
	return pm.diskGuard.Check()
}

// CanAccept returns true if the partition can accept new publishes without exceeding capacity limits.
func (pm *PartitionManager) CanAccept(partitionID int32) bool {
	return pm.CanAcceptBatch(partitionID, 1)
}

// CanAcceptBatch performs admission checks once for a batch. Queue, timing
// wheel, and in-flight limits include the incoming batch cardinality.
func (pm *PartitionManager) CanAcceptBatch(partitionID int32, count int64) bool {
	if count <= 0 {
		return true
	}
	// Check backpressure first (memory + rate limiting)
	if pm.backpressureMgr != nil && !pm.backpressureMgr.CanAcceptN(partitionID, count) {
		return false
	}

	pm.mu.RLock()
	partition, exists := pm.partitions[partitionID]
	pm.mu.RUnlock()
	if !exists {
		return true // Non-existent partition can always be created
	}

	// Check admission control limits
	if pm.config.MaxReadyQueueSize > 0 {
		depth := partition.Scheduler.GetReadyQueueDepth()
		if depth+count > pm.config.MaxReadyQueueSize {
			return false
		}
		// Load shedding: reject if above threshold percentage of max
		if pm.config.LoadSheddingThreshold > 0 {
			threshold := int64(float64(pm.config.MaxReadyQueueSize) * pm.config.LoadSheddingThreshold)
			if depth+count >= threshold {
				return false
			}
		}
	}
	if pm.config.MaxTimingWheelSize > 0 {
		if partition.Scheduler.GetTimingWheelDepth()+count > pm.config.MaxTimingWheelSize {
			return false
		}
	}
	if pm.config.MaxInFlightPerPartition > 0 {
		if partition.Dispatcher.GetStats().ActiveDeliveries+count > pm.config.MaxInFlightPerPartition {
			return false
		}
	}
	return true
}

// ExactlyOnceCommitsEnabled reports whether strict monotonic consumer commits are enabled.
func (pm *PartitionManager) ExactlyOnceCommitsEnabled() bool {
	pm.mu.RLock()
	defer pm.mu.RUnlock()
	return pm.config != nil && pm.config.ExactlyOnceCommits
}

// FollowerReadsEnabled reports whether follower nodes may serve replay reads.
func (pm *PartitionManager) FollowerReadsEnabled() bool {
	pm.mu.RLock()
	defer pm.mu.RUnlock()
	return pm.config != nil && pm.config.FollowerReadsEnabled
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

// AcquirePublish materializes the assigned partition and registers a publish
// before any of its stores are used. ReleasePartition checks the same counter
// under the manager lock. The caller must pass the token to p.EndPublish.
func (pm *PartitionManager) AcquirePublish(id int32, key string) (*Partition, PublishToken, error) {
	p, err := pm.GetOrCreateInternalPartition(id, key)
	if err != nil {
		return nil, 0, err
	}
	token, err := pm.RegisterPublish(p)
	if err != nil {
		return nil, 0, err
	}
	return p, token, nil
}

// RegisterPublish registers an append to an existing partition, including
// lifecycle mutations. Shutdown closes admission under this same lock.
func (pm *PartitionManager) RegisterPublish(p *Partition) (PublishToken, error) {
	pm.mu.RLock()
	defer pm.mu.RUnlock()
	if pm.partitions[p.ID] != p || p.stopping {
		return 0, fmt.Errorf("partition %d is stopping or was released before publish", p.ID)
	}
	return p.BeginPublish(), nil
}

// startPartitionLocked starts a partition (assumes lock is held)
func (pm *PartitionManager) startPartitionLocked(partitionID int32) error {
	partition, exists := pm.partitions[partitionID]
	if !exists {
		return fmt.Errorf("partition %d not found", partitionID)
	}

	return pm.startPartitionInternal(partition)
}

// startPartitionInternal starts a partition's background workers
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
		pm.replayWALTimers(partition)
		if err := partition.GetReplayError(); err != nil {
			return err
		}
	} else {
		// Replicated partitions only schedule timers once promoted to leader
		// (which runs replayWALTimers). Clear any pre-crash cold-store entries
		// left on disk so a follower's hydrator never loops over stale or
		// compacted offsets.
		if err := partition.resetSchedule(); err != nil {
			return fmt.Errorf("clear stale schedule on replicated start: %w", err)
		}
	}
	// Re-seed the dedup store from the WAL tail. The dedup Pebble store runs with
	// DisableWAL + NoSync for throughput, so claims made just before a crash may be
	// missing; the WAL is the durable record of what was actually accepted.
	if err := pm.recoverDedupFromWAL(partition); err != nil {
		return err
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

// ListPartitions returns a snapshot of all local partitions.
func (pm *PartitionManager) ListPartitions() []*Partition {
	pm.mu.RLock()
	defer pm.mu.RUnlock()

	partitions := make([]*Partition, 0, len(pm.partitions))
	for _, partition := range pm.partitions {
		partitions = append(partitions, partition)
	}

	return partitions
}

// FailedLogs returns the IDs of the local partitions whose log failed and
// takes no more writes (see storage.ErrLogFailed).
func (pm *PartitionManager) FailedLogs() []int32 {
	var failed []int32
	for _, p := range pm.ListPartitions() {
		if p.Wal != nil && p.Wal.Failure() != nil {
			failed = append(failed, p.ID)
		}
	}
	sort.Slice(failed, func(i, j int) bool { return failed[i] < failed[j] })
	return failed
}

// StartPartition starts background workers (scheduler, delivery, compaction,
// snapshot) for an existing partition, replaying WAL timers as needed.
func (pm *PartitionManager) StartPartition(partitionID int32) error {
	pm.mu.Lock()
	defer pm.mu.Unlock()

	return pm.startPartitionLocked(partitionID)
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
		pm.mu.Lock()
		partition.stopping = true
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
	pm.mu.Lock()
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
	partitions := pm.ListPartitions()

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
	var errs []error
	if err := pm.StopAllPartitions(); err != nil {
		errs = append(errs, err)
	}
	if pm.fsyncCoalescer != nil {
		pm.fsyncCoalescer.Close()
		pm.fsyncCoalescer = nil
	}
	if len(errs) > 0 {
		return fmt.Errorf("partition manager close: %v", errs[0])
	}
	return nil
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

// NewPartitionManagerWithAccessor creates a partition manager that implements
// PartitionAccessor (same as NewPartitionManager; kept for API clarity).
func NewPartitionManagerWithAccessor(nodeID string, config *types.Config) *PartitionManager {
	return NewPartitionManager(nodeID, config)
}

// GetDataDir returns the configured data directory, or "" if unset.
func (pm *PartitionManager) GetDataDir() string {
	if pm.config != nil {
		return pm.config.DataDir
	}
	return ""
}

// SetSplitting marks a partition as actively undergoing a split.
func (pm *PartitionManager) SetSplitting(partitionID int32, active bool) {
	pm.splittingMu.Lock()
	defer pm.splittingMu.Unlock()
	if active {
		pm.splitting[partitionID] = true
	} else {
		delete(pm.splitting, partitionID)
	}
}

// IsSplitting returns whether a partition is undergoing a split.
func (pm *PartitionManager) IsSplitting(partitionID int32) bool {
	pm.splittingMu.RLock()
	defer pm.splittingMu.RUnlock()
	return pm.splitting[partitionID]
}

// SetPartitionBounds updates a partition's key range boundaries.
func (pm *PartitionManager) SetPartitionBounds(partitionID int32, minKey, maxKey string) error {
	pm.mu.Lock()
	defer pm.mu.Unlock()
	p, exists := pm.partitions[partitionID]
	if !exists {
		return fmt.Errorf("partition %d not found", partitionID)
	}
	p.MinKey = minKey
	p.MaxKey = maxKey
	p.UpdatedTS = time.Now()
	return nil
}

// GetPartitionBounds returns the boundaries for a partition.
func (pm *PartitionManager) GetPartitionBounds(partitionID int32) (string, string, error) {
	pm.mu.RLock()
	defer pm.mu.RUnlock()
	p, exists := pm.partitions[partitionID]
	if !exists {
		return "", "", fmt.Errorf("partition %d not found", partitionID)
	}
	return p.MinKey, p.MaxKey, nil
}
