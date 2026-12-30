// Package partition owns local partition lifecycle: WAL, scheduling, delivery,
// consumer groups, dedup, snapshots, backpressure, disk pressure, and split.
// PartitionManager is the entry point for create/start/stop and admission control.
package partition

import (
	"context"
	"fmt"
	"github.com/jatin711-debug/cronos_db_golang/internal/consumer"
	"github.com/jatin711-debug/cronos_db_golang/internal/dedup"
	"github.com/jatin711-debug/cronos_db_golang/internal/delivery"
	"github.com/jatin711-debug/cronos_db_golang/internal/lifecycle"
	"github.com/jatin711-debug/cronos_db_golang/internal/pebblemem"
	"github.com/jatin711-debug/cronos_db_golang/internal/replication"
	"github.com/jatin711-debug/cronos_db_golang/internal/scheduler"
	"github.com/jatin711-debug/cronos_db_golang/internal/storage"
	"github.com/jatin711-debug/cronos_db_golang/internal/tenant"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"sort"
	"sync"
	"sync/atomic"
	"time"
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
	// leader is true while this node leads the partition. Promotion changes it
	// while the partition is marked (see settling.go), demotion with the manager
	// lock held; a replication append and a position request read it without
	// either, so it is atomic.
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
	// deliveryQuit is closed to stop the delivery and compaction loops.
	deliveryQuit chan struct{}
	started      bool
	background   sync.WaitGroup
	// deliveryQuitOnce ensures deliveryQuit is closed at most once.
	deliveryQuitOnce sync.Once
	// stopOnce makes stopPartition run once; stopErr is its result.
	stopOnce sync.Once
	stopErr  error
	stopping bool // guarded by the manager lock, prevents new publishes and promotion
	// copying ends when the partition is stopped, and with it a copy of the
	// partition from its leader (SyncPartitionFromLeader). It is made for the
	// first copy; both are guarded by the manager lock.
	copying    context.Context
	stopCopies context.CancelFunc
	publishers sync.WaitGroup
	// storesMu keeps the stores open during backup and retention. Readers use
	// holdStores. closePartition takes it for writing before closing a store.
	storesMu     sync.RWMutex
	storesClosed bool
	// replayErr is an error that has failed the log as well. timersErr and
	// dedupErr say how the last attempt to recover the timers and the message
	// IDs from the log ended (see GetReplayError and recoverAgain).
	replayErr atomic.Pointer[error]
	timersErr atomic.Pointer[error]
	dedupErr  atomic.Pointer[error]
	// dedupProgress is how far into the log the dedup store has the message IDs.
	// dedupNext is the offset after that, -1 while it is not known.
	// dedupSettled is dedupProgress.settledNext, and dedupDurable what that was
	// when it was last made durable.
	dedupProgress dedupProgress
	dedupNext     atomic.Int64
	dedupSettled  atomic.Int64
	dedupDurable  atomic.Int64
	// idsMissing is 0 while this replica waits for no IDs of removed entries, and
	// otherwise 1 more than the number of parts it has been sent of them.
	idsMissing atomic.Int64
	// committedNext is one past the last entry of the log that a leader said is
	// committed, 0 while none has. See NoteCommitted.
	committedNext atomic.Int64
	// agreedNext is one past the last entry of the log that the leader of
	// agreedEpoch has shown to be in its own too. Guarded by ReplicateMu.
	agreedEpoch, agreedNext int64
	// recovering says that recoverAgain is at work on this partition.
	recovering atomic.Bool
	// promotions paces the attempts to make this replica the leader.
	promotions promotionPacing
	// timers is the walk through the log that loads its timers, nil when there
	// is none. Guarded by timersMu.
	timers   *timerWalk
	timersMu sync.Mutex
	// replicated is true for a partition of a cluster or with more than one
	// replica. Its log is pruned from the start only, by its leader, and the
	// other replicas follow (see retention.go). Immutable.
	replicated bool
	// committedStays says that a committed entry is in the log of every later
	// leader. With min-insync-replicas 1 a leader commits what only it has, and
	// the next one can use the offset for another event. Immutable.
	committedStays bool
	// expectedFollowers includes replicas not yet connected after promotion.
	// Dropping removal records must wait for them too. Immutable.
	expectedFollowers int
	// logStartSeen is the highest log start a leader has told this replica, and
	// logStartFollowed the one up to which it has dropped its entries. The one
	// comes after the other while the message IDs are recorded.
	logStartSeen     atomic.Int64
	logStartFollowed atomic.Int64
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
	// publishPhase is counted up to find out when the publishes of a moment have
	// ended: inPhase counts those in flight that began in an even or an odd
	// phase (see recordedWhileLeading). idsUnrecorded is set when one ended
	// without its message IDs in the dedup store.
	publishPhase  atomic.Uint64
	inPhase       [2]atomic.Int64
	idsUnrecorded atomic.Bool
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
	// lifecycleMu gates the look at an event before it is sent against durable
	// mutations. It is not held while a stream is written to: replaySends and
	// the dispatcher say which events are on their way.
	lifecycleMu sync.RWMutex
	replaySends replaySends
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
	// otherReplicas gives the internal addresses of the other nodes that hold a
	// partition (see SetOtherReplicas); nil without a cluster.
	otherReplicas func(partitionID int32) (addresses []string, all bool)
	// metadataIndex is how far this node has applied the cluster metadata (see
	// SetMetadataIndex); nil without a cluster.
	metadataIndex func() int64
	// changeFeed receives the accepted events of every partition; nil when
	// nothing consumes them.
	changeFeed FeedFunc
	// pinned partitions stay loaded even when this node holds no replica of
	// them; releasing marks partitions whose stores are still being closed.
	// Both are guarded by mu.
	pinned    map[int32]bool
	releasing map[int32]bool
	// closing is set once Close has begun. Guarded by mu.
	closing bool
	// settling marks partitions that are being opened, started or promoted
	// (see settling.go). Guarded by mu. logWalks holds an entry for each of them
	// that is reading its log.
	settling map[int32]*settling
	logWalks chan struct{}
	// timerWalks holds an entry for the partition whose log is being read for
	// its timers in the background (see timers.go).
	timerWalks chan struct{}
	// dedupWalks holds an entry for the partition whose log is being read for
	// the message IDs in it while this node follows (see dedup_progress.go).
	dedupWalks     chan struct{}
	timerWalkPause time.Duration // timerWalkPause, but in tests
	// snapshotThreshold and snapshotRequest are set by SetSnapshotCatchUp.
	// Guarded by mu.
	snapshotThreshold int64
	snapshotRequest   func(partitionID int32, leaderID string) bool
	// diskGuard refuses publishes while the data disk is nearly full; nil
	// when there is none.
	diskGuard       *DiskGuard
	schedulerBudget *scheduler.MemoryBudget
	// peers holds the connections over which other nodes are asked where
	// their replicas stand.
	peers *replication.Peers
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
		peers:           replication.NewPeers(),
		partitions:      make(map[int32]*Partition),
		settling:        make(map[int32]*settling),
		logWalks:        make(chan struct{}, maxLogWalks),
		timerWalks:      make(chan struct{}, 1),
		dedupWalks:      make(chan struct{}, 1),
		timerWalkPause:  timerWalkPause,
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
	pm.lockAllSettled()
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
	pm.lockSettled(partitionID)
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
	pm.rLockSettled(partitionID)
	defer pm.mu.RUnlock()
	p, exists := pm.partitions[partitionID]
	if !exists {
		return "", "", fmt.Errorf("partition %d not found", partitionID)
	}
	return p.MinKey, p.MaxKey, nil
}
