package partition

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"maps"
	"os"
	"slices"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/internal/logcontrol"
	"github.com/jatin711-debug/cronos_db_golang/internal/recoverystate"
	"github.com/jatin711-debug/cronos_db_golang/internal/replication"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"github.com/jatin711-debug/cronos_db_golang/pkg/utils"
)

// leadershipRecord is the fencing state a replica keeps on disk: the highest
// leadership epoch it has accepted and the node that holds it.
type leadershipRecord struct {
	Epoch    int64  `json:"epoch"`
	LeaderID string `json:"leader_id,omitempty"`
}

// parseLeadershipRecord reads epoch.json. Older builds stored a bare number.
func parseLeadershipRecord(data []byte) (leadershipRecord, error) {
	var record leadershipRecord
	if err := json.Unmarshal(data, &record.Epoch); err == nil {
		return record, nil
	}
	err := json.Unmarshal(data, &record)
	return record, err
}

// IsLeader reports whether this node currently leads the partition.
func (p *Partition) IsLeader() bool { return p.leader.Load() }

// Decides reports whether this node has the say over the partition: it leads
// it, or runs standalone. Nobody makes a standalone node a leader, so IsLeader
// is false there.
func (p *Partition) Decides() bool { return p.IsLeader() || !p.Replicated() }

// ReplicationLeader returns the current local replication leader. Readers
// outside the manager lock must not race promotion or demotion on ReplLeader.
func (p *Partition) ReplicationLeader() *replication.Leader {
	if !p.IsLeader() {
		return nil
	}
	return p.replQuorum.Load()
}

// Epoch returns the highest leadership epoch this replica has accepted.
func (p *Partition) Epoch() int64 { return p.epoch.Load() }

// EpochLeader returns the node whose writes this replica accepts at Epoch. It
// is empty when no leader has identified itself for that epoch yet.
func (p *Partition) EpochLeader() string {
	p.epochMu.Lock()
	defer p.epochMu.Unlock()
	return p.epochLeader
}

// restoreLeadership sets the leadership record as it was read from epoch.json
// when the partition was opened.
func (p *Partition) restoreLeadership(record leadershipRecord) {
	p.epochMu.Lock()
	defer p.epochMu.Unlock()
	p.epoch.Store(record.Epoch)
	p.epochLeader = record.LeaderID
	p.persistedEpoch, p.persistedLeader = record.Epoch, record.LeaderID
}

// PersistEpoch durably fences older leaders before accepting their successors.
func (p *Partition) PersistEpoch(epoch int64) error {
	return p.AcceptLeadership(epoch, "")
}

// AcceptLeadership records, durably and before any of its writes are applied,
// that leaderID holds epoch on this replica. It refuses an epoch older than
// the one already accepted, and a second node claiming an epoch that already
// has a holder: a term has exactly one writer, which is what lets a follower
// tell a deposed leader from its successor. An empty leaderID leaves the
// holder open for the first node that identifies itself.
//
// It is safe for concurrent use: a replication append and a promotion can
// both be deciding about the same epoch.
func (p *Partition) AcceptLeadership(epoch int64, leaderID string) error {
	p.epochMu.Lock()
	defer p.epochMu.Unlock()
	current := p.epoch.Load()
	if epoch < current {
		return fmt.Errorf("epoch regression: %d < %d", epoch, current)
	}
	holder := leaderID
	if epoch == current {
		if p.epochLeader != "" && leaderID != "" && leaderID != p.epochLeader {
			return fmt.Errorf("epoch %d is already held by %s", epoch, p.epochLeader)
		}
		if holder == "" {
			holder = p.epochLeader
		}
	}
	// Leadership reconciliation re-asserts the current epoch on every tick, and
	// publishes to the partition wait for it. Only a change needs the fsynced
	// write.
	if epoch > 0 && epoch == p.persistedEpoch && holder == p.persistedLeader {
		p.epoch.Store(epoch)
		p.epochLeader = holder
		return nil
	}
	data, err := json.Marshal(leadershipRecord{Epoch: epoch, LeaderID: holder})
	if err != nil {
		return err
	}
	if err := utils.AtomicWriteFile(p.DataDir+"/epoch.json", data, 0600); err != nil {
		return err
	}
	p.epoch.Store(epoch)
	p.epochLeader = holder
	p.persistedEpoch, p.persistedLeader = epoch, holder
	return nil
}

// LogPosition returns the offset and term of the last entry in this replica's
// log: (-1, 0) when it is empty.
func (p *Partition) LogPosition() (lastOffset, lastTerm int64) {
	lastOffset = p.Wal.GetLastOffset()
	if lastOffset < 0 {
		return -1, 0
	}
	if term, err := p.Wal.GetTermForOffset(lastOffset); err == nil {
		lastTerm = term
	}
	return lastOffset, lastTerm
}

// replicationTLSConfig builds the internal replication mTLS config from the
// global node configuration. It returns nil when replication TLS is disabled.
func (pm *PartitionManager) replicationTLSConfig() *replication.MTLSConfig {
	if pm.config == nil {
		return nil
	}
	return &replication.MTLSConfig{
		Enabled:  pm.config.ReplicationTLSEnabled,
		CAFile:   pm.config.ReplicationTLSCAFile,
		CertFile: pm.config.ReplicationTLSCertFile,
		KeyFile:  pm.config.ReplicationTLSKeyFile,
	}
}

// SyncPartitionFromLeader syncs a partition from its leader via bulk snapshot
// install over the internal replication gRPC channel. It ends early when the
// partition is stopped, as it is at a shutdown.
func (pm *PartitionManager) SyncPartitionFromLeader(partitionID int32, leaderAddr string) error {
	pm.rLockSettled(partitionID)
	partition, exists := pm.partitions[partitionID]
	pm.mu.RUnlock()

	if !exists {
		return fmt.Errorf("partition %d not found", partitionID)
	}
	// Get or create follower
	pm.mu.Lock()
	if pm.closing || partition.stopping {
		pm.mu.Unlock()
		return fmt.Errorf("partition %d is closing", partitionID)
	}
	if partition.copying == nil {
		partition.copying, partition.stopCopies = context.WithCancel(context.Background())
	}
	copying := partition.copying
	if partition.Follower == nil {
		partition.Follower = replication.NewFollower(partitionID, partition.Wal, pm.nodeID, pm.replicationTLSConfig())
		partition.Follower.SetDeadLetterSink(func(records []*types.DeadLetterRecord) error {
			return partition.DLQ.ApplyReplica(partitionID, records)
		})
		// A snapshot of a log in lifecycle mode is installed only where the
		// cluster has committed that the partition requires the format. The
		// partition switches before the snapshot replaces its log, and its
		// index is rebuilt from the installed log; both run under ReplicateMu,
		// which is held for the install below.
		partition.Follower.SetLifecycleHooks(LifecycleFormat, func() error {
			if !pm.LifecycleRequired(partitionID) {
				return fmt.Errorf("partition %d does not require the lifecycle format on this node", partitionID)
			}
			return pm.EnableReplicatedLifecycle(partition)
		}, partition.rebuildLifecycleIndex)
		partition.Follower.SetTermStartHook(logcontrol.TermStartFormat, func() error {
			if !pm.TermStartRequired(partitionID) {
				return fmt.Errorf("partition %d does not require the term-start format", partitionID)
			}
			return partition.enableTermStart()
		})
		partition.Follower.SetInstallHook(partition.replaceLog)
	}
	if partition.LifecycleEnabled() || (pm.lifecycleRequired != nil && pm.lifecycleRequired(partitionID)) {
		partition.Follower.SetRecoveryHook(recoverystate.Format, partition.applyRecoverySnapshot)
	}
	pm.mu.Unlock()

	// Perform bulk snapshot install.
	ctx, cancel := context.WithTimeout(copying, 10*time.Minute)
	defer cancel()
	if !partition.holdStores() {
		return fmt.Errorf("partition %d is closing", partitionID)
	}
	defer partition.releaseStores()
	partition.ReplicateMu.Lock()
	defer partition.ReplicateMu.Unlock()
	if partition.IsLeader() {
		return fmt.Errorf("partition %d is led by this node; refusing snapshot install", partitionID)
	}
	// The follower refuses a source that is behind the epoch accepted here.
	partition.Follower.SetLeader(fmt.Sprintf("leader-%d", partitionID), leaderAddr, partition.Epoch())
	if err := partition.Follower.InstallSnapshot(ctx, leaderAddr, partitionID, 0); err != nil {
		return fmt.Errorf("install snapshot from leader %s: %w", leaderAddr, err)
	}
	// This replica now holds a log written up to the source's epoch, and must
	// not take appends from an older leader after a restart either.
	if epoch := partition.Follower.GetEpoch(); epoch > partition.Epoch() {
		if err := partition.PersistEpoch(epoch); err != nil {
			return fmt.Errorf("record epoch %d of installed snapshot: %w", epoch, err)
		}
	}
	// The installed log starts where the source's does; what the source had
	// removed before that was finished.
	if partition.ConsumerGroup != nil {
		if err := partition.ConsumerGroup.SetLogStart(partitionID, partition.Wal.GetFirstOffset()); err != nil {
			return fmt.Errorf("apply log start of installed snapshot: %w", err)
		}
	}
	// And it ends where the source's did: nothing is finished beyond that.
	if err := partition.forgetBeyondLog(partition.Wal.GetNextOffset(), "the installed log ends there"); err != nil {
		return err
	}

	log.Printf("[PARTITION] Partition %d synced from leader %s", partitionID, leaderAddr)
	return nil
}

// PromoteToLeader promotes a local partition to leader and starts replication.
func (pm *PartitionManager) PromoteToLeader(partitionID int32, epoch int64) error {
	return pm.PromoteWithFollowers(partitionID, epoch, nil)
}

// PromoteWithFollowers is PromoteToLeader for a leader whose replicas are known:
// their addresses by node ID. It is connected to all of them before it takes the
// first publish. Followers used to be added after that, one after another, and a
// publish that came in between was refused, or waited for the first of them
// alone, which could be the one that was being filled again.
func (pm *PartitionManager) PromoteWithFollowers(partitionID int32, epoch int64, followers map[string]string) error {
	// Match incoming appends: ReplicateMu precedes the partition's mark and pm.mu.
	// This also serializes term-start appends with ordinary publishes on an
	// already-running leader.
	p, err := pm.GetOrCreateInternalPartition(partitionID, fmt.Sprintf("partition-%d", partitionID))
	if err != nil {
		return err
	}
	p.ReplicateMu.Lock()
	defer p.ReplicateMu.Unlock()
	if epoch <= 0 {
		return fmt.Errorf("leadership epoch must be positive")
	}
	if err := p.promotions.wait(time.Now()); err != nil {
		return err
	}
	pm.lockSettled(partitionID)
	if pm.partitions[partitionID] != p || p.stopping {
		pm.mu.Unlock()
		return fmt.Errorf("partition %d was released during promotion; retry", partitionID)
	}
	// It is not demoted, stopped or released, and takes no publish, before the
	// mark is gone.
	work := pm.settleLocked(partitionID)
	pm.mu.Unlock()
	defer pm.settled(partitionID, work)
	return pm.promote(p, epoch, followers)
}

// promote makes this node the leader of a partition. The caller holds the
// partition's ReplicateMu and has marked it (see settling), and does not hold
// pm.mu. That is taken here only to change what others read under it.
func (pm *PartitionManager) promote(partition *Partition, epoch int64, followers map[string]string) error {
	partitionID := partition.ID
	if pm.TermStartRequired(partitionID) {
		if err := partition.enableTermStart(); err != nil {
			return err
		}
	}
	if pm.LifecycleRequired(partitionID) {
		if err := pm.EnableReplicatedLifecycle(partition); err != nil {
			return err
		}
	}
	// Claim the epoch for this node. If another node already holds it here,
	// this node may not lead until the cluster assigns a newer one.
	if err := partition.AcceptLeadership(epoch, pm.nodeID); err != nil {
		return err
	}
	if partition.ReplLeader != nil {
		partition.leader.Store(true)
		// Propagate the epoch into the replication leader so its outgoing Append
		// RPCs carry the true term. Without this the leader keeps the epoch it was
		// created with (1) forever, so a genuinely-stale leader and a new leader
		// both advertise term 1 and the follower's stale-term fence can't tell them
		// apart — the split-brain guard is defeated.
		partition.ReplLeader.SetEpoch(epoch)
		if err := partition.ensureTermStart(epoch); err != nil {
			pm.mu.Lock()
			pm.demoteLocked(partition)
			pm.mu.Unlock()
			return err
		}
		return nil
	}

	// From here on this log is the partition's. What it does not hold was
	// never finished, whatever a former leader's progress said about offsets
	// this replica did not get to.
	if !partition.IsLeader() {
		if err := partition.forgetBeyondLog(partition.Wal.GetNextOffset(), "this replica leads from there"); err != nil {
			return err
		}
	}
	if err := pm.replayForPromotion(partition); err != nil {
		partition.promotions.note(time.Now(), err)
		return err
	}
	if pm.config.ReplicationFactor <= 1 {
		partition.DedupStore.Wake()
		partition.leader.Store(true)
		partition.wakeFeed()
		return nil
	}
	// The third argument is the reconnect tick, not the RPC deadline: 0 keeps
	// the leader's default so a dropped follower is redialed promptly.
	leader := replication.NewLeader(partitionID, int32(pm.config.ReplicationBatchSize), 0, partition.Wal, pm.config.MinInSyncReplicas, pm.nodeID, pm.replicationTLSConfig())
	leader.SetReplicateTimeout(pm.config.ReplicationTimeout)
	leader.SetEpoch(epoch) // advertise the real cluster epoch on the wire, not the default 1
	if partition.eventIndex() != nil {
		// Lifecycle records go to followers only through the versioned append.
		leader.SetLifecycleFormat(LifecycleFormat)
	}
	// Followers receive this group progress so a failover does not redeliver
	// what consumers already finished.
	consumerGroup := partition.ConsumerGroup
	leader.SetProgressPageSource(consumerGroup.ProgressVersion, func(cursor types.ProgressCursor) ([]*types.ConsumerGroupProgress, types.ProgressCursor, bool, error) {
		return consumerGroup.ExportProgressPage(partitionID, cursor)
	})
	// Followers that hold the progress are sent what changes, not all of it
	// again. What this node recorded while it did not lead is not in its
	// journal, so every follower takes the full copy first.
	consumerGroup.ResetProgressJournal(partitionID)
	leader.SetProgressDeltaSource(func(since uint64) ([]*types.ConsumerGroupProgress, uint64, bool) {
		return consumerGroup.ExportProgressDelta(partitionID, since)
	})
	leader.SetDeadLetterSource(partition.DLQ.Version, partition.DLQ.ExportPage)
	leader.SetGroupDeletionSource(consumerGroup.DeletionVersion, consumerGroup.DeletedGroups)
	// A publish whose replication failed is finished once catch-up has taken
	// its events to a quorum, even if nobody retries it.
	leader.SetQuorumObserver(func(offset int64) {
		if err := partition.AcceptThrough(offset); err != nil {
			log.Printf("[PARTITION] Partition %d: accepting replicated publishes up to offset %d failed: %v", partitionID, offset, err)
		}
		partition.wakeFeed()
	})
	// Followers also learn how far the change feed has got, so that the one
	// that takes over continues it instead of repeating or skipping events.
	leader.SetChangeFeedSource(partition.ChangeFeedPosition)
	// A follower that answers for a newer term has a newer leader. This node
	// stops leading then, without waiting to hear of it from the cluster.
	leader.SetSupersededObserver(func(term int64) {
		go pm.stepDownFor(partitionID, leader, term)
	})
	pm.setReplLeader(partition, leader)
	if err := partition.ensureTermStart(epoch); err != nil {
		pm.setReplLeader(partition, nil)
		leader.Stop()
		return err
	}
	for _, id := range slices.Sorted(maps.Keys(followers)) {
		// It fails only for a leader that is stopped, and nobody else has this one.
		if err := addFollower(leader, partitionID, id, followers[id]); err != nil {
			log.Printf("[PARTITION] Partition %d: %v", partitionID, err)
		}
	}
	leader.Start()
	partition.replQuorum.Store(leader)
	partition.DedupStore.Wake()
	partition.leader.Store(true)
	partition.wakeFeed()

	log.Printf("[PARTITION] Partition %d promoted to leader (epoch=%d)", partitionID, epoch)
	return nil
}

// setReplLeader is for a promotion, which reads the field without pm.mu:
// nothing else changes it while the partition is marked.
func (pm *PartitionManager) setReplLeader(partition *Partition, leader *replication.Leader) {
	pm.mu.Lock()
	partition.ReplLeader = leader
	pm.mu.Unlock()
}

// replayForPromotion starts a partition that is not running yet, and has one
// that is about to lead know the message IDs in its log. The timers of the
// events in it follow in the background (loadTimers).
func (pm *PartitionManager) replayForPromotion(partition *Partition) error {
	wasStarted := partition.started
	if wasStarted && partition.IsLeader() {
		return nil
	}
	defer pm.walkLog()()
	if !wasStarted {
		if err := pm.startPartitionInternal(partition); err != nil {
			return err
		}
	}
	if partition.IsLeader() {
		return nil
	}
	// A start has recovered the message IDs, and loads the timers unless the
	// partition is replicated: both are needed here only for a partition that
	// was running.
	if wasStarted {
		if err := pm.recoverDedup(partition); err != nil {
			return err
		}
	}
	if err := partition.GetReplayError(); err != nil {
		return err
	}
	if wasStarted || partition.replicated {
		return pm.loadTimers(partition)
	}
	return nil
}

// AddFollower adds a follower to a local leader partition.
func (pm *PartitionManager) AddFollower(partitionID int32, followerID string, followerAddr string) error {
	pm.rLockSettled(partitionID)
	partition, exists := pm.partitions[partitionID]
	pm.mu.RUnlock()

	if !exists {
		return fmt.Errorf("partition %d not found", partitionID)
	}

	leader := partition.ReplicationLeader()
	if leader == nil {
		return fmt.Errorf("partition %d is not a leader", partitionID)
	}

	return addFollower(leader, partitionID, followerID, followerAddr)
}

func addFollower(leader *replication.Leader, partitionID int32, followerID, followerAddr string) error {
	// The cluster's reconcile loop calls this every few seconds for every
	// follower; only one that is new is worth a line in the log.
	known := slices.Contains(leader.FollowerIDs(), followerID)
	if err := leader.AddFollower(followerID, followerAddr); err != nil {
		return fmt.Errorf("add follower %s: %w", followerID, err)
	}

	if !known {
		log.Printf("[PARTITION] Follower %s added to partition %d", followerID, partitionID)
	}
	return nil
}

// RetainFollowers stops a leading partition replicating to every follower
// whose ID is not in keep. A partition this node does not lead has none.
func (pm *PartitionManager) RetainFollowers(partitionID int32, keep []string) error {
	pm.rLockSettled(partitionID)
	partition, exists := pm.partitions[partitionID]
	pm.mu.RUnlock()
	if !exists {
		return nil
	}
	leader := partition.ReplicationLeader()
	if leader == nil {
		return nil
	}
	for _, id := range leader.FollowerIDs() {
		if slices.Contains(keep, id) {
			continue
		}
		if err := leader.RemoveFollower(id); err != nil {
			return fmt.Errorf("remove follower %s: %w", id, err)
		}
		log.Printf("[PARTITION] Follower %s removed from partition %d: it is no longer a replica", id, partitionID)
	}
	return nil
}

// DemoteFromLeader demotes a local partition from leader.
func (pm *PartitionManager) DemoteFromLeader(partitionID int32) error {
	pm.lockSettled(partitionID)
	defer pm.mu.Unlock()

	partition, exists := pm.partitions[partitionID]
	if !exists {
		return fmt.Errorf("partition %d not found", partitionID)
	}
	pm.demoteLocked(partition)
	return nil
}

// demoteLocked stops a partition leading. The caller holds pm.mu.
func (pm *PartitionManager) demoteLocked(partition *Partition) {
	if !partition.IsLeader() && partition.ReplLeader == nil {
		return // reconciliation calls this for every partition it does not lead
	}

	// Not leading comes first. What follows forgets which entries were never
	// accepted, and the change feed must see that this node stopped leading
	// before it can see that.
	partition.leader.Store(false)
	if partition.ReplLeader != nil {
		partition.ReplLeader.Stop()
		partition.ReplLeader = nil
	}
	partition.replQuorum.Store(nil)
	// The new leader decides what becomes of this node's unreplicated tail.
	partition.dropHeld()
	if partition.Dispatcher != nil {
		// The new leader has the dead letters that were asked for, but not that
		// they were.
		partition.Dispatcher.StopRedeliveries()
	}
	// Nothing is delivered from here until this node leads again, and then
	// the log is scheduled anew: it may not be the same log by then.
	if err := partition.resetSchedule(); err != nil {
		log.Printf("[PARTITION] Partition %d: clearing the schedule on demotion failed: %v", partition.ID, err)
	}
	if partition.replicated {
		partition.DedupStore.Rest()
	}

	log.Printf("[PARTITION] Partition %d demoted from leader", partition.ID)
}

// stepDownFor stops this node leading a partition after a follower answered
// leader for a newer term than this node's. The term is recorded first, which is what keeps
// this node from being promoted again under the one it had: the cluster's
// records here may go on naming it leader for a moment.
func (pm *PartitionManager) stepDownFor(partitionID int32, leader *replication.Leader, term int64) {
	pm.lockSettled(partitionID)
	defer pm.mu.Unlock()

	partition, exists := pm.partitions[partitionID]
	if !exists || partition.ReplLeader != leader {
		return // demoted, or promoted anew, in the meantime
	}
	if err := partition.PersistEpoch(term); err != nil {
		log.Printf("[PARTITION] Partition %d: recording term %d of the leader that replaced this node failed: %v", partitionID, term, err)
	}
	log.Printf("[PARTITION] Partition %d has a leader of term %d; this node stops leading it", partitionID, term)
	pm.demoteLocked(partition)
}

// ReplicaPosition describes where a replica's log ends.
type ReplicaPosition struct {
	// Found is false when the node holds no data for the partition.
	Found bool
	// LastOffset and LastTerm identify the last log entry (-1, 0 when empty).
	LastOffset int64
	LastTerm   int64
	// Epoch is the highest leadership epoch the replica has accepted.
	Epoch int64
	// AcceptingWrites is true while the node serves publishes as leader.
	AcceptingWrites bool
	// LogStart is the offset of the first entry the log holds (0 from a node
	// that does not report it).
	LogStart int64
	// ProgressFollowers are the followers that hold this node's consumer
	// progress, when it leads the partition and ProgressReported is set (see
	// replication.Leader.ProgressFollowers).
	ProgressReported  bool
	ProgressFollowers []string
	// MetadataIndex is how far the node has applied the cluster metadata: the
	// index of the last change, -1 while it knows that it is behind, and 0
	// from a node that does not report it.
	MetadataIndex int64
	// IDsNext is the offset after the last entry whose message ID, with those
	// before it, the replica has recorded; -1 while it does not know, and 0
	// from a node that does not report it.
	IDsNext int64
	// IDsMissing is above zero while the replica is about to get IDs of entries
	// that were removed from the log: one more than the number of parts it has
	// been sent so far.
	IDsMissing int64
}

// SetMetadataIndex supplies what position replies say of how far this node has
// applied the cluster metadata.
func (pm *PartitionManager) SetMetadataIndex(index func() int64) {
	pm.mu.Lock()
	pm.metadataIndex = index
	pm.mu.Unlock()
}

// ReplicaMetadataIndex asks the node at addr ("" for this node) how far it has
// applied the cluster metadata (see ReplicaPosition.MetadataIndex). It is told
// with the position of a partition, whichever that is.
func (pm *PartitionManager) ReplicaMetadataIndex(ctx context.Context, addr string, partitionID int32) (int64, error) {
	if addr == "" {
		return pm.LocalReplicaPosition(partitionID).MetadataIndex, nil
	}
	position, err := pm.RemoteReplicaPosition(ctx, addr, partitionID)
	return position.MetadataIndex, err
}

// ReplicaRecordedIDs asks the node at addr ("" for this node) up to which entry
// of a partition's log it has recorded the message IDs (see
// ReplicaPosition.IDsNext), which entries its log holds, and whether it waits
// for IDs of earlier ones (see ReplicaPosition.IDsMissing).
func (pm *PartitionManager) ReplicaRecordedIDs(ctx context.Context, addr string, partitionID int32) (next, first, last, missing int64, err error) {
	var position ReplicaPosition
	if addr == "" {
		position = pm.LocalReplicaPosition(partitionID)
	} else if position, err = pm.RemoteReplicaPosition(ctx, addr, partitionID); err != nil {
		return 0, 0, -1, 0, err
	}
	return position.IDsNext, position.LogStart, position.LastOffset, position.IDsMissing, nil
}

// SetWritableCheck supplies the cluster's view of whether this node may accept
// publishes for a partition. Without it every led partition counts as writable.
func (pm *PartitionManager) SetWritableCheck(writable func(partitionID int32) bool) {
	pm.mu.Lock()
	pm.writable = writable
	pm.mu.Unlock()
}

// LocalReplicaPosition reports this node's log position for a partition.
//
// AcceptingWrites is false only when the node could not extend the log any
// more: it does not lead the partition, or the cluster has stopped it from
// taking publishes and none is still in flight. Publishes announce themselves
// before they check writability, so that answer is final until the node is
// made writable again, and the position returned with it is where the log
// ends. Only the start record of a later epoch can still follow, which a leader
// appends when it hears of that, although it takes no publishes.
func (pm *PartitionManager) LocalReplicaPosition(partitionID int32) ReplicaPosition {
	pm.rLockSettled(partitionID)
	partition, exists := pm.partitions[partitionID]
	writable, metadataIndex := pm.writable, pm.metadataIndex
	pm.mu.RUnlock()
	metadata := int64(0)
	if metadataIndex != nil {
		metadata = metadataIndex()
	}
	if !exists && pm.partitionOnDisk(partitionID) {
		// After a restart a node holds its partitions on disk until something
		// uses them. Answering "nothing here" for those would let an election
		// pass over the most complete replica, and would hide the epoch a
		// restored replica has accepted.
		loaded, err := pm.GetOrCreateInternalPartition(partitionID, fmt.Sprintf("partition-%d", partitionID))
		if err != nil {
			log.Printf("[PARTITION] Partition %d is on disk but could not be loaded to report its position: %v", partitionID, err)
		} else {
			partition, exists = loaded, true
		}
	}
	if !exists || partition.Wal == nil {
		return ReplicaPosition{LastOffset: -1, MetadataIndex: metadata}
	}
	// Order matters: writability first, then publishes in flight.
	accepting := partition.IsLeader()
	if accepting && writable != nil && !writable(partitionID) {
		accepting = partition.publishing.Load() > 0
	}
	lastOffset, lastTerm := partition.LogPosition()
	position := ReplicaPosition{
		Found:           true,
		LastOffset:      lastOffset,
		LastTerm:        lastTerm,
		Epoch:           partition.Epoch(),
		AcceptingWrites: accepting,
		LogStart:        partition.Wal.GetFirstOffset(),
		MetadataIndex:   metadata,
		IDsNext:         partition.dedupNext.Load(),
		IDsMissing:      partition.idsMissing.Load(),
	}
	if leader := partition.replQuorum.Load(); leader != nil && partition.IsLeader() {
		position.ProgressFollowers, position.ProgressReported = leader.ProgressFollowers()
	}
	return position
}

// LeaderProgressFollowers asks the node at addr ("" for this node), which
// leads the partition, which of its followers hold its consumer progress.
// reported is false when it does not lead the partition or is a build that
// does not say; nothing is known then.
func (pm *PartitionManager) LeaderProgressFollowers(ctx context.Context, addr string, partitionID int32) (reported bool, followers []string, err error) {
	var position ReplicaPosition
	if addr == "" {
		position = pm.LocalReplicaPosition(partitionID)
	} else if position, err = pm.RemoteReplicaPosition(ctx, addr, partitionID); err != nil {
		return false, nil, err
	}
	return position.ProgressReported, position.ProgressFollowers, nil
}

// SetSnapshotCatchUp lets the replication handler ask for a snapshot of a
// partition's log when an append from its leader shows this replica lacking
// at least threshold entries and half of the leader's log (see
// replication.NeedsSnapshot). request starts the copy and reports whether one
// is running; the handler then turns the append away.
func (pm *PartitionManager) SetSnapshotCatchUp(threshold int64, request func(partitionID int32, leaderID string) bool) {
	pm.mu.Lock()
	defer pm.mu.Unlock()
	pm.snapshotThreshold, pm.snapshotRequest = threshold, request
}

// SnapshotCatchUp returns what SetSnapshotCatchUp set (0 and nil without it).
func (pm *PartitionManager) SnapshotCatchUp() (int64, func(partitionID int32, leaderID string) bool) {
	pm.mu.RLock()
	defer pm.mu.RUnlock()
	return pm.snapshotThreshold, pm.snapshotRequest
}

// ReplicaLogRange returns where the log of the replica on the node at addr
// starts and ends ("" for this node): the first offset it holds and its last
// (-1 when empty). found is false when the node holds no data for the
// partition.
func (pm *PartitionManager) ReplicaLogRange(ctx context.Context, addr string, partitionID int32) (found bool, start, last int64, err error) {
	position := pm.LocalReplicaPosition(partitionID)
	if addr != "" {
		if position, err = pm.RemoteReplicaPosition(ctx, addr, partitionID); err != nil {
			return false, 0, -1, err
		}
	}
	return position.Found, position.LogStart, position.LastOffset, nil
}

// partitionOnDisk reports whether this node has a directory for the
// partition, whether or not it is loaded.
func (pm *PartitionManager) partitionOnDisk(partitionID int32) bool {
	info, err := os.Stat(fmt.Sprintf("%s/partitions/%d", pm.config.DataDir, partitionID))
	return err == nil && info.IsDir()
}

// FenceLocalReplica has this node's replica of a partition accept no leader
// of an epoch below epoch any more, and returns where its log ends once that
// holds. It is what an election asks of every replica it counts on.
//
// An election replaces a leader that the node deciding it cannot reach. That
// leader may be running all the same, and reach other replicas: it then goes
// on getting its publishes confirmed by them, and acknowledges them, until
// its successor's first request tells them of the new epoch. What it wrote in
// between is not in the log the election chose, and is removed. Recording the
// epoch here, before the position is read and under the lock that appends
// take, closes that: nothing of an older leader arrives after the answer.
//
// A replica without the partition is given an empty one, so that it has an
// epoch to hold: otherwise the old leader could still fill it and count it.
func (pm *PartitionManager) FenceLocalReplica(partitionID int32, epoch int64) (ReplicaPosition, error) {
	p, err := pm.GetOrCreateInternalPartition(partitionID, fmt.Sprintf("partition-%d", partitionID))
	if err != nil {
		return ReplicaPosition{}, err
	}
	p.ReplicateMu.Lock()
	defer p.ReplicateMu.Unlock()
	if epoch > p.Epoch() {
		if p.IsLeader() {
			// This node is the leader being replaced.
			if err := pm.DemoteFromLeader(partitionID); err != nil {
				return ReplicaPosition{}, fmt.Errorf("step down for epoch %d: %w", epoch, err)
			}
		}
		if err := p.PersistEpoch(epoch); err != nil {
			return ReplicaPosition{}, err
		}
	}
	return pm.LocalReplicaPosition(partitionID), nil
}

// FencedReplicaLogPosition is ReplicaLogPosition for an election: the replica
// first stops accepting leaders of an epoch below fenceEpoch (see
// FenceLocalReplica).
func (pm *PartitionManager) FencedReplicaLogPosition(ctx context.Context, addr string, partitionID int32, fenceEpoch int64) (found bool, lastOffset, lastTerm, epoch int64, acceptingWrites bool, err error) {
	var position ReplicaPosition
	if addr == "" {
		position, err = pm.FenceLocalReplica(partitionID, fenceEpoch)
	} else {
		position, err = pm.remoteReplicaPosition(ctx, addr, partitionID, fenceEpoch)
	}
	if err != nil {
		return false, -1, 0, 0, false, err
	}
	return position.Found, position.LastOffset, position.LastTerm, position.Epoch, position.AcceptingWrites, nil
}

// ReplicaLogPosition returns the log position of the replica on the node at
// addr, or of this node when addr is empty. It is what the cluster uses to
// elect the most complete replica and to check a handoff target.
func (pm *PartitionManager) ReplicaLogPosition(ctx context.Context, addr string, partitionID int32) (found bool, lastOffset, lastTerm, epoch int64, acceptingWrites bool, err error) {
	position := pm.LocalReplicaPosition(partitionID)
	if addr != "" {
		if position, err = pm.RemoteReplicaPosition(ctx, addr, partitionID); err != nil {
			return false, -1, 0, 0, false, err
		}
	}
	return position.Found, position.LastOffset, position.LastTerm, position.Epoch, position.AcceptingWrites, nil
}

// RemoteReplicaPosition asks the node at addr for its log position.
func (pm *PartitionManager) RemoteReplicaPosition(ctx context.Context, addr string, partitionID int32) (ReplicaPosition, error) {
	return pm.remoteReplicaPosition(ctx, addr, partitionID, 0)
}

func (pm *PartitionManager) remoteReplicaPosition(ctx context.Context, addr string, partitionID int32, fenceEpoch int64) (ReplicaPosition, error) {
	resp, err := pm.peers.Position(ctx, addr, partitionID, fenceEpoch, pm.replicationTLSConfig())
	if err != nil {
		return ReplicaPosition{}, err
	}
	return ReplicaPosition{
		Found:           resp.GetFound(),
		LastOffset:      resp.GetLastOffset(),
		LastTerm:        resp.GetLastTerm(),
		Epoch:           resp.GetEpoch(),
		AcceptingWrites: resp.GetAcceptingWrites(),
		LogStart:        resp.GetLogStart(),

		ProgressReported:  resp.GetProgressReported(),
		ProgressFollowers: resp.GetProgressFollowers(),
		MetadataIndex:     resp.GetMetadataIndex(),
		IDsNext:           resp.GetMessageIdsNext(),
		IDsMissing:        resp.GetMessageIdsMissing(),
	}, nil
}

// GetPartitionEpoch returns the cluster epoch for a partition.
func (pm *PartitionManager) GetPartitionEpoch(partitionID int32) int64 {
	pm.rLockSettled(partitionID)
	defer pm.mu.RUnlock()

	if partition, exists := pm.partitions[partitionID]; exists {
		return partition.Epoch()
	}
	return 0
}

// ReplicationRequired reports whether publish acknowledgement needs an active
// local replication leader. A missing leader must never silently use the RF=1
// WAL fast path when replication is configured.
func (pm *PartitionManager) ReplicationRequired() bool {
	return pm.config.ReplicationFactor > 1 || pm.config.MinInSyncReplicas > 1
}
