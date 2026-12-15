package partition

import (
	"context"
	"fmt"
	"sort"

	"github.com/jatin711-debug/cronos_db_golang/internal/replication"
)

// GetStats returns aggregate partition manager statistics.
func (pm *PartitionManager) GetStats() *PartitionManagerStats {
	pm.mu.RLock()
	defer pm.mu.RUnlock()

	return &PartitionManagerStats{
		TotalPartitions:  int64(len(pm.partitions)),
		LeaderPartitions: pm.countLeaderPartitions(),
		ActivePartitions: int64(len(pm.partitions)), // Simplified
	}
}

// countLeaderPartitions counts leader partitions
func (pm *PartitionManager) countLeaderPartitions() int64 {
	var count int64
	for _, partition := range pm.partitions {
		if partition.IsLeader() {
			count++
		}
	}
	return count
}

// PartitionManagerStats holds aggregate counts for monitoring.
type PartitionManagerStats struct {
	// TotalPartitions is the number of local partitions currently loaded.
	TotalPartitions int64
	// LeaderPartitions is how many of those partitions this node leads.
	LeaderPartitions int64
	// ActivePartitions is currently equal to TotalPartitions (all loaded are active).
	ActivePartitions int64
}

// GetPartitionReplicaOffsets returns the latest high-watermark offsets for a partition's
// replicas, including the local WAL high watermark for this node if it leads the partition.
func (pm *PartitionManager) GetPartitionReplicaOffsets(partitionID int32) map[string]int64 {
	pm.mu.RLock()
	defer pm.mu.RUnlock()

	partition, exists := pm.partitions[partitionID]
	if !exists || partition == nil {
		return nil
	}

	offsets := make(map[string]int64)
	if partition.Wal != nil {
		// Local replica offset is the WAL high watermark (last durable offset).
		offsets[pm.nodeID] = partition.Wal.GetHighWatermark()
	}
	if partition.ReplLeader != nil {
		for followerID, offset := range partition.ReplLeader.GetFollowerOffsets() {
			offsets[followerID] = offset
		}
	}
	return offsets
}

// GetPartitionInSyncReplicas returns the IDs of replicas currently in the ISR
// for a locally-led partition, including the leader itself.
func (pm *PartitionManager) GetPartitionInSyncReplicas(partitionID int32) []string {
	pm.mu.RLock()
	defer pm.mu.RUnlock()

	partition, exists := pm.partitions[partitionID]
	if !exists || partition == nil || partition.ReplLeader == nil {
		return nil
	}

	isr := []string{pm.nodeID}
	for _, id := range partition.ReplLeader.GetInSyncReplicas() {
		if id != pm.nodeID {
			isr = append(isr, id)
		}
	}
	return isr
}

// LeaderReport is what the leader of a partition knows of its replicas.
type LeaderReport struct {
	// PartitionID is the partition the report is about.
	PartitionID int32
	// Epoch is the leadership epoch the partition is held at.
	Epoch int64
	// InSyncReplicas lists the leader and the followers that are connected
	// and in sync.
	InSyncReplicas []string
	// ReplicaOffsets holds the end of the leader's log for the leader, and
	// what each follower has confirmed for the others.
	ReplicaOffsets map[string]int64
}

// NodeID returns the ID of the node this manager holds partitions for.
func (pm *PartitionManager) NodeID() string {
	return pm.nodeID
}

// LeaderReports returns a LeaderReport for every partition this node leads.
// The cluster state records which node leads a partition, but only that node
// knows which of the other replicas keep up with it.
func (pm *PartitionManager) LeaderReports() []LeaderReport {
	pm.mu.RLock()
	var reports []LeaderReport
	for id, p := range pm.partitions {
		if p != nil && p.IsLeader() {
			reports = append(reports, LeaderReport{PartitionID: id, Epoch: p.Epoch()})
		}
	}
	pm.mu.RUnlock()

	for i := range reports {
		report := &reports[i]
		report.ReplicaOffsets = pm.GetPartitionReplicaOffsets(report.PartitionID)
		report.InSyncReplicas = pm.GetPartitionInSyncReplicas(report.PartitionID)
		if len(report.InSyncReplicas) == 0 {
			// A partition without followers, at a replication factor of one.
			report.InSyncReplicas = []string{pm.nodeID}
		}
	}
	sort.Slice(reports, func(i, j int) bool { return reports[i].PartitionID < reports[j].PartitionID })
	return reports
}

// RemoteLeaderReports asks the node at addr for the LeaderReport of every
// partition it leads. It returns the node ID the reports came with.
func (pm *PartitionManager) RemoteLeaderReports(ctx context.Context, addr string) (string, []LeaderReport, error) {
	resp, err := replication.QueryLeaderReport(ctx, addr, pm.replicationTLSConfig())
	if err != nil {
		return "", nil, err
	}
	reports := make([]LeaderReport, 0, len(resp.GetPartitions()))
	for _, p := range resp.GetPartitions() {
		reports = append(reports, LeaderReport{
			PartitionID:    p.GetPartitionId(),
			Epoch:          p.GetEpoch(),
			InSyncReplicas: p.GetInSyncReplicas(),
			ReplicaOffsets: p.GetReplicaOffsets(),
		})
	}
	return resp.GetNodeId(), reports, nil
}

// PartitionLoadStatus exposes backpressure and queue-depth signals for a partition.
type PartitionLoadStatus struct {
	// PartitionID is the partition these metrics describe.
	PartitionID int32
	// ReadyQueueDepth is events waiting in the scheduler ready queue.
	ReadyQueueDepth int64
	// TimingWheelDepth is events still waiting in the timing wheel.
	TimingWheelDepth int64
	// InFlightDeliveries is active delivery attempts not yet acked/failed.
	InFlightDeliveries int64
	// DLQSize is the number of entries in the dead-letter queue.
	DLQSize int64
	// CanAccept is false when admission control would reject a new publish.
	CanAccept bool
}

// GetLoadStatus returns backpressure metrics for a partition.
func (pm *PartitionManager) GetLoadStatus(partitionID int32) (*PartitionLoadStatus, error) {
	pm.mu.RLock()
	partition, exists := pm.partitions[partitionID]
	pm.mu.RUnlock()

	if !exists {
		return nil, fmt.Errorf("partition %d not found", partitionID)
	}

	status := &PartitionLoadStatus{
		PartitionID:      partitionID,
		ReadyQueueDepth:  partition.Scheduler.GetReadyQueueDepth(),
		TimingWheelDepth: partition.Scheduler.GetTimingWheelDepth(),
		CanAccept:        pm.CanAccept(partitionID),
	}

	if partition.Dispatcher != nil {
		stats := partition.Dispatcher.GetStats()
		status.InFlightDeliveries = stats.ActiveDeliveries
		status.DLQSize = stats.DLQSize
	}

	return status, nil
}
