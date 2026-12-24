package partition

import (
	"fmt"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"github.com/jatin711-debug/cronos_db_golang/pkg/utils"
)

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
	pm.rLockSettled(partitionID)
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
	partition, _, err := pm.openPartition(partitionID, topic, true)
	if err != nil {
		return nil, err
	}
	return pm.toTypesPartition(partition), nil
}

// GetPartitionForKey gets partition for a key using hash-based distribution.
// It uses the same SHA-256 hash algorithm as the cluster router so that all
// nodes agree on which partition owns a given key. The partition ID is
// derived from key hash modulo PartitionCount (not len(pm.partitions)),
// ensuring stable routing regardless of how many partitions are currently
// created on this node.
func (pm *PartitionManager) GetPartitionForKey(key string) (*types.Partition, error) {
	partitionID := pm.GetPartitionIDForKey(key)
	partition, _, err := pm.openPartition(partitionID, key, true)
	if err != nil {
		return nil, err
	}
	return pm.toTypesPartition(partition), nil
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
	pm.rLockSettled(p.ID)
	defer pm.mu.RUnlock()
	if pm.partitions[p.ID] != p || p.stopping {
		return 0, fmt.Errorf("partition %d is stopping or was released before publish", p.ID)
	}
	return p.BeginPublish(), nil
}
