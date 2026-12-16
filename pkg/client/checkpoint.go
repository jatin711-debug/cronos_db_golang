package client

import (
	"context"
	"fmt"
	"sync"
)

type checkpointKey struct {
	consumerGroup string
	topic         string
	partitionID   int32
}

// MemoryCheckpointStore stores consumer resume offsets in process memory. What
// a consumer saves is the group's completion floor on the partition, as the
// server reports it: every offset below it is complete.
// Offsets are not durable across process restarts; use a custom store for that.
type MemoryCheckpointStore struct {
	mu      sync.RWMutex
	offsets map[checkpointKey]int64
}

// NewMemoryCheckpointStore creates an empty process-local checkpoint store.
func NewMemoryCheckpointStore() *MemoryCheckpointStore {
	return &MemoryCheckpointStore{
		offsets: make(map[checkpointKey]int64),
	}
}

// LoadOffset returns the last saved floor for the group/topic/partition.
// If no checkpoint exists it returns (-1, nil).
func (s *MemoryCheckpointStore) LoadOffset(_ context.Context, consumerGroup string, topic string, partitionID int32) (int64, error) {
	key := checkpointKey{consumerGroup: consumerGroup, topic: topic, partitionID: partitionID}
	s.mu.RLock()
	defer s.mu.RUnlock()
	offset, ok := s.offsets[key]
	if !ok {
		return -1, nil
	}
	return offset, nil
}

// SaveOffset records the floor (nextOffset) for the group/topic/partition.
// A negative value is an error. Saves that would move the offset backward are ignored (monotonic progress).
func (s *MemoryCheckpointStore) SaveOffset(_ context.Context, consumerGroup string, topic string, partitionID int32, nextOffset int64) error {
	if nextOffset < 0 {
		return fmt.Errorf("next_offset must be >= 0")
	}
	key := checkpointKey{consumerGroup: consumerGroup, topic: topic, partitionID: partitionID}
	s.mu.Lock()
	defer s.mu.Unlock()
	current, ok := s.offsets[key]
	if ok && nextOffset < current {
		return nil
	}
	s.offsets[key] = nextOffset
	return nil
}
