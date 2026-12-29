package consumer

import (
	"encoding/binary"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

// A deleted group leaves a marker behind: its name and when it was deleted.
//
// Progress is copied to the followers of a partition as what is there, and a
// follower creates a group it does not know. Without a marker, a follower
// that was away when a group was deleted would keep it, retention would go on
// waiting for it there, and once elected it would give the group back to
// everyone. So the leader tells each follower which groups are gone, before any
// progress, and a follower that comes to lead tells the next ones.
//
// The time a group was created (types.ConsumerGroup.CreatedTS) tells it from an
// earlier one of its name: a marker covers what was created up to the time it
// names. Both times come from the leader, and a group that is created after a
// deletion is always given a later time, whatever the clocks say.
//
// What a partition's leader holds counts. A follower that has a marker for a
// group which its leader has all the same drops the marker: the deletion was
// made by a leader that had been replaced already, or the leader never heard
// of it.

const (
	deletedGroupKeyPrefix = "gdel:"
	// A marker is dropped after deletedGroupKeep, or when there are more than
	// maxDeletedGroups. A replica that is away for longer and then leads can
	// bring the group back.
	deletedGroupKeep = 30 * 24 * time.Hour
	maxDeletedGroups = 10_000
)

var (
	// ErrGroupNotFound is returned for a group that the partition does not hold.
	ErrGroupNotFound = errors.New("consumer group not found")
)

func deletedGroupKey(groupID string) []byte {
	return append([]byte(deletedGroupKeyPrefix), groupID...)
}

// createdAfterDeletionLocked returns the creation time for a new group: now,
// and after the deletion of an earlier group of its name. The caller holds g.mu.
func (g *GroupManager) createdAfterDeletionLocked(groupID string) int64 {
	created := time.Now().UnixMilli()
	if deleted, ok := g.deleted[groupID]; ok {
		created = max(created, deleted+1)
	}
	return created
}

// loadDeletedGroups takes over the markers read from the store. The groups are
// loaded already.
func (g *GroupManager) loadDeletedGroups(deleted map[string]int64) {
	if len(deleted) == 0 {
		return
	}
	g.deleted = deleted
	g.deletionVersion.Add(1)
	for id, at := range deleted {
		// A marker and the removal of its group are one write, so a group that
		// is there was created later. A build that knows no markers, run in
		// between, does not see to the times.
		if group := g.groups[id]; group != nil && group.CreatedTS <= at {
			group.CreatedTS = at + 1
			g.persistGroup(group)
		}
	}
}

// DeleteGroup deletes a consumer group and its progress, durably, and leaves a
// marker for the followers. A group created later under the same name starts
// afresh. The caller sees to it that nobody consumes for the group.
func (g *GroupManager) DeleteGroup(groupID string) error {
	g.commitMu.Lock()
	defer g.commitMu.Unlock()
	g.mu.Lock()
	defer g.mu.Unlock()

	group, exists := g.groups[groupID]
	if !exists {
		return fmt.Errorf("group %s: %w", groupID, ErrGroupNotFound)
	}
	return g.removeGroupsLocked(map[string]int64{groupID: max(time.Now().UnixMilli(), group.CreatedTS)})
}

// ApplyReplicatedDeletions removes the groups that the partition's leader has
// deleted. It is durable when it returns.
func (g *GroupManager) ApplyReplicatedDeletions(deleted []*types.DeletedConsumerGroup) error {
	g.commitMu.Lock()
	defer g.commitMu.Unlock()
	g.mu.Lock()
	defer g.mu.Unlock()

	news := make(map[string]int64)
	for _, d := range deleted {
		if err := ValidateGroupID(d.GetGroupId()); err != nil {
			return err
		}
		if at, known := g.deleted[d.GetGroupId()]; !known || at < d.GetDeletedTs() {
			news[d.GetGroupId()] = d.GetDeletedTs()
		}
	}
	return g.removeGroupsLocked(news)
}

// removeGroupsLocked records that groups were deleted at the given times, and
// removes those among them that were created before. The caller holds commitMu
// and g.mu, the latter across a synced write: otherwise a member that joins
// meanwhile would store the group again behind the deletion.
func (g *GroupManager) removeGroupsLocked(deleted map[string]int64) error {
	if len(deleted) == 0 {
		return nil
	}
	var gone []*types.ConsumerGroup
	for id, at := range deleted {
		if group := g.groups[id]; group != nil && group.CreatedTS <= at {
			gone = append(gone, group)
		}
	}
	if g.offsetStore != nil {
		if err := g.offsetStore.deleteGroups(gone, deleted); err != nil {
			for _, group := range gone {
				g.persistGroup(group) // what was not written yet was dropped
			}
			return fmt.Errorf("delete consumer groups: %w", err)
		}
	}

	names := make(map[string]bool, len(gone))
	for _, group := range gone {
		names[group.GroupID] = true
		delete(g.groups, group.GroupID)
		for partitionID := range group.CommittedOffsets {
			prefix := completionPrefix(group.GroupID, partitionID)
			delete(g.sets, prefix)
			delete(g.floors, prefix)
			g.completedMaxMu.Lock()
			delete(g.completedMax, prefix)
			delete(g.completedRaised, prefix)
			g.completedMaxMu.Unlock()
		}
	}
	g.journal.forgetGroups(names)
	if g.deleted == nil {
		g.deleted = make(map[string]int64)
	}
	for id, at := range deleted {
		g.deleted[id] = at
	}
	g.dropOldMarkersLocked()
	g.deletionVersion.Add(1)
	g.progressVersion.Add(1)
	return nil
}

// dropOldMarkersLocked keeps the number of markers within its bound.
func (g *GroupManager) dropOldMarkersLocked() {
	excess := len(g.deleted) - maxDeletedGroups
	if excess <= 0 {
		return
	}
	names := make([]string, 0, len(g.deleted))
	for id := range g.deleted {
		names = append(names, id)
	}
	sort.Slice(names, func(i, j int) bool { return g.deleted[names[i]] < g.deleted[names[j]] })
	for _, id := range names[:excess] {
		delete(g.deleted, id)
	}
	if g.offsetStore != nil {
		_ = g.offsetStore.dropMarkers(names[:excess])
	}
}

// acceptFromLeaderLocked prepares for progress of a group that this replica's
// leader holds, created at the given time, or 0 when an earlier build does not
// say. It returns the group's creation time here. The caller holds commitMu and
// g.mu.
func (g *GroupManager) acceptFromLeaderLocked(groupID string, created int64) (int64, error) {
	at, marked := g.deleted[groupID]
	if created == 0 {
		if group := g.groups[groupID]; group != nil {
			return group.CreatedTS, nil
		}
		return g.createdAfterDeletionLocked(groupID), nil
	}
	if marked && created <= at {
		if g.offsetStore != nil {
			if err := g.offsetStore.dropMarkers([]string{groupID}); err != nil {
				return 0, fmt.Errorf("drop the deletion marker of consumer group %s: %w", groupID, err)
			}
		}
		delete(g.deleted, groupID)
		g.deletionVersion.Add(1)
	}
	return created, nil
}

// GroupDeleted reports whether the partition remembers the deletion of a group
// of this name, and holds no newer one.
func (g *GroupManager) GroupDeleted(groupID string) bool {
	g.mu.RLock()
	defer g.mu.RUnlock()
	_, marked := g.deleted[groupID]
	return marked && g.groups[groupID] == nil
}

// DeletionVersion changes whenever DeletedGroups does. It is 0 as long as there
// is nothing to tell a follower.
func (g *GroupManager) DeletionVersion() uint64 { return g.deletionVersion.Load() }

// DeletedGroups returns the deletions that are remembered, for a follower.
func (g *GroupManager) DeletedGroups() []*types.DeletedConsumerGroup {
	g.mu.RLock()
	defer g.mu.RUnlock()
	deleted := make([]*types.DeletedConsumerGroup, 0, len(g.deleted))
	for id, at := range g.deleted {
		deleted = append(deleted, &types.DeletedConsumerGroup{GroupId: id, DeletedTs: at})
	}
	sort.Slice(deleted, func(i, j int) bool { return deleted[i].GroupId < deleted[j].GroupId })
	return deleted
}

// forgetGroups drops the completions of deleted groups, which must not go to a
// follower under the name of a group that is created next.
func (j *progressJournals) forgetGroups(names map[string]bool) {
	if len(names) == 0 {
		return
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	for _, journal := range j.journals {
		entries := journal.live()
		for i := range entries {
			if names[entries[i].group] {
				journal.offsets -= len(entries[i].offsets)
				entries[i].offsets = nil
			}
		}
	}
}

// deleteGroups removes groups with everything stored for them, and stores the
// markers, in one synced write.
func (s *OffsetStore) deleteGroups(gone []*types.ConsumerGroup, markers map[string]int64) error {
	return s.withDB(func(db *pebble.DB) error {
		// No flush may be under way: it could store the group again after this.
		s.flushMu.Lock()
		defer s.flushMu.Unlock()
		batch := db.NewBatch()
		defer batch.Close()
		for _, group := range gone {
			s.groupMu.Lock()
			delete(s.groups, group.GroupID)
			delete(s.pendingGroups, group.GroupID)
			s.groupMu.Unlock()
			if err := batch.Delete(s.groupMetaKey(group.GroupID), nil); err != nil {
				return err
			}
			for partitionID := range group.CommittedOffsets {
				s.pendingMu.Lock()
				delete(s.pending, offsetKey{groupID: group.GroupID, partitionID: partitionID})
				s.pendingMu.Unlock()
				if err := batch.Delete(s.buildKey(group.GroupID, partitionID), nil); err != nil {
					return err
				}
				prefix := completionPrefix(group.GroupID, partitionID)
				// Its blocks, and any records of earlier releases.
				if err := batch.DeleteRange([]byte(prefix), prefixEnd(prefix), nil); err != nil {
					return err
				}
				if err := batch.Delete([]byte(floorKeyPrefix+prefix), nil); err != nil {
					return err
				}
			}
		}
		for id, at := range markers {
			if err := batch.Set(deletedGroupKey(id), binary.BigEndian.AppendUint64(nil, uint64(at)), nil); err != nil {
				return err
			}
		}
		return batch.Commit(pebble.Sync)
	})
}

// dropMarkers forgets that groups were deleted.
func (s *OffsetStore) dropMarkers(groupIDs []string) error {
	return s.withDB(func(db *pebble.DB) error {
		batch := db.NewBatch()
		defer batch.Close()
		for _, id := range groupIDs {
			if err := batch.Delete(deletedGroupKey(id), nil); err != nil {
				return err
			}
		}
		return batch.Commit(pebble.Sync)
	})
}

// loadDeletedGroups reads the markers of deleted groups, and drops those that
// have been kept for long enough.
func (s *OffsetStore) loadDeletedGroups() (map[string]int64, error) {
	deleted := make(map[string]int64)
	var old []string
	err := s.withDB(func(db *pebble.DB) error {
		iter, err := db.NewIter(&pebble.IterOptions{
			LowerBound: []byte(deletedGroupKeyPrefix),
			UpperBound: prefixEnd(deletedGroupKeyPrefix),
		})
		if err != nil {
			return err
		}
		defer iter.Close()
		oldest := time.Now().Add(-deletedGroupKeep).UnixMilli()
		for iter.First(); iter.Valid(); iter.Next() {
			id := string(iter.Key()[len(deletedGroupKeyPrefix):])
			value, err := iter.ValueAndErr()
			if err != nil {
				return err
			}
			if len(value) != 8 {
				return fmt.Errorf("the deletion marker of consumer group %q does not decode", id)
			}
			at := int64(binary.BigEndian.Uint64(value))
			if at < oldest {
				old = append(old, id)
				continue
			}
			deleted[id] = at
		}
		return iter.Error()
	})
	if err != nil {
		return nil, fmt.Errorf("load deleted consumer groups: %w", err)
	}
	if len(old) > 0 {
		if err := s.dropMarkers(old); err != nil {
			return nil, err
		}
	}
	return deleted, nil
}
