package consumer

import (
	"errors"
	"fmt"
	"testing"

	"github.com/cockroachdb/pebble"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

// exportAll returns every group's progress, as a follower is sent it.
func exportAll(t *testing.T, g *GroupManager) []*types.ConsumerGroupProgress {
	t.Helper()
	var all []*types.ConsumerGroupProgress
	for cursor := (types.ProgressCursor{}); ; {
		groups, next, done, err := g.ExportProgressPage(0, cursor)
		if err != nil {
			t.Fatal(err)
		}
		all = append(all, groups...)
		if done {
			return all
		}
		cursor = next
	}
}

// replicate brings a follower to where the leader is, deletions first.
func replicate(t *testing.T, leader, follower *GroupManager) {
	t.Helper()
	if err := follower.ApplyReplicatedDeletions(leader.DeletedGroups()); err != nil {
		t.Fatal(err)
	}
	if err := follower.ApplyReplicatedProgress(0, 1000, exportAll(t, leader)); err != nil {
		t.Fatal(err)
	}
}

// Everything a group had is gone after a restart too, at whatever point of the
// store's flushing it was deleted. The committed offset was left behind, and a
// group created again under the name went on from it after a restart.
func TestDeletedGroupIsGoneAfterARestart(t *testing.T) {
	for _, flushed := range []bool{false, true} {
		t.Run(fmt.Sprintf("flushed=%v", flushed), func(t *testing.T) {
			dir := t.TempDir()
			manager := newStoreBackedManager(t, dir)
			for _, id := range []string{"g", "other"} {
				if err := manager.CreateGroup(id, "orders", []int32{0}); err != nil {
					t.Fatal(err)
				}
				commitOffsets(t, manager, id, 0, 1, 5)
				if err := manager.CommitOffset(id, 0, 3); err != nil {
					t.Fatal(err)
				}
			}
			if flushed {
				if err := manager.offsetStore.flushPending(); err != nil {
					t.Fatal(err)
				}
			}
			if err := manager.DeleteGroup("g"); err != nil {
				t.Fatal(err)
			}
			if err := manager.Close(); err != nil {
				t.Fatal(err)
			}

			manager = newStoreBackedManager(t, dir)
			defer manager.Close()
			if _, exists := manager.GetGroup("g"); exists {
				t.Fatal("the deleted group is back after a restart")
			}
			if !manager.GroupDeleted("g") || manager.GroupDeleted("other") {
				t.Fatal("the deletion is not remembered")
			}
			if !manager.IsCompleted("other", 0, 5) {
				t.Fatal("another group lost its progress")
			}
			err := manager.offsetStore.withDB(func(db *pebble.DB) error {
				iter, err := db.NewIter(nil)
				if err != nil {
					return err
				}
				defer iter.Close()
				for iter.First(); iter.Valid(); iter.Next() {
					key := string(iter.Key())
					for _, left := range []string{string(manager.offsetStore.buildKey("g", 0)), "grp:g", completionPrefix("g", 0), floorKeyPrefix + completionPrefix("g", 0)} {
						if len(key) >= len(left) && key[:len(left)] == left {
							t.Errorf("%q is left of the deleted group", key)
						}
					}
				}
				return iter.Error()
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := manager.CreateGroup("g", "another-topic", []int32{0}); err != nil {
				t.Fatal(err)
			}
			if offset, err := manager.GetCommittedOffset("g", 0); err != nil || offset > 0 {
				t.Fatalf("the new group starts at %d, %v", offset, err)
			}
		})
	}
}

func TestDeleteGroupThatIsNotThere(t *testing.T) {
	manager := newStoreBackedManager(t, t.TempDir())
	defer manager.Close()
	if err := manager.DeleteGroup("g"); !errors.Is(err, ErrGroupNotFound) {
		t.Fatalf("deleting an unknown group: %v", err)
	}
	if manager.GroupDeleted("g") || manager.DeletionVersion() != 0 {
		t.Fatal("a group that never was is remembered as deleted")
	}
}

// A follower drops a deleted group, whether it was there to see the deletion or
// hears of it later, and takes the group that is created next for a new one.
func TestDeletionReachesFollowers(t *testing.T) {
	leader := newStoreBackedManager(t, t.TempDir())
	defer leader.Close()
	dir := t.TempDir()
	follower := newStoreBackedManager(t, dir)
	if err := leader.CreateGroup("g", "orders", []int32{0}); err != nil {
		t.Fatal(err)
	}
	commitOffsets(t, leader, "g", 0, 1, 2, 7)
	replicate(t, leader, follower)
	if !follower.IsCompleted("g", 0, 7) {
		t.Fatal("the follower did not take the progress")
	}

	if err := leader.DeleteGroup("g"); err != nil {
		t.Fatal(err)
	}
	if err := leader.CreateGroup("g", "orders", []int32{0}); err != nil {
		t.Fatal(err)
	}
	commitOffsets(t, leader, "g", 1)
	replicate(t, leader, follower)
	check := func(when string) {
		t.Helper()
		for offset, want := range map[int64]bool{0: false, 1: true, 2: false, 7: false} {
			if got := follower.IsCompleted("g", 0, offset); got != want {
				t.Errorf("%s: IsCompleted(%d) = %v, want %v", when, offset, got, want)
			}
		}
	}
	check("after the group was created again")
	// The deletion goes to a follower each time it is connected.
	replicate(t, leader, follower)
	check("after the deletion was sent again")

	if err := leader.DeleteGroup("g"); err != nil {
		t.Fatal(err)
	}
	replicate(t, leader, follower)
	if err := follower.Close(); err != nil {
		t.Fatal(err)
	}
	follower = newStoreBackedManager(t, dir)
	defer follower.Close()
	if _, exists := follower.GetGroup("g"); exists {
		t.Fatal("the follower still has the deleted group")
	}
	// Elected, it tells the others.
	if deleted := follower.DeletedGroups(); len(deleted) != 1 || deleted[0].GetGroupId() != "g" {
		t.Fatalf("the follower remembers %v", deleted)
	}
}

// A leader that is gone before anyone heard of a deletion comes back to a
// partition whose leader still has the group. What the leader has counts.
func TestDeletionNobodyHeardOfIsForgotten(t *testing.T) {
	old := newStoreBackedManager(t, t.TempDir())
	defer old.Close()
	next := newStoreBackedManager(t, t.TempDir())
	defer next.Close()
	if err := old.CreateGroup("g", "orders", []int32{0}); err != nil {
		t.Fatal(err)
	}
	commitOffsets(t, old, "g", 0, 1, 4)
	replicate(t, old, next)
	if err := old.DeleteGroup("g"); err != nil {
		t.Fatal(err)
	}

	commitOffsets(t, next, "g", 2)
	replicate(t, next, old)
	if !old.IsCompleted("g", 0, 2) || !old.IsCompleted("g", 0, 4) {
		t.Fatal("the group of the partition's leader was not taken")
	}
	if deleted := old.DeletedGroups(); len(deleted) != 0 {
		t.Fatalf("still remembered as deleted: %v", deleted)
	}
}

// Progress from a build that does not say when a group was created is taken as
// it was before, and does not bring the group's age back.
func TestProgressWithoutCreationTime(t *testing.T) {
	follower := newStoreBackedManager(t, t.TempDir())
	defer follower.Close()
	progress := []*types.ConsumerGroupProgress{{GroupId: "g", Topic: "orders", CommittedOffset: 3}}
	if err := follower.ApplyReplicatedProgress(0, 10, progress); err != nil {
		t.Fatal(err)
	}
	if err := follower.DeleteGroup("g"); err != nil {
		t.Fatal(err)
	}
	if err := follower.ApplyReplicatedProgress(0, 10, progress); err != nil {
		t.Fatal(err)
	}
	if !follower.IsCompleted("g", 0, 2) {
		t.Fatal("the leader's progress was not taken")
	}
	if err := follower.ApplyReplicatedDeletions(follower.DeletedGroups()); err != nil {
		t.Fatal(err)
	}
	if _, exists := follower.GetGroup("g"); !exists {
		t.Fatal("the earlier deletion removed the group its leader has")
	}
}

// The completions of a deleted group that wait in the journal do not go to a
// follower under the name of the next one.
func TestDeltaAfterDeletionHasNothingOfTheOldGroup(t *testing.T) {
	leader := newStoreBackedManager(t, t.TempDir())
	defer leader.Close()
	if err := leader.CreateGroup("g", "orders", []int32{0}); err != nil {
		t.Fatal(err)
	}
	leader.ResetProgressJournal(0)
	held := leader.ProgressVersion()
	commitOffsets(t, leader, "g", 5, 6)
	if err := leader.DeleteGroup("g"); err != nil {
		t.Fatal(err)
	}
	if err := leader.CreateGroup("g", "orders", []int32{0}); err != nil {
		t.Fatal(err)
	}
	commitOffsets(t, leader, "g", 8)
	groups, _, ok := leader.ExportProgressDelta(0, held)
	if !ok {
		return // the full copy goes instead
	}
	if got := deltaFor(t, groups, "g").GetCompletedOffsets(); len(got) != 1 || got[0] != 8 {
		t.Fatalf("the delta has completions %v, want only 8", got)
	}
}

func TestMarkersAreBounded(t *testing.T) {
	manager := newStoreBackedManager(t, t.TempDir())
	defer manager.Close()
	deleted := make([]*types.DeletedConsumerGroup, 0, maxDeletedGroups+10)
	for i := range maxDeletedGroups + 10 {
		deleted = append(deleted, &types.DeletedConsumerGroup{GroupId: fmt.Sprint("g", i), DeletedTs: int64(i + 1)})
	}
	if err := manager.ApplyReplicatedDeletions(deleted); err != nil {
		t.Fatal(err)
	}
	if got := len(manager.DeletedGroups()); got != maxDeletedGroups {
		t.Fatalf("%d deletions are remembered, want %d", got, maxDeletedGroups)
	}
	if manager.GroupDeleted("g9") || !manager.GroupDeleted("g10") {
		t.Fatal("not the oldest deletions were dropped")
	}
	// All of them are far older than they are kept for.
	markers, err := manager.offsetStore.loadDeletedGroups()
	if err != nil || len(markers) != 0 {
		t.Fatalf("%d markers of long ago were loaded, %v", len(markers), err)
	}
}
