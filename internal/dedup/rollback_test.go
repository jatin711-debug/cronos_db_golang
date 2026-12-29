package dedup

import (
	"errors"
	"fmt"
	"testing"
	"time"
)

// TestPebbleStore_RollbackClaim verifies that rolling back a claim undoes it so
// a subsequent check treats the ID as new (models a retry after a failed write).
func TestPebbleStore_RollbackClaim(t *testing.T) {
	store, err := NewPebbleStore(t.TempDir(), 0, 1, nil)
	if err != nil {
		t.Fatalf("create store: %v", err)
	}
	defer store.Close()

	// Claim an ID (pending buffer), then roll it back.
	if dup, err := store.CheckAndStore("msg-1", 5); err != nil || dup {
		t.Fatalf("first claim: dup=%v err=%v (want dup=false)", dup, err)
	}
	if err := store.RollbackClaim([]string{"msg-1"}); err != nil {
		t.Fatalf("rollback: %v", err)
	}
	// After rollback, a retry must be seen as new (not a duplicate).
	if dup, err := store.CheckAndStore("msg-1", 6); err != nil || dup {
		t.Fatalf("retry after rollback: dup=%v err=%v (want dup=false)", dup, err)
	}
}

// TestPebbleStore_RollbackClaim_AfterFlush verifies rollback works even once the
// claim has been flushed from the pending buffer into PebbleDB.
func TestPebbleStore_RollbackClaim_AfterFlush(t *testing.T) {
	store, err := NewPebbleStore(t.TempDir(), 0, 1, nil)
	if err != nil {
		t.Fatalf("create store: %v", err)
	}
	defer store.Close()

	if dup, err := store.CheckAndStore("flushed", 1); err != nil || dup {
		t.Fatalf("claim: dup=%v err=%v", dup, err)
	}
	if err := store.flushPending(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	if err := store.RollbackClaim([]string{"flushed"}); err != nil {
		t.Fatalf("rollback: %v", err)
	}
	if exists, err := store.Exists("flushed"); err != nil || exists {
		t.Fatalf("after rollback Exists=%v err=%v (want false)", exists, err)
	}
}

// TestBloomPebbleStore_RollbackBatch is the production-path check: a new ID
// claimed via the batch API and then rolled back must be accepted again on retry.
func TestBloomPebbleStore_RollbackBatch(t *testing.T) {
	store, err := NewBloomPebbleStore(t.TempDir(), 0, 1, 100000, 0.01, nil)
	if err != nil {
		t.Fatalf("create store: %v", err)
	}
	defer store.Close()

	// Let the startup bloom rebuild finish so we exercise the fast path.
	time.Sleep(50 * time.Millisecond)

	ids := []string{"a", "b", "c"}
	offs := []int64{1, 2, 3}
	dups, err := store.CheckAndStoreBatch(ids, offs)
	if err != nil {
		t.Fatalf("first batch: %v", err)
	}
	for i, d := range dups {
		if d {
			t.Fatalf("id %q unexpectedly duplicate on first claim", ids[i])
		}
	}

	// Simulate a durable-write failure: roll the whole batch back.
	if err := store.RollbackBatch(ids); err != nil {
		t.Fatalf("rollback: %v", err)
	}

	// Retry: every ID must be treated as new again, not dropped as a duplicate.
	dups, err = store.CheckAndStoreBatch(ids, offs)
	if err != nil {
		t.Fatalf("retry batch: %v", err)
	}
	for i, d := range dups {
		if d {
			t.Fatalf("id %q wrongly reported duplicate after rollback (data-loss-on-retry bug)", ids[i])
		}
	}

	// A second claim without rollback must now correctly detect duplicates.
	dups, err = store.CheckAndStoreBatch(ids, offs)
	if err != nil {
		t.Fatalf("third batch: %v", err)
	}
	for i, d := range dups {
		if !d {
			t.Fatalf("id %q should be duplicate after a committed claim", ids[i])
		}
	}
}

// TestManager_RollbackBatch verifies the Manager delegates rollback to the store.
func TestManager_RollbackBatch(t *testing.T) {
	mgr := NewManager(NewMemoryStore())
	if _, err := mgr.IsDuplicate("x", 0); err != nil {
		t.Fatalf("claim: %v", err)
	}
	if err := mgr.RollbackBatch([]string{"x"}); err != nil {
		t.Fatalf("rollback: %v", err)
	}
	dup, err := mgr.IsDuplicate("x", 0)
	if err != nil {
		t.Fatalf("recheck: %v", err)
	}
	if dup {
		t.Fatal("id x should be new after rollback")
	}
}

// A batch whose check fails part of the way is not published, and its producer
// is told so. What it had claimed by then must not be left behind: every retry
// of those IDs was refused as "in progress" until the node was restarted.
func TestFailedBatchCheckClaimsNothing(t *testing.T) {
	const batch = 1500 // more than the buffer takes before it writes
	for _, tc := range []struct {
		name string
		open func(t *testing.T) (*Manager, *PebbleStore)
	}{
		{"filter ready", func(t *testing.T) (*Manager, *PebbleStore) {
			store, m := newRefreshTestStore(t, 100_000)
			// The filter answers "maybe" for some IDs that are not recorded.
			// They are looked up, and claimed, before the others are stored.
			for i := 0; i < batch; i += 5 {
				store.bloom.Add(fmt.Sprintf("id-%d", i))
			}
			return m, store.pebble
		}},
		{"filter being rebuilt", func(t *testing.T) (*Manager, *PebbleStore) {
			store, m := newRefreshTestStore(t, 100_000)
			store.bloomReady.Store(false)
			return m, store.pebble
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, store := tc.open(t)
			if err := m.Put("accepted", 7, time.Now().UnixNano()); err != nil {
				t.Fatal(err)
			}
			ids, offsets := []string{"accepted"}, []int64{ClaimedOffset}
			for i := 0; i < batch; i++ {
				ids, offsets = append(ids, fmt.Sprintf("id-%d", i)), append(offsets, ClaimedOffset)
			}

			writeErr := errors.New("simulated Pebble commit failure")
			setWrite := func(write func(map[string]int64) error) {
				store.claimMu.Lock()
				defer store.claimMu.Unlock()
				store.writePending = write
			}
			setWrite(func(map[string]int64) error { return writeErr })
			if _, err := m.IsDuplicateBatch(ids, offsets); !errors.Is(err, writeErr) {
				t.Fatalf("batch over a failing store: %v", err)
			}
			setWrite(store.flushPendingMap)

			duplicates, err := m.IsDuplicateBatch(ids, offsets)
			if err != nil {
				t.Fatal(err)
			}
			refused := 0
			for _, duplicate := range duplicates[1:] {
				if duplicate {
					refused++
				}
			}
			if refused > 0 {
				t.Errorf("%d of %d IDs are refused after their batch had failed", refused, batch)
			}
			// What was recorded before the batch is not the batch's to release.
			if stored, found, err := m.GetOffset("accepted"); !duplicates[0] || err != nil || !found || stored != 7 {
				t.Errorf("accepted ID after the failed batch: duplicate=%v offset=%d found=%v err=%v", duplicates[0], stored, found, err)
			}
		})
	}
}

// failingStore is a store without batches that cannot answer for one ID.
type failingStore struct {
	*MemoryStore
	failOn string
}

func (s failingStore) CheckAndStore(id string, offset int64) (bool, error) {
	if id == s.failOn {
		return false, errors.New("simulated lookup failure")
	}
	return s.MemoryStore.CheckAndStore(id, offset)
}

// The same holds for a store that is asked for one ID after another.
func TestFailedBatchCheckClaimsNothingWithoutBatchSupport(t *testing.T) {
	store := NewMemoryStore()
	if err := store.Put("accepted", 7, 1); err != nil {
		t.Fatal(err)
	}
	m := NewManager(failingStore{store, "bad"})
	if _, err := m.IsDuplicateBatch([]string{"accepted", "new", "bad"}, []int64{ClaimedOffset, ClaimedOffset, ClaimedOffset}); err == nil {
		t.Fatal("the failed lookup was not reported")
	}
	if dup, err := m.IsDuplicate("new", ClaimedOffset); err != nil || dup {
		t.Fatalf("retry after the failed batch: dup=%v err=%v", dup, err)
	}
	if dup, err := m.IsDuplicate("accepted", ClaimedOffset); err != nil || !dup {
		t.Fatalf("accepted ID after the failed batch: dup=%v err=%v", dup, err)
	}
}

// A single check that fails has claimed nothing either.
func TestFailedCheckClaimsNothing(t *testing.T) {
	store, m := newRefreshTestStore(t, 100_000)
	writeErr := errors.New("simulated Pebble commit failure")
	pebble := store.pebble
	pebble.claimMu.Lock()
	pebble.writePending = func(map[string]int64) error { return writeErr }
	pebble.claimMu.Unlock()
	var failed string
	for i := 0; failed == ""; i++ {
		id := fmt.Sprintf("id-%d", i)
		if _, err := m.IsDuplicate(id, ClaimedOffset); err != nil {
			failed = id
		}
	}
	pebble.claimMu.Lock()
	pebble.writePending = pebble.flushPendingMap
	pebble.claimMu.Unlock()
	if dup, err := m.IsDuplicate(failed, ClaimedOffset); err != nil || dup {
		t.Fatalf("retry of %s after its check had failed: dup=%v err=%v", failed, dup, err)
	}
	if dup, err := m.IsDuplicate("id-0", ClaimedOffset); err != nil || !dup {
		t.Fatalf("a claim made before the failure was lost: dup=%v err=%v", dup, err)
	}
}
