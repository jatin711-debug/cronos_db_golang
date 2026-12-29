package dedup

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func newRefreshTestStore(t *testing.T, capacity uint64) (*BloomPebbleStore, *Manager) {
	t.Helper()
	store, err := NewBloomPebbleStore(t.TempDir(), 0, 168, capacity, 0.01, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	store.rebuildWG.Wait()
	return store, NewManager(store)
}

// accept claims id and records it as appended at offset, as a publish does.
func accept(t *testing.T, m *Manager, id string, offset int64) {
	t.Helper()
	if dup, err := m.IsDuplicate(id, ClaimedOffset); err != nil || dup {
		t.Fatalf("claim %s: dup=%v err=%v", id, dup, err)
	}
	if err := m.PutBatch([]string{id}, []int64{offset}, []int64{time.Now().UnixNano()}); err != nil {
		t.Fatal(err)
	}
}

// A rebuilt filter must hold every ID the store still holds. The hourly prune
// used to empty a full filter and leave it empty, and the next retry of an
// accepted ID was claimed as new.
func TestAcceptedIDStaysDuplicateAfterFilterRebuild(t *testing.T) {
	store, m := newRefreshTestStore(t, 1000)
	accept(t, m, "order-42", 7)
	for i := 0; i < 20000; i++ {
		if _, err := m.IsDuplicate(fmt.Sprintf("new-%d", i), ClaimedOffset); err != nil {
			t.Fatal(err)
		}
	}
	if !store.bloomSaturated() {
		t.Fatal("precondition: 20000 IDs in a filter sized for 1000 should be judged full")
	}
	if _, err := m.PruneExpired(); err != nil {
		t.Fatal(err)
	}
	if !store.bloomReady.Load() {
		t.Fatal("the filter was not ready again after the rebuild")
	}
	if dup, err := m.IsDuplicate("order-42", ClaimedOffset); err != nil || !dup {
		t.Fatalf("an accepted ID was claimed again after the filter was rebuilt: dup=%v err=%v", dup, err)
	}
	if outcome, offset, found, _ := m.Outcome("order-42"); !found || offset != 7 {
		t.Fatalf("the accepted record was overwritten: outcome=%v offset=%d found=%v", outcome, offset, found)
	}
}

// Only a filter that answers "maybe" for many absent IDs is rebuilt. With
// ordinary traffic nearly every "maybe" is false, and the rate used to be taken
// over those answers alone, so a healthy filter was judged full.
func TestHealthyFilterIsNotJudgedFull(t *testing.T) {
	store, m := newRefreshTestStore(t, 1_000_000)
	for i := 0; i < 20000; i++ {
		if _, err := m.IsDuplicate(fmt.Sprintf("id-%d", i), ClaimedOffset); err != nil {
			t.Fatal(err)
		}
	}
	// Under 1% false positives, as a healthy filter gives, and no duplicates:
	// the old ratio counted that as 100%.
	atomic.AddUint64(&store.bloomFalsePos, 100)
	if store.bloomSaturated() {
		t.Fatalf("a filter with %d false positives in %d absent checks was judged full",
			atomic.LoadUint64(&store.bloomFalsePos), atomic.LoadUint64(&store.bloomHits)+atomic.LoadUint64(&store.bloomFalsePos))
	}
}

// Claims go on while the filter is rebuilt, and none of them may take an
// accepted ID as new.
func TestClaimsDuringFilterRebuildKeepDuplicates(t *testing.T) {
	store, m := newRefreshTestStore(t, 100_000)
	const accepted = 20_000 // several of the batches a rebuild adds
	for i := 0; i < accepted; i++ {
		accept(t, m, fmt.Sprintf("acc-%d", i), int64(i))
	}
	var wrong atomic.Int64
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				// A retry of an accepted ID, and a new ID that is then retried.
				if dup, err := m.IsDuplicate(fmt.Sprintf("acc-%d", (i*7+w)%accepted), ClaimedOffset); err != nil || !dup {
					wrong.Add(1)
				}
				id := fmt.Sprintf("w%d-%d", w, i)
				if dup, err := m.IsDuplicate(id, ClaimedOffset); err != nil || dup {
					wrong.Add(1)
				}
				if dup, err := m.IsDuplicate(id, ClaimedOffset); err != nil || !dup {
					wrong.Add(1)
				}
			}
		}(w)
	}
	for r := 0; r < 20; r++ {
		// Two rebuilds at once, as maintenance during the one at the start.
		var resets sync.WaitGroup
		for range 2 {
			resets.Add(1)
			go func() {
				defer resets.Done()
				store.ResetBloom()
			}()
		}
		resets.Wait()
	}
	close(stop)
	wg.Wait()
	if n := wrong.Load(); n > 0 {
		t.Fatalf("%d claims were answered wrongly while the filter was rebuilt", n)
	}
}

// lockProbe is a filter that notes, whenever an ID is added to it, whether a
// claim could be made at that moment.
type lockProbe struct {
	BloomFilter
	store     *BloomPebbleStore
	added     int
	claimable int
}

func (f *lockProbe) Add(key string) {
	f.BloomFilter.Add(key)
	f.added++
	if f.store.claimLocks[0].TryLock() {
		if f.store.pebble.claimMu.TryLock() {
			f.claimable++
			f.store.pebble.claimMu.Unlock()
		}
		f.store.claimLocks[0].Unlock()
	}
}

// Filling the filter of a store that was just opened reads every ID in it.
// Claims, and the recovery that a partition's start waits for, used to wait
// for all of it.
func TestStartupFilterRebuildDoesNotHoldUpClaims(t *testing.T) {
	const stored = 10_000
	pebble, err := NewPebbleStore(t.TempDir(), 0, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < stored; i++ {
		if err := pebble.Put(fmt.Sprintf("id-%05d", i), int64(i), time.Now().UnixNano()); err != nil {
			t.Fatal(err)
		}
	}
	store := &BloomPebbleStore{pebble: pebble}
	probe := &lockProbe{BloomFilter: NewGoBloomFilter(stored, 0.01), store: store}
	store.bloom = probe
	defer store.Close()

	store.rebuildWG.Add(1)
	store.rebuildBloom()
	if !store.bloomReady.Load() || probe.added != stored {
		t.Fatalf("filter ready=%v with %d IDs, want %d", store.bloomReady.Load(), probe.added, stored)
	}
	if probe.claimable == 0 {
		t.Fatal("no claim could be made while the filter was filled")
	}
}

// What was counted before the filter of a store that was just opened is filled
// stays counted. A rebuild of a filter in use starts the counts anew: they say
// how well that filter does.
func TestStartupFilterRebuildKeepsCounts(t *testing.T) {
	pebble, err := NewPebbleStore(t.TempDir(), 0, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	store := &BloomPebbleStore{pebble: pebble, bloom: NewGoBloomFilter(1000, 0.01)}
	defer store.Close()
	hits := func() uint64 {
		t.Helper()
		stats, err := store.GetStats()
		if err != nil {
			t.Fatal(err)
		}
		return stats.PebbleHits
	}
	for i := range 2 {
		if duplicate, err := store.CheckAndStore("id", 1); err != nil || duplicate != (i == 1) {
			t.Fatalf("claim %d: duplicate=%v, %v", i, duplicate, err)
		}
	}
	store.rebuildWG.Add(1)
	store.rebuildBloom()
	if n := hits(); n != 1 {
		t.Fatalf("%d hits after the filter was filled at the start, want 1", n)
	}
	store.ResetBloom()
	if n := hits(); n != 0 {
		t.Fatalf("%d hits after the filter was replaced, want 0", n)
	}
}
