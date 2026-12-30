package dedup

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func waitForFilter(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); !ok(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

// The store of a partition that a node follows takes message IDs without a
// filter, which would be over a hundred megabytes, and gets one when it leads.
func TestRestingStoreHasNoFilterAndForgetsNothing(t *testing.T) {
	store, err := NewRestingBloomPebbleStore(t.TempDir(), 0, 24, 100_000, 0.01, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	wantTaken := func(when, id string) {
		t.Helper()
		if taken, err := store.CheckAndStore(id, ClaimedOffset); err != nil || !taken {
			t.Fatalf("%s: %s is free again (taken=%v err=%v)", when, id, taken, err)
		}
		if taken, err := store.CheckAndStoreBatch([]string{id}, []int64{ClaimedOffset}); err != nil || !taken[0] {
			t.Fatalf("%s: %s is free again in a batch (taken=%v err=%v)", when, id, taken, err)
		}
	}
	filterBytes := func() uint64 { return store.Counters().BloomMemoryBytes }

	if err := store.PutBatch([]string{"a", "b"}, []int64{1, 2}, []int64{1, 1}); err != nil {
		t.Fatal(err)
	}
	if err := store.Put("c", 3, 1); err != nil {
		t.Fatal(err)
	}
	wantTaken("resting", "a")
	if _, err := store.PruneExpired(); err != nil {
		t.Fatal(err)
	}
	if got := filterBytes(); got != 0 {
		t.Fatalf("a resting store has a filter of %d bytes", got)
	}

	store.Wake()
	wantTaken("woken", "b")
	waitForFilter(t, "the filter", store.bloomReady.Load)
	if filterBytes() == 0 {
		t.Fatal("no filter after Wake")
	}
	for _, id := range []string{"a", "b", "c"} {
		wantTaken("with the filter", id)
	}

	store.Rest()
	if store.bloomReady.Load() {
		t.Fatal("the filter is in use while the store rests")
	}
	waitForFilter(t, "the filter to be freed", func() bool { return filterBytes() == 0 })
	if err := store.Put("d", 4, 1); err != nil {
		t.Fatal(err)
	}
	store.Wake()
	wantTaken("woken again", "d")
	waitForFilter(t, "the filter", store.bloomReady.Load)
	wantTaken("with the second filter", "d")
}

// Leadership can come and go quickly, while IDs are recorded and claimed.
func TestRestAndWakeWhileIDsAreRecorded(t *testing.T) {
	store, err := NewRestingBloomPebbleStore(t.TempDir(), 0, 24, 100_000, 0.01, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	var recorded atomic.Int64
	var stop atomic.Bool
	var workers sync.WaitGroup
	workers.Add(3)
	go func() { // as a follower records them, or a leader completes publishes
		defer workers.Done()
		for i := int64(0); !stop.Load(); i++ {
			ids, offsets, created := make([]string, 50), make([]int64, 50), make([]int64, 50)
			for j := range ids {
				ids[j], offsets[j] = fmt.Sprintf("id-%d", i*50+int64(j)), i*50+int64(j)
			}
			if err := store.PutBatch(ids, offsets, created); err != nil {
				t.Error(err)
				return
			}
			recorded.Store((i + 1) * 50)
		}
	}()
	for w := range int64(2) {
		go func() {
			defer workers.Done()
			for i := w; !stop.Load(); i += 7919 {
				known := recorded.Load()
				if known == 0 {
					continue
				}
				id := fmt.Sprintf("id-%d", i%known)
				if taken, err := store.CheckAndStore(id, ClaimedOffset); err != nil || !taken {
					t.Errorf("%s was recorded and is free (err=%v)", id, err)
					return
				}
			}
		}()
	}
	for i := range 60 {
		store.Wake()
		time.Sleep(time.Duration(i%4) * 5 * time.Millisecond)
		store.Rest()
		time.Sleep(time.Duration(i%3) * time.Millisecond)
	}
	stop.Store(true)
	workers.Wait()
	waitForFilter(t, "the filter to be freed", func() bool { return store.Counters().BloomMemoryBytes == 0 })
}
