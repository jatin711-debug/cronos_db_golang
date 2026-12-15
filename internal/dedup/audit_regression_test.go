package dedup

import (
	"fmt"
	"testing"
	"time"

	"github.com/cockroachdb/pebble"
)

// PruneExpired deletes TTL-expired keys in bounded short-lived iterator batches
// (> pruneBatchSize) without pinning a full-DB snapshot and preserves live keys.
func TestPebbleStore_PruneExpiredMultiBatch(t *testing.T) {
	store, err := NewPebbleStore(t.TempDir(), 0, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	expiredCount := pruneBatchSize + 512
	liveCount := 200
	pastExp := time.Now().Add(-time.Hour).UnixMilli()
	futureExp := time.Now().Add(time.Hour).UnixMilli()
	nowNano := time.Now().UnixNano()

	batch := store.db.NewBatch()
	for i := 0; i < expiredCount; i++ {
		key := fmt.Sprintf("exp-%06d", i)
		if err := batch.Set([]byte(key), store.buildValue(int64(i), pastExp, nowNano), nil); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < liveCount; i++ {
		key := fmt.Sprintf("live-%06d", i)
		if err := batch.Set([]byte(key), store.buildValue(int64(expiredCount+i), futureExp, nowNano), nil); err != nil {
			t.Fatal(err)
		}
	}
	if err := batch.Commit(pebble.NoSync); err != nil {
		t.Fatal(err)
	}
	batch.Close()

	pruned, err := store.PruneExpired()
	if err != nil {
		t.Fatalf("PruneExpired failed: %v", err)
	}
	if pruned != expiredCount {
		t.Fatalf("pruned %d keys, want %d", pruned, expiredCount)
	}

	// Spot-check that expired keys are gone and live keys remain.
	for _, i := range []int{0, pruneBatchSize - 1, pruneBatchSize, expiredCount - 1} {
		_, found, err := store.GetOffset(fmt.Sprintf("exp-%06d", i))
		if err != nil || found {
			t.Fatalf("expired key exp-%06d still present (found=%v err=%v)", i, found, err)
		}
	}
	for _, i := range []int{0, liveCount / 2, liveCount - 1} {
		_, found, err := store.GetOffset(fmt.Sprintf("live-%06d", i))
		if err != nil || !found {
			t.Fatalf("live key live-%06d missing after prune (found=%v err=%v)", i, found, err)
		}
	}
}
