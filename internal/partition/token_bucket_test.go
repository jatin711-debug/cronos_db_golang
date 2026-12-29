package partition

import (
	"testing"
	"time"
)

// A partition without publishes for a while must have its full burst again.
// The refill overflowed instead and never happened: once the burst was used
// up every publish was refused.
func TestIngestLimitRefillsAfterALongIdleTime(t *testing.T) {
	for _, idle := range []time.Duration{3 * time.Hour, 30 * 24 * time.Hour, 365 * 24 * time.Hour} {
		bucket := NewTokenBucket(100, 1_000_000)
		if !bucket.TryConsume(100) {
			t.Fatal("setup: the first burst was refused")
		}
		bucket.lastRefill = time.Now().Add(-idle)
		if !bucket.TryConsume(100) {
			t.Errorf("refused after %v without a publish", idle)
		}
	}
}

// What is less than one event of refill must not get lost between publishes:
// with one every 100 ms a limit of 3 a second let through 2.5.
func TestIngestLimitRefillsInPartsOfAnEvent(t *testing.T) {
	bucket := NewTokenBucket(10, 3)
	bucket.tokens = 0
	accepted := 0
	for range 32 {
		bucket.lastRefill = bucket.lastRefill.Add(-100 * time.Millisecond)
		if bucket.TryConsume(1) {
			accepted++
		}
	}
	if accepted != 9 {
		t.Fatalf("%d events accepted in 3.2 s at 3 a second, want 9", accepted)
	}
}

// A batch larger than the burst was refused however long its client waited.
// It is accepted once the bucket is full, and does not raise the rate.
func TestBatchLargerThanTheIngestBurstIsAccepted(t *testing.T) {
	bucket := NewTokenBucket(100, 100)
	bucket.tokens = 50
	if bucket.TryConsume(500) {
		t.Fatal("accepted a large batch although part of the burst was used")
	}
	bucket.lastRefill = bucket.lastRefill.Add(-time.Second)
	if !bucket.TryConsume(500) {
		t.Fatal("refused a batch larger than the burst with the bucket full")
	}
	// 500 events at 100 a second, with 100 of them saved up: 4 s until there
	// is a token again.
	bucket.lastRefill = bucket.lastRefill.Add(-3900 * time.Millisecond)
	if bucket.TryConsume(1) {
		t.Fatal("the batch was not paid off")
	}
	bucket.lastRefill = bucket.lastRefill.Add(-200 * time.Millisecond)
	if !bucket.TryConsume(1) {
		t.Fatal("refused after the batch was paid off")
	}
}
