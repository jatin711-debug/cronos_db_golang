package delivery

import (
	"fmt"
	"testing"

	"github.com/jatin711-debug/cronos_db_golang/internal/storage"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

func TestDeadLetterQueue_CompactReclaimsTombstonesAndBoundsTrackingMaps(t *testing.T) {
	dir := t.TempDir()
	key := []byte("0123456789abcdef0123456789abcdef")
	cipher, err := storage.NewSegmentCipher(key, 0)
	if err != nil {
		t.Fatalf("NewSegmentCipher: %v", err)
	}

	dlq, err := NewEncryptedDeadLetterQueue(dir, 100, cipher)
	if err != nil {
		t.Fatalf("NewEncryptedDeadLetterQueue: %v", err)
	}

	for i := 0; i < 10; i++ {
		ev := &types.Event{
			Offset:      int64(i + 1),
			PartitionId: 0,
			Topic:       "orders",
			MessageId:   fmt.Sprintf("msg-%d", i),
			Payload:     []byte("payload"),
		}
		if err := dlq.Add(ev, fmt.Sprintf("del-%d", i), 3, "boom", "sub-1"); err != nil {
			t.Fatalf("Add %d: %v", i, err)
		}
	}

	// Remove 7 of the 10 entries, leaving 3 live entries and 7 tombstones.
	for i := 0; i < 7; i++ {
		if err := dlq.Remove(fmt.Sprintf("del-%d", i)); err != nil {
			t.Fatalf("Remove %d: %v", i, err)
		}
	}

	if !dlq.NeedsCompaction() {
		t.Fatal("expected NeedsCompaction=true after removing entries")
	}

	if err := dlq.Compact(); err != nil {
		t.Fatalf("Compact failed: %v", err)
	}

	dlq.mu.RLock()
	seenCount := len(dlq.seen)
	removedCount := len(dlq.removed)
	liveCount := len(dlq.entries)
	dlq.mu.RUnlock()

	if liveCount != 3 || seenCount != 3 || removedCount != 0 {
		t.Fatalf("after Compact: live=%d seen=%d removed=%d, want 3, 3, 0", liveCount, seenCount, removedCount)
	}
	if dlq.NeedsCompaction() {
		t.Fatal("expected NeedsCompaction=false right after Compact")
	}

	if err := dlq.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reopen and verify only the 3 surviving entries remain on disk.
	reopened, err := NewEncryptedDeadLetterQueue(dir, 100, cipher)
	if err != nil {
		t.Fatalf("reopen NewEncryptedDeadLetterQueue: %v", err)
	}
	defer reopened.Close()

	entries := reopened.Get()
	if len(entries) != 3 {
		t.Fatalf("expected 3 entries after reopen, got %d", len(entries))
	}
	for i, wantID := range []string{"del-7", "del-8", "del-9"} {
		if entries[i].DeliveryID != wantID {
			t.Errorf("entry[%d].DeliveryID = %q, want %q", i, entries[i].DeliveryID, wantID)
		}
	}
}
