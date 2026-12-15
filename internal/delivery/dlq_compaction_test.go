package delivery

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/jatin711-debug/cronos_db_golang/internal/storage"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

func openCompactionQueue(t *testing.T, dir string, capacity int) *DeadLetterQueue {
	t.Helper()
	q, err := NewDeadLetterQueue(dir, capacity)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = q.Close() })
	return q
}

func addCompactionEntry(t *testing.T, q *DeadLetterQueue, id string) {
	t.Helper()
	if err := q.Add(makeDLQEvent(int64(q.Version()), id, "orders"), id, 3, "failed", "sub"); err != nil {
		t.Fatal(err)
	}
}

func TestDLQCompactionWaitsForNewRemoval(t *testing.T) {
	q := openCompactionQueue(t, t.TempDir(), 2)
	addCompactionEntry(t, q, "a")
	addCompactionEntry(t, q, "b")
	if err := q.Remove("a"); err != nil {
		t.Fatal(err)
	}
	acknowledged := q.Version()
	if _, err := q.Retry("b"); err != nil {
		t.Fatal(err)
	}
	if err := q.CompactIfCurrent(acknowledged); err != nil {
		t.Fatal(err)
	}
	page, _, done, err := q.ExportPage(types.DeadLetterCursor{})
	if err != nil || !done || len(page) != 2 || !page[0].Tombstone || page[0].DeliveryId != "a" || !page[1].Tombstone || page[1].DeliveryId != "b" {
		t.Fatalf("a removal made after the replication check was lost: %v err=%v", page, err)
	}
	if err := q.CompactIfCurrent(q.Version()); err != nil {
		t.Fatal(err)
	}
	page, _, done, err = q.ExportPage(types.DeadLetterCursor{})
	if err != nil || !done || len(page) != 0 || q.NeedsCompaction() {
		t.Fatalf("acknowledged removals not reclaimed: %v err=%v", page, err)
	}
}

func TestDLQCompactionFailureKeepsCurrentWriter(t *testing.T) {
	dir := t.TempDir()
	q := openCompactionQueue(t, dir, 5)
	addCompactionEntry(t, q, "removed")
	if err := q.Remove("removed"); err != nil {
		t.Fatal(err)
	}
	next, err := q.writer.nextSegment()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(next.path+".tmp", 0700); err != nil {
		t.Fatal(err)
	}
	if err := q.Compact(); err == nil || !q.NeedsCompaction() {
		t.Fatal("failed snapshot creation must leave the original journal active")
	}
	addCompactionEntry(t, q, "later")
	if err := os.Remove(next.path + ".tmp"); err != nil {
		t.Fatal(err)
	}
	if err := q.Compact(); err != nil {
		t.Fatal(err)
	}
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}
	q = openCompactionQueue(t, dir, 5)
	if got := q.Get(); len(got) != 1 || got[0].DeliveryID != "later" {
		t.Fatalf("wrong entries after retry and restart: %v", got)
	}
}

func TestDLQCompactionRejectsBrokenSnapshotBoundary(t *testing.T) {
	for _, change := range []string{"version", "checksum", "size", "sequence"} {
		t.Run(change, func(t *testing.T) {
			dir := t.TempDir()
			q := openCompactionQueue(t, dir, 5)
			addCompactionEntry(t, q, "old")
			if err := q.Close(); err != nil {
				t.Fatal(err)
			}
			// Simulate a damaged snapshot with an old segment still present.
			header := dlqHeader(dlqSnapshotVersion, 1, dlqHeaderSize)
			switch change {
			case "version":
				header[7] = dlqAppendVersion
			case "checksum":
				header[60] ^= 1
			case "size":
				header = dlqHeader(dlqSnapshotVersion, 1, dlqHeaderSize+1)
			case "sequence":
				header = dlqHeader(dlqSnapshotVersion, 2, dlqHeaderSize)
			}
			if err := os.WriteFile(filepath.Join(dir, "dlq", "00000000000000000001.dlq"), header, 0600); err != nil {
				t.Fatal(err)
			}
			if reopened, err := NewDeadLetterQueue(dir, 5); err == nil {
				_ = reopened.Close()
				t.Fatal("opened superseded records behind an invalid snapshot marker")
			}
		})
	}
}

func TestDLQCompactionIgnoresCacheEvictionAndRotation(t *testing.T) {
	dir := t.TempDir()
	q := openCompactionQueue(t, dir, 2)
	for _, id := range []string{"a", "b", "c"} {
		addCompactionEntry(t, q, id)
	}
	if q.NeedsCompaction() {
		t.Error("evicting a live record from memory shouldn't cause a rewrite")
	}
	if err := q.Remove("b"); err != nil {
		t.Fatal(err)
	}
	if err := q.Compact(); err != nil {
		t.Fatal(err)
	}
	if q.NeedsCompaction() {
		t.Error("only live records remain after compaction")
	}
	// Exercise WriteEntry's rotation path without writing 64 MiB.
	q.writer.size = dlqSegmentSize + 1
	addCompactionEntry(t, q, "d")
	if q.writer.GetSegmentCount() != 2 || q.NeedsCompaction() {
		t.Error("ordinary segment rotation shouldn't cause a rewrite")
	}
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}
	q = openCompactionQueue(t, dir, 2)
	if q.NeedsCompaction() {
		t.Error("reopening a clean journal shouldn't cause a rewrite")
	}
	page, _, done, err := q.ExportPage(types.DeadLetterCursor{})
	if err != nil || !done || len(page) != 3 || page[0].DeliveryId != "a" || page[1].DeliveryId != "c" || page[2].DeliveryId != "d" {
		t.Fatalf("lost a live record: page=%v done=%v err=%v", page, done, err)
	}
}

// Simulate an interrupted cleanup on any OS. The segment containing a removed
// delivery survived, while the segment containing its tombstone did not.
func TestDLQCompactionSupersedesOldSegmentsEverywhere(t *testing.T) {
	dir := t.TempDir()
	q := openCompactionQueue(t, dir, 20)
	addCompactionEntry(t, q, "removed")
	old := q.writer.activeFile.Name()
	if err := q.writer.rotate(); err != nil {
		t.Fatal(err)
	}
	stale, err := os.ReadFile(old)
	if err != nil {
		t.Fatal(err)
	}
	if err := q.Remove("removed"); err != nil {
		t.Fatal(err)
	}
	addCompactionEntry(t, q, "kept")
	if err := q.Compact(); err != nil {
		t.Fatal(err)
	}
	if err := q.writer.rotate(); err != nil {
		t.Fatal(err)
	}
	addCompactionEntry(t, q, "later")
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(old, stale, 0600); err != nil {
		t.Fatal(err)
	}
	check := func(q *DeadLetterQueue) {
		t.Helper()
		got := q.Get()
		if len(got) != 2 || got[0].DeliveryID != "kept" || got[1].DeliveryID != "later" {
			t.Errorf("replayed obsolete records: %+v", got)
		}
		raw, _, err := q.writer.Scan()
		if err != nil || len(raw) != 2 {
			t.Errorf("scan read %d records, want 2: %v", len(raw), err)
		}
		page, _, done, err := q.ExportPage(types.DeadLetterCursor{})
		if err != nil || !done || len(page) != 2 || page[0].DeliveryId != "kept" || page[1].DeliveryId != "later" {
			t.Errorf("export included obsolete records: %v err=%v", page, err)
		}
	}
	q = openCompactionQueue(t, dir, 20)
	check(q)
	backup := t.TempDir()
	if err := q.Checkpoint(filepath.Join(backup, "dlq")); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(backup, "dlq", filepath.Base(old))); !os.IsNotExist(err) {
		t.Errorf("checkpoint copied an obsolete segment: %v", err)
	}
	check(openCompactionQueue(t, backup, 20))
	if err := q.Remove("later"); err != nil {
		t.Fatal(err)
	}
	if err := q.Compact(); err != nil {
		t.Fatal(err)
	}
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}
	if got := openCompactionQueue(t, dir, 20).Get(); len(got) != 1 || got[0].DeliveryID != "kept" {
		t.Fatalf("subsequent compaction resurrected obsolete records: %+v", got)
	}
}

func TestDLQCompactionPreservesDamagedJournal(t *testing.T) {
	dir := t.TempDir()
	q := openCompactionQueue(t, dir, 20)
	addCompactionEntry(t, q, "damaged")
	addCompactionEntry(t, q, "removed")
	if err := q.Remove("removed"); err != nil {
		t.Fatal(err)
	}
	name := q.writer.activeFile.Name()
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}
	original, err := os.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	original[dlqHeaderSize+8] ^= 1
	if err := os.WriteFile(name, original, 0600); err != nil {
		t.Fatal(err)
	}
	q = openCompactionQueue(t, dir, 20)
	if q.NeedsCompaction() {
		t.Error("damaged journal should not schedule automatic compaction")
	}
	if err := q.Compact(); err == nil {
		t.Error("compaction silently discarded a damaged record")
	}
	if after, err := os.ReadFile(name); err != nil || !bytes.Equal(after, original) {
		t.Errorf("compaction touched the damaged file: %v", err)
	}
	addCompactionEntry(t, q, "new")
}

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
