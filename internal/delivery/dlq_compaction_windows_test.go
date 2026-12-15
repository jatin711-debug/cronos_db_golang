package delivery

import (
	"os"
	"testing"

	"golang.org/x/sys/windows"
)

// An open handle without FILE_SHARE_DELETE makes the first unlink fail
// even after the queue has closed its own handle.
func TestDLQCompactionLockedOldFile(t *testing.T) {
	dir := t.TempDir()
	q := openCompactionQueue(t, dir, 20)
	addCompactionEntry(t, q, "removed")
	old := q.writer.activeFile.Name()
	if err := q.writer.rotate(); err != nil {
		t.Fatal(err)
	}
	if err := q.Remove("removed"); err != nil {
		t.Fatal(err)
	}
	path, err := windows.UTF16PtrFromString(old)
	if err != nil {
		t.Fatal(err)
	}
	h, err := windows.CreateFile(path, windows.GENERIC_READ, windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE, nil, windows.OPEN_EXISTING, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if h != windows.InvalidHandle {
			_ = windows.CloseHandle(h)
		}
	}()
	if err := q.Compact(); err == nil {
		t.Fatal("compaction reported success after a failed unlink")
	}
	if len(q.seen) != 0 || len(q.removed) != 0 || !q.NeedsCompaction() {
		t.Fatalf("journal was committed but cleanup should still be pending: seen=%d removed=%d", len(q.seen), len(q.removed))
	}
	addCompactionEntry(t, q, "after")
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}
	q = openCompactionQueue(t, dir, 20)
	if got := q.Get(); len(got) != 1 || got[0].DeliveryID != "after" {
		t.Fatalf("wrong records after restart: %+v", got)
	}
	if err := windows.CloseHandle(h); err != nil {
		t.Fatal(err)
	}
	h = windows.InvalidHandle
	active := q.writer.activeFile.Name()
	if err := q.Compact(); err != nil {
		t.Fatal(err)
	}
	if q.NeedsCompaction() || q.writer.activeFile.Name() != active {
		t.Fatal("cleanup retry rewrote the journal or left cleanup pending")
	}
	if _, err := os.Stat(old); !os.IsNotExist(err) {
		t.Fatalf("obsolete file survived cleanup: %v", err)
	}
}
