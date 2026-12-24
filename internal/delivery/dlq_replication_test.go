package delivery

import (
	"fmt"
	"testing"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

func TestDeadLetterPagesIncludeEveryEntryAndDurableRemovals(t *testing.T) {
	source, err := NewDeadLetterQueue(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	dir := t.TempDir()
	replica, err := NewDeadLetterQueue(dir)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 270; i++ {
		if err := source.Add(&types.Event{MessageId: fmt.Sprint(i), Offset: int64(i), Payload: []byte("failed payload")}, fmt.Sprint(i), 3, "failure", "s"); err != nil {
			t.Fatal(err)
		}
	}
	transfer := func() int {
		t.Helper()
		var cursor types.DeadLetterCursor
		count := 0
		for pages := 0; pages < 10; pages++ {
			records, next, done, err := source.ExportPage(cursor)
			if err != nil {
				t.Fatal(err)
			}
			if len(records) > 256 {
				t.Fatal("unbounded page")
			}
			if err := replica.ApplyReplica(0, records); err != nil {
				t.Fatal(err)
			}
			count += len(records)
			cursor = next
			if done {
				return count
			}
		}
		t.Fatal("transfer did not finish")
		return 0
	}
	if n := transfer(); n != 270 || replica.Count() != 270 {
		t.Fatalf("journal=%d replica=%d", n, replica.Count())
	}
	transfer()
	if replica.Count() != 270 {
		t.Fatal("retry duplicated entries")
	}
	if err := source.Remove("269"); err != nil {
		t.Fatal(err)
	}
	transfer()
	if err := replica.Close(); err != nil {
		t.Fatal(err)
	}
	replica, err = NewDeadLetterQueue(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer replica.Close()
	transfer()
	if replica.Count() != 269 {
		t.Fatalf("restart/retry resurrected entries: %d", replica.Count())
	}
	if n, err := source.DeleteAll(""); err != nil || n != 269 {
		t.Fatalf("removed %d entries, %v; want 269", n, err)
	}
	transfer()
	if replica.Count() != 0 {
		t.Fatalf("removing all of them missed entries: %d", replica.Count())
	}
}

// A newly elected leader may still have the original payload and a later
// tombstone, while the former leader has compacted both away. Interrupting
// replication after any page must not put the removed payload back.
func TestDeadLetterInterruptedTransferAfterCompaction(t *testing.T) {
	source := openCompactionQueue(t, t.TempDir())
	dir := t.TempDir()
	target := openCompactionQueue(t, dir)
	event := makeDLQEvent(3, "removed", "orders")
	event.Payload = make([]byte, 512<<10) // the tombstone is on another page
	for _, q := range []*DeadLetterQueue{source, target} {
		if err := q.Add(event, "delivery", 3, "failed", "sub"); err != nil {
			t.Fatal(err)
		}
		if err := q.Remove("delivery"); err != nil {
			t.Fatal(err)
		}
	}
	if err := target.Compact(); err != nil {
		t.Fatal(err)
	}
	records, cursor, done, err := source.ExportPage(types.DeadLetterCursor{})
	if err != nil || done || cursor.Position == 0 {
		t.Fatalf("expected a partial transfer: cursor=%+v done=%v err=%v", cursor, done, err)
	}
	if err := target.ApplyReplica(0, records); err != nil {
		t.Fatal(err)
	}
	if err := target.Close(); err != nil {
		t.Fatal(err)
	}
	target = openCompactionQueue(t, dir)
	if target.Count() != 0 {
		t.Fatal("a page from the uncompacted replica resurrected a removed delivery")
	}
	records, _, done, err = source.ExportPage(cursor)
	if err != nil || !done || len(records) != 1 || !records[0].Tombstone {
		t.Fatalf("remaining page lost the removal: count=%d done=%v err=%v", len(records), done, err)
	}
}

func TestDeadLetterFailedWriteIsNotVisible(t *testing.T) {
	d, err := NewDeadLetterQueue(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if err := d.Add(&types.Event{MessageId: "x"}, "d", 1, "error", "s"); err == nil {
		t.Fatal("expected closed writer failure")
	}
	if d.Count() != 0 || d.Version() != 0 {
		t.Fatal("failed write became visible")
	}
}

func TestDeadLetterRemovalPreservesOtherEventsFromSameBatch(t *testing.T) {
	dir := t.TempDir()
	d, err := NewDeadLetterQueue(dir)
	if err != nil {
		t.Fatal(err)
	}
	for i := int64(0); i < 2; i++ {
		if err := d.Add(&types.Event{Offset: i, MessageId: fmt.Sprint(i)}, "batch", 2, "failed", "s"); err != nil {
			t.Fatal(err)
		}
	}
	if err := d.Remove("batch"); err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	d, err = NewDeadLetterQueue(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if d.Count() != 1 || d.Get()[0].Event.Offset != 1 {
		t.Fatal("the removal took another event of the batch along")
	}
}
