package delivery

import (
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"testing"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

func queued(q *DeadLetterQueue) []string {
	var out []string
	for _, e := range q.Get() {
		out = append(out, fmt.Sprintf("%s/%s/%d", e.ConsumerGroup, e.Event.GetMessageId(), e.Event.GetOffset()))
	}
	return out
}

func addFor(t *testing.T, q *DeadLetterQueue, group string, offsets ...int64) {
	t.Helper()
	var events []*types.Event
	for _, offset := range offsets {
		events = append(events, makeDLQEvent(offset, fmt.Sprint("m", offset), "orders"))
	}
	delivery := DLQEntry{DeliveryID: fmt.Sprintf("worker-%d", offsets[0]), Attempts: 5, LastError: "failed", Subscriber: "worker", ConsumerGroup: group}
	if err := q.AddDelivery(delivery, events); err != nil {
		t.Fatal(err)
	}
}

// Delivery IDs are made of the subscription and the offset, so two groups whose
// consumers use the same subscription name have the same ones, and so has a
// group that fails an event again after it was removed. A removal used to hide
// all of them, and those that came later as well.
func TestRemovalIsAboutOneDeadLetter(t *testing.T) {
	dir := t.TempDir()
	q := openCompactionQueue(t, dir)
	addFor(t, q, "billing", 7)
	addFor(t, q, "shipping", 7)
	entries := q.Get()
	if len(entries) != 2 || entries[0].DeliveryID != entries[1].DeliveryID || entries[0].ID() == entries[1].ID() {
		t.Fatalf("setup: %+v", entries)
	}
	if n, err := q.Delete([]string{entries[0].ID(), entries[0].ID(), "0123", "no such ID"}); err != nil || n != 1 {
		t.Fatalf("deleted %d, %v; want 1", n, err)
	}
	check := func(when string, want ...string) {
		t.Helper()
		if got := queued(q); !slices.Equal(got, want) || q.Count() != len(want) {
			t.Fatalf("%s: %v (count %d), want %v", when, got, q.Count(), want)
		}
	}
	check("one deleted", "shipping/m7/7")
	addFor(t, q, "billing", 7)
	check("failed again", "shipping/m7/7", "billing/m7/7")

	replica := openCompactionQueue(t, t.TempDir())
	transferAll(t, q, replica)
	if got := queued(replica); !slices.Equal(got, queued(q)) {
		t.Fatalf("a replica holds %v", got)
	}
	for i, e := range replica.Get() {
		if e.ID() != q.Get()[i].ID() {
			t.Error("a dead letter has another ID on a replica")
		}
	}

	if err := q.Close(); err != nil {
		t.Fatal(err)
	}
	q = openCompactionQueue(t, dir)
	check("after a restart", "shipping/m7/7", "billing/m7/7")
	if err := q.Compact(); err != nil {
		t.Fatal(err)
	}
	check("after a compaction", "shipping/m7/7", "billing/m7/7")
	if found, err := q.Find(entries[1].ID()); err != nil || found.ConsumerGroup != "shipping" || len(found.Event.GetPayload()) == 0 {
		t.Fatalf("found %+v, %v after the journal was rewritten", found, err)
	}
	if _, err := q.Find(entries[0].ID()); !errors.Is(err, ErrDeadLetterNotFound) {
		t.Fatalf("found a deleted entry: %v", err)
	}
}

func transferAll(t *testing.T, from, to *DeadLetterQueue) {
	t.Helper()
	for cursor, done := (types.DeadLetterCursor{}), false; !done; {
		var records []*types.DeadLetterRecord
		var err error
		if records, cursor, done, err = from.ExportPage(cursor); err != nil {
			t.Fatal(err)
		}
		if err := to.ApplyReplica(0, records); err != nil {
			t.Fatal(err)
		}
	}
}

// A replica of an earlier build stores neither the group nor what a removal is
// about, and passes on what it has once it leads.
func TestDeadLettersThatPassedThroughAnEarlierBuild(t *testing.T) {
	first := openCompactionQueue(t, t.TempDir())
	addFor(t, first, "billing", 1, 2, 3)
	if _, err := first.Delete([]string{first.Get()[1].ID()}); err != nil {
		t.Fatal(err)
	}
	var stripped []*types.DeadLetterRecord
	records, _, _, err := first.ExportPage(types.DeadLetterCursor{})
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range records {
		stripped = append(stripped, &types.DeadLetterRecord{Event: r.Event, DeliveryId: r.DeliveryId, Attempts: r.Attempts, LastError: r.LastError, FailedAt: r.FailedAt, Subscriber: r.Subscriber, PartitionId: r.PartitionId, Tombstone: r.Tombstone})
	}
	// Back at the node that has the originals, which learns nothing new.
	if err := first.ApplyReplica(0, stripped); err != nil {
		t.Fatal(err)
	}
	if got := queued(first); !slices.Equal(got, []string{"billing/m1/1", "billing/m3/3"}) {
		t.Fatalf("the node that has the originals holds %v", got)
	}
	// At one that has nothing, and at one that holds the entries already.
	other := openCompactionQueue(t, t.TempDir())
	if err := other.ApplyReplica(0, stripped); err != nil {
		t.Fatal(err)
	}
	full := openCompactionQueue(t, t.TempDir())
	addEntries := slices.DeleteFunc(slices.Clone(stripped), func(r *types.DeadLetterRecord) bool { return r.Tombstone })
	if err := full.ApplyReplica(0, addEntries); err != nil {
		t.Fatal(err)
	}
	if err := full.ApplyReplica(0, stripped); err != nil {
		t.Fatal(err)
	}
	for name, q := range map[string]*DeadLetterQueue{"other": other, "full": full} {
		if got := queued(q); !slices.Equal(got, []string{"/m1/1", "/m3/3"}) {
			t.Errorf("%s holds %v", name, got)
		}
		if q.Get()[0].ID() != first.Get()[0].ID() {
			t.Errorf("%s: the entry has another ID without its group", name)
		}
	}
}

// Queues of earlier releases are read as they are: their removals have no
// Removes, and the oldest name only the delivery.
func TestTombstonesOfEarlierReleases(t *testing.T) {
	dir := t.TempDir()
	q := openCompactionQueue(t, dir)
	write := func(e DLQEntry) {
		t.Helper()
		data, err := json.Marshal(e)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := q.writer.WriteEntries([][]byte{data}); err != nil {
			t.Fatal(err)
		}
	}
	for i := int64(1); i <= 4; i++ {
		write(DLQEntry{DeliveryID: "batch", Event: makeDLQEvent(i, fmt.Sprint("m", i), "orders"), FailedAt: 100})
	}
	write(DLQEntry{DeliveryID: "single", Event: makeDLQEvent(9, "m9", "orders"), FailedAt: 100})
	write(DLQEntry{DeliveryID: "batch", Event: &types.Event{Offset: 2, MessageId: "m2"}, Tombstone: true, FailedAt: 200})
	write(DLQEntry{DeliveryID: "single", Tombstone: true, FailedAt: 200})
	write(DLQEntry{DeliveryID: "single", Event: makeDLQEvent(9, "m9", "orders"), FailedAt: 300})
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}
	q = openCompactionQueue(t, dir)
	want := []string{"/m1/1", "/m3/3", "/m4/4", "/m9/9"}
	if got := queued(q); !slices.Equal(got, want) || q.Count() != 4 {
		t.Fatalf("%v (count %d), want %v", got, q.Count(), want)
	}
	if err := q.Compact(); err != nil || q.NeedsCompaction() {
		t.Fatalf("compaction: %v, needed again: %v", err, q.NeedsCompaction())
	}
	if got := queued(q); !slices.Equal(got, want) {
		t.Fatalf("%v after a compaction, want %v", got, want)
	}
}

// A listing goes on where the page before ended, whatever is between.
func TestListDeadLettersByPage(t *testing.T) {
	q := openCompactionQueue(t, t.TempDir())
	for i := int64(0); i < 20; i += 2 {
		addFor(t, q, "billing", i, i+1)
		addFor(t, q, "shipping", 100+i)
	}
	if n, err := q.DeleteAll("shipping"); err != nil || n != 10 {
		t.Fatalf("deleted %d of shipping, %v; want 10", n, err)
	}
	addFor(t, q, "shipping", 200)
	var got []int64
	pages := 0
	for cursor, done := (types.DeadLetterCursor{}), false; !done; pages++ {
		var err error
		cursor, done, err = q.List(cursor, 3, func(e *DLQEntry) bool {
			if e.ConsumerGroup != "billing" {
				return false
			}
			got = append(got, e.Event.GetOffset())
			return true
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if len(got) != 20 || !slices.IsSorted(got) || pages != 7 {
		t.Fatalf("%d pages listed %v", pages, got)
	}
}

// The queue used to keep up to 10,000 events in memory, whole.
func TestDeadLettersAreNotHeldInMemory(t *testing.T) {
	q := openCompactionQueue(t, t.TempDir())
	heap := func() int64 {
		runtime.GC()
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		return int64(m.HeapAlloc)
	}
	before := heap()
	for i := int64(0); i < 64; i++ {
		event := makeDLQEvent(i, fmt.Sprint(i), "orders")
		event.Payload = make([]byte, 1<<20)
		if err := q.Add(event, fmt.Sprint(i), 5, "failed", "worker"); err != nil {
			t.Fatal(err)
		}
	}
	if grown := heap() - before; grown > 16<<20 {
		t.Fatalf("64 dead letters of 1 MiB hold %d MiB of memory", grown>>20)
	}
	runtime.KeepAlive(q)
}
