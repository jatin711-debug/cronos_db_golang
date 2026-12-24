package storage

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

// oneEventSegments returns a log in which every event fills a segment, holding
// count events at offsets 0 to count-1.
func oneEventSegments(t *testing.T, dir string, count int) *WAL {
	t.Helper()
	w, err := NewWAL(dir, 0, &WALConfig{SegmentSizeBytes: 1024, IndexInterval: 1, FsyncMode: "batch", FlushIntervalMS: 10}, nil)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < count; i++ {
		event := &types.Event{MessageId: fmt.Sprintf("event-%d", i), Topic: "orders", Payload: make([]byte, 2048), ScheduleTs: 1}
		if err := w.AppendEvent(event); err != nil {
			t.Fatal(err)
		}
	}
	return w
}

func offsetsOf(t *testing.T, w *WAL) []int64 {
	t.Helper()
	events, err := w.ReadEvents(0, w.GetLastOffset())
	if err != nil {
		t.Fatal(err)
	}
	offsets := make([]int64, len(events))
	for i, event := range events {
		offsets[i] = event.Offset
	}
	return offsets
}

// Pruning a replicated log removes its oldest segments only and stops at the
// first one that has to stay: the log must remain one unbroken range of
// offsets. Without that restriction every finished segment goes, wherever it
// is.
func TestPrune_PrefixOnlyStopsAtTheFirstSegmentThatStays(t *testing.T) {
	stays := func(offset int64) func(*types.Event) bool {
		return func(event *types.Event) bool { return event.Offset != offset }
	}

	w := oneEventSegments(t, t.TempDir(), 6)
	defer w.Close()
	deleted, err := w.Prune(context.Background(), PruneOptions{AllCompleted: true, PrefixOnly: true}, stays(2))
	if err != nil || deleted != 2 {
		t.Fatalf("removed %d segments (%v), want the two before the entry that stays", deleted, err)
	}
	if got, want := fmt.Sprint(offsetsOf(t, w)), "[2 3 4 5]"; got != want {
		t.Fatalf("log holds offsets %s, want %s", got, want)
	}
	if first := w.GetFirstOffset(); first != 2 {
		t.Fatalf("log starts at offset %d, want 2", first)
	}

	anywhere := oneEventSegments(t, t.TempDir(), 6)
	defer anywhere.Close()
	deleted, err = anywhere.Prune(context.Background(), PruneOptions{AllCompleted: true}, stays(2))
	if err != nil || deleted != 5 {
		t.Fatalf("without the restriction %d segments were removed (%v), want every finished one", deleted, err)
	}
	if got, want := fmt.Sprint(offsetsOf(t, anywhere)), "[2]"; got != want {
		t.Fatalf("log holds offsets %s, want %s", got, want)
	}
}

// A replica follows the start of its leader's log by dropping the segments
// that lie wholly below it.
func TestWAL_DropBelowRemovesWholeSegments(t *testing.T) {
	w := oneEventSegments(t, t.TempDir(), 5)
	defer w.Close()

	dropped, err := w.DropBelow(3)
	if err != nil || dropped != 3 {
		t.Fatalf("dropped %d segments (%v), want 3", dropped, err)
	}
	if got, want := fmt.Sprint(offsetsOf(t, w)), "[3 4]"; got != want {
		t.Fatalf("log holds offsets %s, want %s", got, want)
	}
	// Past the end of the log, everything closed goes and the log still ends
	// where it did.
	if _, err := w.DropBelow(100); err != nil {
		t.Fatal(err)
	}
	if next := w.GetNextOffset(); next != 5 {
		t.Fatalf("next offset is %d after dropping, want 5", next)
	}
	if err := w.AppendEvent(&types.Event{MessageId: "next", Topic: "orders", Payload: []byte("x"), ScheduleTs: 1}); err != nil {
		t.Fatal(err)
	}
	if last := w.GetLastOffset(); last != 5 {
		t.Fatalf("the next event got offset %d, want 5", last)
	}
}

// A replica whose log ends before its leader's begins restarts its log at the
// leader's start. The next entry gets that offset, also after a restart.
func TestWAL_ResetToRestartsTheLogAtAnOffset(t *testing.T) {
	dir := t.TempDir()
	w := oneEventSegments(t, dir, 3)

	if err := w.ResetTo(40); err != nil {
		t.Fatal(err)
	}
	if first, next, last := w.GetFirstOffset(), w.GetNextOffset(), w.GetLastOffset(); first != 40 || next != 40 || last != 39 {
		t.Fatalf("after the reset the log starts at %d, ends at %d and continues at %d; want 40, 39, 40", first, last, next)
	}
	if events, err := w.ReadEvents(0, 100); err != nil || len(events) != 0 {
		t.Fatalf("the emptied log still returns %d events (%v)", len(events), err)
	}
	replicated := []*types.Event{
		{MessageId: "a", Topic: "orders", Payload: []byte("a"), ScheduleTs: 1, Offset: 40, Term: 3},
		{MessageId: "b", Topic: "orders", Payload: []byte("b"), ScheduleTs: 1, Offset: 41, Term: 3},
	}
	if err := w.AppendReplicatedBatch(replicated); err != nil {
		t.Fatalf("append at the new start: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := NewWAL(dir, 0, &WALConfig{SegmentSizeBytes: 1024, IndexInterval: 1, FsyncMode: "batch", FlushIntervalMS: 10}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if got, want := fmt.Sprint(offsetsOf(t, reopened)), "[40 41]"; got != want {
		t.Fatalf("after reopening the log holds offsets %s, want %s", got, want)
	}
	if first, next := reopened.GetFirstOffset(), reopened.GetNextOffset(); first != 40 || next != 42 {
		t.Fatalf("after reopening the log starts at %d and continues at %d, want 40 and 42", first, next)
	}

	// A log reset while empty, and reopened before anything is appended.
	emptyDir := t.TempDir()
	empty := oneEventSegments(t, emptyDir, 0)
	if err := empty.ResetTo(7); err != nil {
		t.Fatal(err)
	}
	if err := empty.Close(); err != nil {
		t.Fatal(err)
	}
	again, err := NewWAL(emptyDir, 0, &WALConfig{SegmentSizeBytes: 1024, IndexInterval: 1, FsyncMode: "batch", FlushIntervalMS: 10}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer again.Close()
	if first, next := again.GetFirstOffset(), again.GetNextOffset(); first != 7 || next != 7 {
		t.Fatalf("an empty log reset to 7 reopens starting at %d and continuing at %d", first, next)
	}
}

// Reading a range while its segments are pruned returns what is still in the
// log; it is not an error that entries left it.
func TestWAL_ReadSkipsSegmentsPrunedSinceItLooked(t *testing.T) {
	w := oneEventSegments(t, t.TempDir(), 4)
	defer w.Close()
	pruned := w.GetSegments()[1]
	if removed, err := w.unlinkSegment(pruned); err != nil || !removed {
		t.Fatalf("unlink: %v %v", removed, err)
	}
	if !pruned.deleted.Load() {
		t.Fatal("a removed segment is not marked as gone")
	}
	if got, want := fmt.Sprint(offsetsOf(t, w)), "[0 2 3]"; got != want {
		t.Fatalf("log holds offsets %s, want %s", got, want)
	}
}

// A replica's log is cut when its leader's log says otherwise. Interrupted
// partway, it must come back as a shorter log without holes, which the leader
// cuts again: a log with entries missing in its middle would be taken for one
// that holds them. Here the cut stops at a segment that cannot be deleted, as
// a crash would stop it there.
func TestWAL_InterruptedTruncationLeavesNoHole(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("replaces files that are open")
	}
	config := &WALConfig{SegmentSizeBytes: 1024, IndexInterval: 1, FsyncMode: "batch"}
	for _, tc := range []struct {
		name     string
		offset   int64 // the log is cut to end before it
		stopAt   int   // the segment that cannot be deleted
		segments int
	}{
		{"cut between segments, stopped among the later ones", 2, 3, 6},
		{"cut inside a segment, stopped among the later ones", 1, 3, 6},
		{"cut inside a segment, stopped at the one after it", 1, 1, 6},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			w, err := NewWAL(dir, 0, config, nil)
			if err != nil {
				t.Fatal(err)
			}
			for i := 0; len(w.GetSegments()) < tc.segments; i++ { // two events fill a segment
				if err := w.AppendEvent(&types.Event{MessageId: fmt.Sprint(i), Topic: "orders", Payload: make([]byte, 480), ScheduleTs: 1}); err != nil {
					t.Fatal(err)
				}
			}
			segments := w.GetSegments()
			if segments[0].GetLastOffset() != 1 {
				t.Fatal("test needs two events in each segment")
			}
			path := filepath.Join(dir, "segments", segments[tc.stopAt].GetFilename())
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.Remove(path); err != nil {
				t.Fatal(err)
			}
			if err := os.MkdirAll(filepath.Join(path, "in-the-way"), 0o755); err != nil {
				t.Fatal(err)
			}
			if _, err := w.TruncateToOffset(tc.offset); !errors.Is(err, ErrLogFailed) {
				t.Fatalf("truncation that could not delete a segment: %v", err)
			}
			_ = w.Close() // reports the failure again
			if err := os.RemoveAll(path); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, data, 0o644); err != nil {
				t.Fatal(err)
			}

			w, err = NewWAL(dir, 0, config, nil)
			if err != nil {
				t.Fatalf("the log did not open after the interruption: %v", err)
			}
			defer w.Close()
			for i, offset := range offsetsOf(t, w) {
				if offset != int64(i) {
					t.Fatalf("the log holds offsets %v", offsetsOf(t, w))
				}
			}
			if last := w.GetLastOffset(); last < tc.offset {
				t.Fatalf("the log ends at offset %d, before the cut at %d", last, tc.offset)
			}
			if _, err := w.TruncateToOffset(tc.offset); err != nil {
				t.Fatal(err)
			}
			if got := offsetsOf(t, w); int64(len(got)) != tc.offset || w.GetNextOffset() != tc.offset {
				t.Fatalf("after the second cut at %d the log holds %v and continues at %d", tc.offset, got, w.GetNextOffset())
			}
		})
	}
}

// Retention on a standalone log can remove the last closed segments while one
// before them waits for its events. The active segment, which may hold nothing
// yet, is then all that says how far the log got. Opening the log took it for
// a leftover, removed it, and gave the offsets of finished events to new ones.
func TestWAL_OffsetsOfPrunedEventsAreNotReused(t *testing.T) {
	dir := t.TempDir()
	w := oneEventSegments(t, dir, 4)
	if n, err := w.Prune(context.Background(), PruneOptions{AllCompleted: true}, func(e *types.Event) bool { return e.Offset > 0 }); err != nil || n != 3 {
		t.Fatalf("pruned %d segments, want 3: %v", n, err)
	}
	for _, when := range []string{"after pruning", "after a restart"} {
		if next, last := w.GetNextOffset(), w.GetLastOffset(); next != 4 || last != 3 {
			t.Fatalf("%s the log ends at offset %d and continues at %d, want 3 and 4", when, last, next)
		}
		if got := fmt.Sprint(offsetsOf(t, w)); got != "[0]" {
			t.Fatalf("%s the log holds offsets %s", when, got)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		var err error
		if w, err = NewWAL(dir, 0, damageConfig, nil); err != nil {
			t.Fatal(err)
		}
	}
	defer w.Close()
	event := &types.Event{MessageId: "new", Topic: "orders", Payload: []byte("x"), ScheduleTs: 1}
	if err := w.AppendEvent(event); err != nil || event.Offset != 4 {
		t.Fatalf("a new event got offset %d, want 4: %v", event.Offset, err)
	}
}
