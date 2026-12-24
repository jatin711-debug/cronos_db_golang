package storage

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

// prunableLog returns a log with one closed segment, of several events, and an
// empty active one.
func prunableLog(t *testing.T) *WAL {
	t.Helper()
	w, err := NewWAL(t.TempDir(), 0, &WALConfig{SegmentSizeBytes: 1024, IndexInterval: 1, FsyncMode: "batch"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })
	for i := 0; len(w.GetSegments()) < 2; i++ {
		if err := w.AppendEvent(&types.Event{MessageId: fmt.Sprint(i), Topic: "a", Payload: make([]byte, 200), ScheduleTs: 1}); err != nil {
			t.Fatal(err)
		}
	}
	return w
}

func inTime(t *testing.T, what string, do func() error) {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- do() }()
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("%s: %v", what, err)
		}
	case <-time.After(5 * time.Second):
		t.Errorf("%s waits for the segment to be read", what)
	}
}

// While a segment is read to see whether it may go, the log takes appends,
// also when a checkpoint is taken at the same time, which writes out every
// segment with the log's lock held. And the segment can be read: whoever is
// asked about an event may be waiting for someone who does.
func TestPruneLetsAppendsCheckpointsAndReadsGoOn(t *testing.T) {
	w := prunableLog(t)
	asked := 0
	n, err := w.Prune(context.Background(), PruneOptions{AllCompleted: true}, func(*types.Event) bool {
		if asked++; asked != 2 {
			return true
		}
		inTime(t, "a checkpoint", func() error {
			_, _, err := w.Checkpoint(t.TempDir())
			return err
		})
		inTime(t, "an append", func() error {
			return w.AppendEvent(&types.Event{MessageId: "new", Topic: "a", ScheduleTs: 1})
		})
		inTime(t, "a read", func() error {
			_, err := w.ReadEvent(0)
			return err
		})
		return !t.Failed()
	})
	if err != nil || (n != 1 && !t.Failed()) {
		t.Fatalf("removed %d segments, want 1: %v", n, err)
	}
}

// A checkpoint keeps the files of the log for as long as it copies them. A
// segment that may go waits for it without the locks under which its caller
// removes segments, which publishes take.
func TestPruneWaitsForACheckpointWithoutTheCallersLocks(t *testing.T) {
	w := prunableLog(t)
	cuts, err := CutCheckpoints([]*WAL{w})
	if err != nil {
		t.Fatal(err)
	}
	var publishes sync.Mutex
	tried := make(chan struct{}, 100)
	pruned := make(chan error, 1)
	go func() {
		n, err := w.Prune(context.Background(), PruneOptions{AllCompleted: true, Commit: func(last int64, remove func() (bool, error)) (bool, error) {
			publishes.Lock()
			defer publishes.Unlock()
			tried <- struct{}{}
			return remove()
		}}, func(*types.Event) bool { return true })
		if err == nil && n != 1 {
			err = fmt.Errorf("removed %d segments, want 1", n)
		}
		pruned <- err
	}()
	<-tried
	inTime(t, "a publish", func() error {
		publishes.Lock()
		defer publishes.Unlock()
		return nil
	})
	if _, last, err := cuts[0].CopyTo(t.TempDir()); err != nil || last != w.GetLastOffset() {
		t.Fatalf("checkpoint ends at offset %d, want %d: %v", last, w.GetLastOffset(), err)
	}
	if err := <-pruned; err != nil {
		t.Fatal(err)
	}
}

// A segment that is cut from the log while it is read is not removed, and is
// no damage either.
func TestPruneLeavesALogThatWasCutMeanwhile(t *testing.T) {
	for _, at := range []int64{0, 2} {
		w := prunableLog(t)
		n, err := w.Prune(context.Background(), PruneOptions{AllCompleted: true}, func(e *types.Event) bool {
			if e.Offset == 1 {
				if _, err := w.TruncateToOffset(at); err != nil {
					t.Error(err)
				}
			}
			return true
		})
		if n != 0 || err != nil {
			t.Fatalf("cut at %d: removed %d segments: %v", at, n, err)
		}
		if next := w.GetNextOffset(); next != at {
			t.Fatalf("cut at %d: the log goes on at %d", at, next)
		}
	}
}
