package storage

import (
	"bytes"
	"errors"
	"fmt"
	"testing"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

// An append that comes after the log was closed is refused. It used to go into
// the write buffer of a closed file and be reported as done, durable even.
func TestWAL_AppendAfterCloseIsRefused(t *testing.T) {
	cipher, err := NewSegmentCipher(bytes.Repeat([]byte{7}, 32), 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, encryption := range []*SegmentCipher{nil, cipher} {
		for _, mode := range []string{"periodic", "batch", "every_event"} {
			t.Run(fmt.Sprintf("encrypted=%v/%s", encryption != nil, mode), func(t *testing.T) {
				dir := t.TempDir()
				cfg := &WALConfig{SegmentSizeBytes: 1 << 20, IndexInterval: 1, FsyncMode: mode}
				w, err := NewWAL(dir, 0, cfg, encryption)
				if err != nil {
					t.Fatal(err)
				}
				event := func(offset int64) *types.Event {
					return &types.Event{MessageId: fmt.Sprint(offset), Topic: "t", Offset: offset, Term: 1}
				}
				if err := w.AppendEvent(event(0)); err != nil {
					t.Fatal(err)
				}
				if err := w.Close(); err != nil {
					t.Fatal(err)
				}
				_, deferred := w.AppendEventDeferred(event(1))
				for _, err := range []error{w.AppendEvent(event(1)), deferred, w.AppendReplicatedBatch([]*types.Event{event(w.GetNextOffset())})} {
					if !errors.Is(err, ErrLogClosed) || EventsAppended(err) {
						t.Fatalf("append after the log was closed: %v", err)
					}
				}
				if err := w.Failure(); err != nil {
					t.Fatalf("closing a log is no failure of it: %v", err)
				}
				w, err = NewWAL(dir, 0, cfg, encryption)
				if err != nil {
					t.Fatal(err)
				}
				defer w.Close()
				if last := w.GetLastOffset(); last != 0 {
					t.Fatalf("the log ends at offset %d, want 0", last)
				}
			})
		}
	}
}
