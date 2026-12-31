package storage

import (
	"bytes"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

// A record can be damaged while the log is open. Whatever part of it is hit, a
// read of its offset is an error. When it was the length or the offset, a read
// used to return the events before it, or none, and no error, which is what a
// reader gets for events that have been pruned: the change feed, subscriptions
// and the load of the timers went on behind them.
func TestWAL_ReadOfADamagedRecordIsAnError(t *testing.T) {
	const events, damaged = 40, 17
	for _, damage := range []struct {
		name string
		at   int64 // from the start of the record
		data []byte
	}{
		{name: "length of zero", at: 0, data: make([]byte, 4)},
		{name: "length beyond the file", at: 0, data: []byte{0x00, 0x7f, 0xff, 0xff}},
		{name: "length beyond the limit", at: 0, data: []byte{0xff, 0xff, 0xff, 0xff}},
		{name: "checksum", at: 4, data: []byte("sum!")},
		{name: "offset beyond the range", at: 16, data: []byte{0x7f, 0, 0, 0, 0, 0, 0, 0}},
		{name: "offset before the range", at: 16, data: make([]byte, 8)},
		{name: "contents", at: 60, data: []byte("damaged")},
	} {
		for _, encrypted := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/encrypted=%t", damage.name, encrypted), func(t *testing.T) {
				dir := t.TempDir()
				var cipher *SegmentCipher
				if encrypted {
					var err error
					if cipher, err = NewSegmentCipher(bytes.Repeat([]byte{7}, 32), 0); err != nil {
						t.Fatal(err)
					}
				}
				// Two segments, with the damage in the first.
				w, err := NewWAL(dir, 0, &WALConfig{SegmentSizeBytes: 8 << 10, IndexInterval: 1, FsyncMode: "batch"}, cipher)
				if err != nil {
					t.Fatal(err)
				}
				defer w.Close()
				for i := range events {
					if err := w.AppendEvent(&types.Event{MessageId: fmt.Sprintf("m%02d", i), Topic: "orders", Payload: bytes.Repeat([]byte{1}, 200), ScheduleTs: 1}); err != nil {
						t.Fatal(err)
					}
				}
				segment := w.GetSegments()[0]
				if len(w.GetSegments()) < 2 || segment.GetLastOffset() < damaged+3 {
					t.Fatalf("%d segments, the first to offset %d", len(w.GetSegments()), segment.GetLastOffset())
				}
				var position int64
				for _, entry := range segment.index.GetEntries() {
					if entry.Offset == damaged {
						position = entry.FilePosition
					}
				}
				if position == 0 {
					t.Fatal("no index entry for the record")
				}
				overwrite(t, filepath.Join(dir, "segments", segment.GetFilename()), position+damage.at, damage.data)

				for _, read := range []struct{ from, to, maxBytes int64 }{
					{damaged, damaged, 0}, {damaged, events - 1, 0}, {damaged, events - 1, 1 << 20},
					{0, events - 1, 0}, {0, events - 1, 1 << 20}, {damaged - 3, damaged + 1, 0},
				} {
					got, err := w.ReadEventsWithin(read.from, read.to, read.maxBytes)
					if err == nil {
						t.Errorf("read of %+v: %d events and no error", read, len(got))
					}
				}
				// The others read.
				for _, read := range [][2]int64{{0, damaged - 1}, {damaged + 1, events - 1}} {
					got, err := w.ReadEventsWithin(read[0], read[1], 0)
					if err != nil || int64(len(got)) != read[1]-read[0]+1 {
						t.Errorf("read of offsets %d-%d: %d events, %v", read[0], read[1], len(got), err)
					}
				}
			})
		}
	}
}
