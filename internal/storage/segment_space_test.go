package storage

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

func fileSize(t *testing.T, path string) int64 {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return info.Size()
}

// appendSized appends count events with a payload of size bytes, in batches of
// ten, and returns how many the log holds then.
func appendSized(t *testing.T, w *WAL, from, count, size int) int {
	t.Helper()
	for i := from; i < from+count; i += 10 {
		batch := make([]*types.Event, 10)
		for j := range batch {
			payload := make([]byte, size)
			for k := range payload {
				payload[k] = byte(i + j)
			}
			batch[j] = &types.Event{MessageId: fmt.Sprintf("m-%d", i+j), Topic: "t", Payload: payload, ScheduleTs: 1}
		}
		if err := w.AppendBatch(batch); err != nil {
			t.Fatal(err)
		}
	}
	return from + count
}

// checkEvents reads every event back, one at a time and in one range.
func checkEvents(t *testing.T, w *WAL, count int) {
	t.Helper()
	events, err := w.ReadEvents(0, int64(count-1))
	if err != nil || len(events) != count {
		t.Fatalf("read %d of %d events: %v", len(events), count, err)
	}
	for i, event := range events {
		single, err := w.ReadEvent(int64(i))
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range []*types.Event{event, single} {
			if e.Offset != int64(i) || e.MessageId != fmt.Sprintf("m-%d", i) || e.Payload[0] != byte(i) || e.Payload[len(e.Payload)-1] != byte(i) {
				t.Fatalf("event %d read back as %s at offset %d", i, e.MessageId, e.Offset)
			}
		}
	}
}

// The last batch of a segment runs past its preallocated size. The mapping,
// and the file under it, doubled then and stayed that long: an unencrypted log
// took twice its size on disk. A closed segment takes what it holds.
func TestWAL_ClosedPlaintextSegmentsTakeTheirSizeOnDisk(t *testing.T) {
	dir := t.TempDir()
	config := &WALConfig{SegmentSizeBytes: 1 << 20, IndexInterval: 10, FsyncMode: "batch"}
	w, err := NewWAL(dir, 0, config, nil)
	if err != nil {
		t.Fatal(err)
	}
	count := appendSized(t, w, 0, 400, 10_000)
	segments := w.GetSegments()
	closed := segments[:len(segments)-1]
	if len(closed) < 3 {
		t.Fatalf("%d closed segments, the test needs three", len(closed))
	}
	paths := make([]string, len(closed))
	sizes := make([]int64, len(closed))
	for i, segment := range closed {
		paths[i], sizes[i] = filepath.Join(dir, "segments", segment.GetFilename()), segment.GetSize()
		if got := fileSize(t, paths[i]); got != sizes[i] {
			t.Errorf("closed segment %d holds %d bytes and takes %d", i, sizes[i], got)
		}
	}
	checkEvents(t, w, count)

	// What earlier versions left is given back when the log is opened.
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	for _, path := range paths {
		if err := os.Truncate(path, 2<<20); err != nil {
			t.Fatal(err)
		}
	}
	w, err = NewWAL(dir, 0, config, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	for i, path := range paths {
		if got := fileSize(t, path); got != sizes[i] {
			t.Errorf("closed segment %d holds %d bytes and takes %d after the log was opened", i, sizes[i], got)
		}
	}
	count = appendSized(t, w, count, 200, 10_000)
	checkEvents(t, w, count)
}

// Zeros at the end of a closed segment whose successor is gone are not known
// to have been nothing else. The file is left as it is.
func TestWAL_OpeningKeepsTheTailOfASegmentWithoutARecordedEnd(t *testing.T) {
	dir := t.TempDir()
	paths := closedLog(t, dir, 3)
	if err := os.Remove(paths[1]); err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(paths[0], 1<<20); err != nil {
		t.Fatal(err)
	}
	w, err := NewWAL(dir, 0, damageConfig, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if got := fileSize(t, paths[0]); got != 1<<20 {
		t.Fatalf("the segment's file has %d bytes, want it left at %d", got, 1<<20)
	}
	if got := fmt.Sprint(offsetsOf(t, w)); got != "[0 2]" {
		t.Fatalf("log holds offsets %s", got)
	}
}

// A segment that has to grow does so by what the batch needs and a little to
// spare, not by its own size again, which the disk may not have.
func TestSegment_GrowsByWhatABatchNeeds(t *testing.T) {
	const size = 16 << 20
	dir := t.TempDir()
	segment, err := NewSegmentWithSize(dir, 0, true, nil, size)
	if err != nil {
		t.Fatal(err)
	}
	defer segment.Close()
	if segment.mmapData == nil {
		t.Skip("the segment is not mapped here")
	}
	path := filepath.Join(dir, "segments", segment.GetFilename())
	offset := int64(0)
	for segment.GetSize() <= size {
		event := &types.Event{MessageId: fmt.Sprint(offset), Topic: "t", Payload: make([]byte, 1<<20), ScheduleTs: 1, Offset: offset}
		if err := segment.AppendEvent(event, 10); err != nil {
			t.Fatal(err)
		}
		offset++
	}
	if got, most := fileSize(t, path), segment.GetSize()+mmapHeadroom; got > most {
		t.Fatalf("a segment of %d bytes grew to %d, want at most %d", segment.GetSize(), got, most)
	}
	if event, err := segment.ReadEvent(offset - 1); err != nil || event.Offset != offset-1 {
		t.Fatalf("read the last event: %v, %v", event, err)
	}
}
