package storage

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

func testAuditCipher(t *testing.T) *SegmentCipher {
	t.Helper()
	cipher, err := NewSegmentCipher(bytes.Repeat([]byte{0x42}, 32), 0)
	if err != nil {
		t.Fatal(err)
	}
	return cipher
}

// Encrypted WALs write through a 4 MiB bufio.Writer. Under periodic fsync,
// records must become visible to ReadEvent, ReadEvents, and ReadEventsByTime
// immediately even before the background periodic flush runs.
func TestEncryptedPeriodicWAL_ReadVisibilityBeforeFlush(t *testing.T) {
	w, err := NewWAL(t.TempDir(), 0, &WALConfig{
		SegmentSizeBytes: 1 << 20,
		IndexInterval:    10,
		FsyncMode:        "periodic",
		FlushIntervalMS:  60_000, // keep background flusher quiet during the test
	}, testAuditCipher(t))
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()

	baseTS := time.Now().UnixMilli()
	for i := 0; i < 5; i++ {
		if err := w.AppendEvent(&types.Event{
			MessageId:  fmt.Sprintf("enc-vis-%d", i),
			Topic:      "orders",
			ScheduleTs: baseTS + int64(i*10),
			Payload:    []byte(fmt.Sprintf("payload-%d", i)),
		}); err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
	}

	// Point read
	ev, err := w.ReadEvent(3)
	if err != nil {
		t.Fatalf("ReadEvent(3) before periodic flush: %v", err)
	}
	if ev.GetMessageId() != "enc-vis-3" || string(ev.GetPayload()) != "payload-3" {
		t.Fatalf("unexpected point-read event: %+v", ev)
	}

	// Append one more buffered record so ReadEvents exercises the buffered check too.
	if err := w.AppendEvent(&types.Event{
		MessageId:  "enc-vis-5",
		Topic:      "orders",
		ScheduleTs: baseTS + 50,
		Payload:    []byte("payload-5"),
	}); err != nil {
		t.Fatal(err)
	}
	events, err := w.ReadEvents(0, 5)
	if err != nil {
		t.Fatalf("ReadEvents(0,5) before periodic flush: %v", err)
	}
	if len(events) != 6 || events[5].GetMessageId() != "enc-vis-5" {
		t.Fatalf("ReadEvents got %d events, want 6 ending at enc-vis-5", len(events))
	}

	// Append one more buffered record so ReadEventsByTime exercises the buffered check too.
	if err := w.AppendEvent(&types.Event{
		MessageId:  "enc-vis-6",
		Topic:      "orders",
		ScheduleTs: baseTS + 60,
		Payload:    []byte("payload-6"),
	}); err != nil {
		t.Fatal(err)
	}
	byTime, err := w.ReadEventsByTime(baseTS, baseTS+100)
	if err != nil {
		t.Fatalf("ReadEventsByTime before periodic flush: %v", err)
	}
	if len(byTime) != 7 || byTime[6].GetMessageId() != "enc-vis-6" {
		t.Fatalf("ReadEventsByTime got %d events, want 7 ending at enc-vis-6", len(byTime))
	}
}

// Truncating an active encrypted segment must seek segmentFile to the cut
// position and reset its buffered writer so subsequent appends do not leave a
// zero-filled hole past EOF.
func TestEncryptedSegment_TruncateThenReappend(t *testing.T) {
	dir := t.TempDir()
	cipher := testAuditCipher(t)
	seg, err := NewSegmentWithSize(dir, 0, true, cipher, 1<<20)
	if err != nil {
		t.Fatal(err)
	}

	now := time.Now().UnixMilli()
	for i := int64(0); i < 6; i++ {
		if err := seg.AppendEvent(&types.Event{
			MessageId:  fmt.Sprintf("orig-%d", i),
			Topic:      "orders",
			Offset:     i,
			Term:       1,
			ScheduleTs: now + i,
			Payload:    []byte(fmt.Sprintf("orig-payload-%d", i)),
		}, 2); err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
	}

	if _, err := seg.TruncateAfterOffset(2); err != nil {
		t.Fatalf("TruncateAfterOffset(2): %v", err)
	}
	if got := seg.GetLastOffset(); got != 2 {
		t.Fatalf("last offset after truncate = %d, want 2", got)
	}

	// Append replacements directly onto the truncated encrypted segment.
	for i := int64(3); i < 6; i++ {
		if err := seg.AppendEvent(&types.Event{
			MessageId:  fmt.Sprintf("repl-%d", i),
			Topic:      "orders",
			Offset:     i,
			Term:       2,
			ScheduleTs: now + i,
			Payload:    []byte(fmt.Sprintf("repl-payload-%d", i)),
		}, 2); err != nil {
			t.Fatalf("re-append %d: %v", i, err)
		}
	}
	filename := seg.GetFilename()
	if err := seg.Close(); err != nil {
		t.Fatalf("close segment: %v", err)
	}

	// Reopen from disk and verify every record decodes cleanly with no corrupt tail.
	reopened, err := OpenSegment(dir, filename, cipher)
	if err != nil {
		t.Fatalf("reopen truncated+reappended encrypted segment: %v", err)
	}
	defer reopened.Close()
	if invalid, pos, why := reopened.InvalidTail(); invalid {
		t.Fatalf("reopened encrypted segment has invalid tail at %d: %s", pos, why)
	}
	if got := reopened.GetLastOffset(); got != 5 {
		t.Fatalf("reopened last offset = %d, want 5", got)
	}
	for i := int64(0); i < 6; i++ {
		ev, err := reopened.ReadEvent(i)
		if err != nil {
			t.Fatalf("read offset %d after reopen: %v", i, err)
		}
		wantPrefix := fmt.Sprintf("orig-%d", i)
		if i >= 3 {
			wantPrefix = fmt.Sprintf("repl-%d", i)
		}
		if ev.GetMessageId() != wantPrefix {
			t.Fatalf("offset %d got %q, want %q", i, ev.GetMessageId(), wantPrefix)
		}
	}
}

// Reopening a multi-segment plaintext WAL must immediately deactivate
// historical segments so they do not keep RW mmap views or recordBuf pinned in RSS.
func TestReopenedMultiSegmentPlaintextWAL_DeactivatesHistoricalSegments(t *testing.T) {
	dir := t.TempDir()
	cfg := &WALConfig{
		SegmentSizeBytes: 512,
		IndexInterval:    1,
		FsyncMode:        "batch",
		FlushIntervalMS:  50,
	}
	w, err := NewWAL(dir, 0, cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UnixMilli()
	const total = 20
	for i := 0; i < total; i++ {
		if err := w.AppendEvent(&types.Event{
			MessageId:  fmt.Sprintf("seg-ev-%d", i),
			Topic:      "orders",
			ScheduleTs: now + int64(i),
			Payload:    bytes.Repeat([]byte{'a' + byte(i%26)}, 128),
		}); err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := NewWAL(dir, 0, cfg, nil)
	if err != nil {
		t.Fatalf("reopen WAL: %v", err)
	}
	defer reopened.Close()

	segs := reopened.GetSegments()
	if len(segs) < 3 {
		t.Fatalf("expected >= 3 segments for test, got %d", len(segs))
	}
	for i, seg := range segs[:len(segs)-1] {
		if seg.IsActive() {
			t.Errorf("historical segment %d (%s) is still active after reopen", i, seg.GetFilename())
		}
		seg.mu.RLock()
		hasMmap := seg.mmapData != nil
		hasRecBuf := seg.recordBuf != nil
		seg.mu.RUnlock()
		if hasMmap {
			t.Errorf("historical segment %d (%s) still holds an mmap view after reopen", i, seg.GetFilename())
		}
		if hasRecBuf {
			t.Errorf("historical segment %d (%s) still holds recordBuf after reopen", i, seg.GetFilename())
		}
	}
	if !segs[len(segs)-1].IsActive() {
		t.Fatal("final segment should remain active after reopen")
	}

	// All events across historical and active segments remain readable.
	got, err := reopened.ReadEvents(0, total-1)
	if err != nil {
		t.Fatalf("ReadEvents across deactivated segments: %v", err)
	}
	if len(got) != total {
		t.Fatalf("ReadEvents returned %d events, want %d", len(got), total)
	}
}

// Malformed or truncated record buffers must return errors rather than panicking
// with out-of-bounds slices, and readEventFile must reject record lengths <= 4.
func TestSegmentParsing_RejectsShortLengthsWithoutPanicking(t *testing.T) {
	// Build one valid record (without 4-byte length prefix) and test every
	// truncated prefix from 0 to len-1.
	seg, err := NewSegmentWithSize(t.TempDir(), 0, true, nil, 64<<10)
	if err != nil {
		t.Fatal(err)
	}
	defer seg.Close()

	raw, err := seg.buildEventRecord(&types.Event{
		MessageId:  "msg-1",
		Topic:      "topic-1",
		Offset:     0,
		Term:       1,
		ScheduleTs: 12345,
		Payload:    []byte("hello"),
		Meta:       map[string]string{"k1": "v1", "k2": "v2"},
	})
	if err != nil {
		t.Fatal(err)
	}
	body := raw[4:]
	for cut := 0; cut < len(body); cut++ {
		if _, err := parseEventRecordWithoutLength(body[:cut]); err == nil {
			t.Fatalf("expected error parsing truncated record of length %d/%d", cut, len(body))
		}
	}

	// Also verify readEventFile handles a corrupt length field in [1..4] without panicking.
	dir := t.TempDir()
	corruptSeg, err := NewSegmentWithSize(dir, 0, true, nil, 64<<10)
	if err != nil {
		t.Fatal(err)
	}
	// Deactivate so reads use readEventFile rather than mmap, then write a 4-byte length = 2.
	if err := corruptSeg.Deactivate(); err != nil {
		t.Fatal(err)
	}
	segPath := filepath.Join(dir, "segments", corruptSeg.GetFilename())
	f, err := os.OpenFile(segPath, os.O_RDWR, 0644)
	if err != nil {
		t.Fatal(err)
	}
	var badLen [4]byte
	binary.BigEndian.PutUint32(badLen[:], 2)
	if _, err := f.WriteAt(badLen[:], 64); err != nil {
		f.Close()
		t.Fatal(err)
	}
	f.Close()

	corruptSeg.mu.Lock()
	corruptSeg.sizeBytes = 68
	corruptSeg.lastOffset.Store(0)
	corruptSeg.mu.Unlock()

	ev, err := corruptSeg.ReadEvent(0)
	if err == nil && ev != nil {
		t.Fatalf("expected nil/error on length=2 record, got %+v", ev)
	}
	_ = corruptSeg.Close()
}

// ReloadSegments must resynchronize appendSeq with nextOffset so subsequent
// appends never stall waiting on waitAppendTurn.
func TestWAL_ReloadSegmentsResetsAppendSeq(t *testing.T) {
	w, err := NewWAL(t.TempDir(), 0, &WALConfig{
		SegmentSizeBytes: 1 << 20,
		IndexInterval:    10,
		FsyncMode:        "batch",
		FlushIntervalMS:  50,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()

	now := time.Now().UnixMilli()
	for i := 0; i < 4; i++ {
		if err := w.AppendEvent(&types.Event{
			MessageId:  fmt.Sprintf("pre-%d", i),
			Topic:      "orders",
			ScheduleTs: now,
			Payload:    []byte("x"),
		}); err != nil {
			t.Fatal(err)
		}
	}
	// Simulate an out-of-band offset shift (e.g., files replaced before ReloadSegments).
	w.appendSeq.Store(0)
	if err := w.ReloadSegments(); err != nil {
		t.Fatalf("ReloadSegments: %v", err)
	}

	done := make(chan error, 1)
	go func() {
		done <- w.AppendEvent(&types.Event{
			MessageId:  "post-reload",
			Topic:      "orders",
			ScheduleTs: now,
			Payload:    []byte("y"),
		})
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("append after ReloadSegments failed: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("append after ReloadSegments deadlocked in waitAppendTurn")
	}
}
