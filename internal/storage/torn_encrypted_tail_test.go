package storage

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

// writeFourRecords writes four 600-byte events and returns the segment path
// and the byte range of the fourth record.
func writeFourRecords(t *testing.T, dir string, cipher *SegmentCipher) (path string, start, end int64) {
	t.Helper()
	cfg := &WALConfig{SegmentSizeBytes: 1 << 20, IndexInterval: 1000, FsyncMode: "every_event"}
	w, err := NewWAL(dir, 0, cfg, cipher)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ {
		if i == 3 {
			start = w.GetActiveSegment().GetSize()
		}
		if err := w.AppendEvent(&types.Event{MessageId: fmt.Sprint(i), Topic: "t", Payload: bytes.Repeat([]byte{1}, 600), ScheduleTs: 1}); err != nil {
			t.Fatal(err)
		}
	}
	end = w.GetActiveSegment().GetSize()
	path = filepath.Join(dir, "segments", w.GetActiveSegment().GetFilename())
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return path, start, end
}

func testCipher(t *testing.T, fill byte) *SegmentCipher {
	t.Helper()
	cipher, err := NewSegmentCipher(bytes.Repeat([]byte{fill}, 32), 0)
	if err != nil {
		t.Fatal(err)
	}
	return cipher
}

// A crash during a write leaves the final record with its length on disk and
// only part of the rest. A plaintext log cut it off and opened; an encrypted
// one refused to open, and check-log --repair failed the same way.
func TestTornFinalRecordIsCut(t *testing.T) {
	for _, encrypted := range []bool{false, true} {
		t.Run(fmt.Sprintf("encrypted=%t", encrypted), func(t *testing.T) {
			dir := t.TempDir()
			var cipher *SegmentCipher
			if encrypted {
				cipher = testCipher(t, 7)
			}
			path, start, end := writeFourRecords(t, dir, cipher)
			// Only the first 100 bytes of the fourth record reached the disk.
			overwrite(t, path, start+100, make([]byte, end-start-100))

			cfg := &WALConfig{SegmentSizeBytes: 1 << 20, IndexInterval: 1000, FsyncMode: "every_event"}
			reopened, err := NewWAL(dir, 0, cfg, cipher)
			if err != nil {
				t.Fatalf("a log with a torn final record did not open: %v", err)
			}
			defer reopened.Close()
			if got := fmt.Sprint(offsetsOf(t, reopened)); got != "[0 1 2]" {
				t.Fatalf("offsets %s, want [0 1 2]", got)
			}
		})
	}
}

func TestCheckLogRepairsTornEncryptedTail(t *testing.T) {
	dir := t.TempDir()
	cipher := testCipher(t, 7)
	path, start, end := writeFourRecords(t, dir, cipher)
	overwrite(t, path, start+100, make([]byte, end-start-100))
	if _, err := CheckLog(dir, cipher, true); err != nil {
		t.Fatalf("check-log --repair cannot handle a torn encrypted tail: %v", err)
	}
}

// A final record that was written completely and then changed is damage, not
// an interrupted write, and the log still refuses to open.
func TestCorruptFinalEncryptedRecordIsNotCut(t *testing.T) {
	dir := t.TempDir()
	cipher := testCipher(t, 7)
	path, start, end := writeFourRecords(t, dir, cipher)
	overwrite(t, path, start+200, []byte{0xFF, 0x00, 0xFF})
	overwrite(t, path, end-1, []byte{0x5A}) // a written tag, whatever byte it ended in
	cfg := &WALConfig{SegmentSizeBytes: 1 << 20, IndexInterval: 1000, FsyncMode: "every_event"}
	w, err := NewWAL(dir, 0, cfg, cipher)
	if err == nil {
		w.Close()
		t.Fatal("a log whose complete final record does not decrypt was opened")
	}
	if !strings.Contains(err.Error(), "wrong key or corrupt data") {
		t.Fatalf("unexpected error: %v", err)
	}
}

// The only record of a segment can be torn too. A wrong key fails that record
// as well, so it is taken for torn only when its whole authentication tag is
// still unwritten.
func TestTornOnlyEncryptedRecordIsCut(t *testing.T) {
	dir := t.TempDir()
	cipher := testCipher(t, 7)
	cfg := &WALConfig{SegmentSizeBytes: 1 << 20, IndexInterval: 1000, FsyncMode: "every_event"}
	w, err := NewWAL(dir, 0, cfg, cipher)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.AppendEvent(&types.Event{MessageId: "only", Topic: "t", Payload: bytes.Repeat([]byte{1}, 600), ScheduleTs: 1}); err != nil {
		t.Fatal(err)
	}
	end := w.GetActiveSegment().GetSize()
	path := filepath.Join(dir, "segments", w.GetActiveSegment().GetFilename())
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	overwrite(t, path, 64+100, make([]byte, end-64-100))
	reopened, err := NewWAL(dir, 0, cfg, cipher)
	if err != nil {
		t.Fatalf("a log whose only record is torn did not open: %v", err)
	}
	defer reopened.Close()
	if last := reopened.GetLastOffset(); last >= 0 {
		t.Fatalf("the torn record is still in the log: last offset %d", last)
	}
}

// writeTail writes count events of about 600 bytes into segments of segmentSize
// and closes the log. It returns the paths of its segments, and for the last
// one that holds events where each of its records begins and the last one ends.
func writeTail(t *testing.T, dir string, cipher *SegmentCipher, config *WALConfig, count int) (paths []string, bounds []int64) {
	t.Helper()
	w, err := NewWAL(dir, 0, config, cipher)
	if err != nil {
		t.Fatal(err)
	}
	segment := w.GetActiveSegment()
	for i := 0; i < count; i++ {
		if active := w.GetActiveSegment(); active != segment || i == 0 {
			segment, bounds = active, []int64{active.GetSize()}
		}
		if err := w.AppendEvent(&types.Event{MessageId: fmt.Sprint(i), Topic: "t", Payload: bytes.Repeat([]byte{1}, 600), ScheduleTs: 1}); err != nil {
			t.Fatal(err)
		}
		bounds = append(bounds, segment.GetSize())
	}
	for _, segment := range w.GetSegments() {
		paths = append(paths, filepath.Join(dir, "segments", segment.GetFilename()))
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return paths, bounds
}

// What a crash of the system leaves of writes that were not synced yet need not
// be a prefix of them: a page in the middle can be missing, and reads as
// zeros, with what was written after it in place. A plaintext log ends before
// the record that the hole is in, and so does an encrypted one. It used to take
// the record for one written with another key and refused to open.
func TestHoleInTheUnsyncedTailIsCut(t *testing.T) {
	config := &WALConfig{SegmentSizeBytes: 1 << 20, IndexInterval: 1000, FsyncMode: "every_event"}
	const count = 40
	for _, encrypted := range []bool{false, true} {
		for _, hole := range []struct{ at, size int64 }{
			{8 << 10, 4 << 10}, {12 << 10, 4 << 10}, {16 << 10, 4 << 10}, // pages
			{8192, 512}, {8704, 512}, {9216, 512}, {9728, 512}, // sectors
		} {
			t.Run(fmt.Sprintf("encrypted=%t, %d bytes at %d", encrypted, hole.size, hole.at), func(t *testing.T) {
				dir := t.TempDir()
				var cipher *SegmentCipher
				if encrypted {
					cipher = testCipher(t, 7)
				}
				paths, bounds := writeTail(t, dir, cipher, config, count)
				if hole.at+hole.size > bounds[count-1] {
					t.Fatalf("no whole record after the hole: the last begins at %d", bounds[count-1])
				}
				overwrite(t, paths[0], hole.at, make([]byte, hole.size))
				whole := 0 // records before the hole
				for bounds[whole+1] <= hole.at {
					whole++
				}

				check, err := CheckLog(dir, cipher, false)
				if err != nil {
					t.Fatal(err)
				}
				if len(check.Damage) != 1 || !check.Damage[0].EndOfLog || check.Events != int64(whole) {
					t.Fatalf("check-log found %d events, want %d, and %+v", check.Events, whole, check.Damage)
				}
				w, err := NewWAL(dir, 0, config, cipher)
				if err != nil {
					t.Fatalf("the log did not open: %v", err)
				}
				if got := len(offsetsOf(t, w)); got != whole || w.GetNextOffset() != int64(whole) {
					t.Fatalf("the log holds %d events and continues at %d, want %d", got, w.GetNextOffset(), whole)
				}
				// Nothing of what was cut comes back later.
				if err := w.AppendEvent(&types.Event{MessageId: "after", Topic: "t", Payload: []byte("x"), ScheduleTs: 1}); err != nil {
					t.Fatal(err)
				}
				if err := w.Close(); err != nil {
					t.Fatal(err)
				}
				w, err = NewWAL(dir, 0, config, cipher)
				if err != nil {
					t.Fatal(err)
				}
				defer w.Close()
				if got := len(offsetsOf(t, w)); got != whole+1 {
					t.Fatalf("the log holds %d events after a restart, want %d", got, whole+1)
				}
			})
		}
	}
}

// The first records of a segment can have been lost like that too. The key is
// known from the segments before it, if there are any.
func TestHoleInTheFirstRecordOfASegment(t *testing.T) {
	config := &WALConfig{SegmentSizeBytes: 8 << 10, IndexInterval: 1000, FsyncMode: "every_event"}
	for _, tc := range []struct {
		name  string
		count int
		opens bool
	}{{"after another segment", 20, true}, {"in the only segment", 8, false}} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			cipher := testCipher(t, 7)
			paths, bounds := writeTail(t, dir, cipher, config, tc.count)
			if (len(paths) > 1) != tc.opens || len(bounds) < 4 {
				t.Fatalf("%d segments, the last with %d records", len(paths), len(bounds)-1)
			}
			overwrite(t, paths[len(paths)-1], 512, make([]byte, 512))
			// A cipher that has not read anything yet.
			w, err := NewWAL(dir, 0, config, testCipher(t, 7))
			if !tc.opens {
				if err == nil {
					w.Close()
					t.Fatal("opened a log in which nothing shows that the key is right")
				}
				return
			}
			if err != nil {
				t.Fatalf("the log did not open: %v", err)
			}
			defer w.Close()
			if want := tc.count - (len(bounds) - 1); len(offsetsOf(t, w)) != want || w.GetNextOffset() != int64(want) {
				t.Fatalf("the log holds %d events and continues at %d, want %d", len(offsetsOf(t, w)), w.GetNextOffset(), want)
			}
		})
	}
}

// A hole says that a write did not finish only where the log can end. With the
// wrong key, in a closed segment, or before a record that the index knows, the
// log still refuses to open, and so it does for a record that was changed
// rather than lost, whatever follows it.
func TestEncryptedDamageThatIsNoInterruptedWriteIsRefused(t *testing.T) {
	const wrongKey = "wrong key or corrupt data"
	hole := make([]byte, 4<<10)
	for _, tc := range []struct {
		name     string
		config   WALConfig
		damage   []byte
		key      byte
		message  string
		repaired bool
	}{
		{name: "wrong key", config: WALConfig{SegmentSizeBytes: 1 << 20, IndexInterval: 1000}, damage: hole, key: 8, message: wrongKey},
		{name: "closed segment", config: WALConfig{SegmentSizeBytes: 16 << 10, IndexInterval: 1000}, damage: hole, key: 7, message: ErrLogDamaged.Error(), repaired: true},
		{name: "indexed record after it", config: WALConfig{SegmentSizeBytes: 1 << 20, IndexInterval: 1}, damage: hole, key: 7, message: ErrLogDamaged.Error(), repaired: true},
		{name: "changed bytes", config: WALConfig{SegmentSizeBytes: 1 << 20, IndexInterval: 1000}, damage: []byte{0xFF, 0x00, 0xFF}, key: 7, message: wrongKey},
		{name: "zeros that are no sector", config: WALConfig{SegmentSizeBytes: 1 << 20, IndexInterval: 1000}, damage: make([]byte, 500), key: 7, message: wrongKey},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			tc.config.FsyncMode = "every_event"
			paths, bounds := writeTail(t, dir, testCipher(t, 7), &tc.config, 40)
			at := int64(8 << 10)
			if len(tc.damage) < len(hole) {
				at = bounds[12] + 50 // inside a record, past its length
			}
			overwrite(t, paths[0], at, tc.damage)
			before, err := os.ReadFile(paths[0])
			if err != nil {
				t.Fatal(err)
			}
			w, err := NewWAL(dir, 0, &tc.config, testCipher(t, tc.key))
			if err == nil {
				w.Close()
				t.Fatal("the log opened")
			}
			if !strings.Contains(err.Error(), tc.message) {
				t.Fatalf("got %v, want %q", err, tc.message)
			}
			after, err := os.ReadFile(paths[0])
			if err != nil || !bytes.Equal(before, after) {
				t.Fatalf("the refused log was changed (%v)", err)
			}
			check, err := CheckLog(dir, testCipher(t, tc.key), true)
			if tc.repaired != (err == nil && len(check.Damage) == 1 && check.Damage[0].Repaired) {
				t.Fatalf("check-log --repair: %+v, %v", check, err)
			}
		})
	}
}
