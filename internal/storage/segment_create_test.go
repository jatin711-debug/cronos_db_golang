package storage

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

// A segment file gets its name once its header is on disk. A crash before that
// leaves a file that is no segment: the log opens, removes it, and makes the
// segment again when it is due.
func TestWAL_CrashWhileCreatingASegment(t *testing.T) {
	dir := t.TempDir()
	paths := closedLog(t, dir, 3)
	// The log as it was before it had its last, empty segment.
	header, err := os.ReadFile(paths[3])
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(paths[3]); err != nil {
		t.Fatal(err)
	}
	unpublished, err := writeUnpublishedSegment(paths[3], header[:64], 1024)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(paths[3]); !os.IsNotExist(err) {
		t.Fatalf("the segment has its name before it is published: %v", err)
	}

	w, err := NewWAL(dir, 0, damageConfig, nil)
	if err != nil {
		t.Fatalf("the log did not open: %v", err)
	}
	defer w.Close()
	if _, err := os.Stat(unpublished); !os.IsNotExist(err) {
		t.Fatalf("what was left of the segment is still there: %v", err)
	}
	appendAndReopen(t, w, dir, 3)
}

// appendAndReopen appends two events, which start new segments, and checks that
// the log holds count events before them, then and after a restart.
func appendAndReopen(t *testing.T, w *WAL, dir string, count int64) {
	t.Helper()
	for i := range int64(2) {
		event := &types.Event{MessageId: fmt.Sprintf("later-%d", i), Topic: "orders", Payload: make([]byte, 2048), ScheduleTs: 1}
		if err := w.AppendEvent(event); err != nil {
			t.Fatal(err)
		}
		if event.Offset != count+i {
			t.Fatalf("appended at offset %d, want %d", event.Offset, count+i)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := NewWAL(dir, 0, damageConfig, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	offsets := offsetsOf(t, reopened)
	for i, offset := range offsets {
		if offset != offsets[0]+int64(i) {
			t.Fatalf("log holds offsets %v", offsets)
		}
	}
	if last := reopened.GetLastOffset(); last != count+1 || len(offsets) < 2 {
		t.Fatalf("log ends at offset %d and holds %v, want an end at %d", last, offsets, count+1)
	}
}

// A segment that cannot be made leaves the log as it was, whatever step fails
// before the file has its name: the full segment takes the next append, and
// that one tries again. A header that could not be written used to stop the
// log, and left a file without one.
func TestWAL_SegmentThatCannotBeWrittenIsTriedAgain(t *testing.T) {
	for _, tc := range []struct {
		name    string
		blocked func(dir string) string
	}{
		{"file", func(dir string) string {
			return filepath.Join(dir, "segments", fmt.Sprintf("%020d.log", 1)+unpublishedSuffix)
		}},
		{"index", func(dir string) string {
			return filepath.Join(dir, "index", fmt.Sprintf("%020d.index", 1))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			w := oneEventSegments(t, dir, 0)
			defer w.Close()
			blocked := tc.blocked(dir)
			if err := os.MkdirAll(filepath.Join(blocked, "in-the-way"), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := w.AppendEvent(&types.Event{MessageId: "first", Topic: "orders", Payload: make([]byte, 2048), ScheduleTs: 1}); err != nil {
				t.Fatal(err)
			}
			if err := w.Failure(); err != nil {
				t.Fatalf("the log failed: %v", err)
			}
			if got := len(w.GetSegments()); got != 1 {
				t.Fatalf("%d segments, want 1 while the next cannot be made", got)
			}
			if _, err := os.Stat(filepath.Join(dir, "segments", fmt.Sprintf("%020d.log", 1))); !os.IsNotExist(err) {
				t.Fatalf("a segment that could not be made has its file: %v", err)
			}
			if err := os.RemoveAll(blocked); err != nil {
				t.Fatal(err)
			}
			appendAndReopen(t, w, dir, 1)
		})
	}
}

// Versions before 1.0 gave a segment file its name first. A crash before the
// header was on disk left the file empty, or as long as the space reserved for
// it and zero, and the partition refused to start: "read header: EOF". Such a
// file holds nothing. check-log says what it is and changes nothing.
func TestWAL_OpensAfterACrashLeftASegmentWithoutHeader(t *testing.T) {
	for _, left := range []struct {
		name string
		size int64
	}{{"empty", 0}, {"shorter than a header", 40}, {"zeros", 2 << 20}} {
		for _, tc := range []struct {
			name  string
			setup func(t *testing.T, dir string) (path string, next int64)
		}{
			{"after a rotation", func(t *testing.T, dir string) (string, int64) {
				return closedLog(t, dir, 3)[3], 3
			}},
			{"in a new log", func(t *testing.T, dir string) (string, int64) {
				return closedLog(t, dir, 0)[0], 0
			}},
			{"in a log restarted at an offset", func(t *testing.T, dir string) (string, int64) {
				w := oneEventSegments(t, dir, 2)
				if err := w.ResetTo(40); err != nil {
					t.Fatal(err)
				}
				path := filepath.Join(dir, "segments", w.GetSegments()[0].GetFilename())
				if err := w.Close(); err != nil {
					t.Fatal(err)
				}
				return path, 40
			}},
		} {
			t.Run(tc.name+", "+left.name, func(t *testing.T) {
				dir := t.TempDir()
				path, next := tc.setup(t, dir)
				if err := os.WriteFile(path, make([]byte, left.size), 0o644); err != nil {
					t.Fatal(err)
				}

				for _, repair := range []bool{false, true} {
					check, err := CheckLog(dir, nil, repair)
					if err != nil {
						t.Fatalf("check-log, repair=%v: %v", repair, err)
					}
					if len(check.Damage) != 1 || !check.Damage[0].EndOfLog || check.Damage[0].Repaired ||
						check.Damage[0].Segment != filepath.Base(path) || check.Damage[0].AfterOffset != next-1 {
						t.Fatalf("check-log, repair=%v, found %+v", repair, check.Damage)
					}
					if got := fileSize(t, path); got != left.size {
						t.Fatalf("check-log changed the file: %d bytes, had %d", got, left.size)
					}
				}

				w, err := NewWAL(dir, 0, damageConfig, nil)
				if err != nil {
					t.Fatalf("the log did not open: %v", err)
				}
				defer w.Close()
				if got := w.GetNextOffset(); got != next {
					t.Fatalf("the log continues at offset %d, want %d", got, next)
				}
				appendAndReopen(t, w, dir, next)
			})
		}
	}
}

// A last segment file without a header is only taken for an unfinished one
// when nothing speaks for records in it. Anything else is damage, to the node
// and to check-log.
func TestWAL_SegmentWithoutHeaderThatMayHoldRecordsIsRefused(t *testing.T) {
	zero := func(t *testing.T, path string) {
		t.Helper()
		if err := os.WriteFile(path, make([]byte, 4096), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		name   string
		damage func(t *testing.T, dir string, paths []string)
	}{
		{"records after the header", func(t *testing.T, dir string, paths []string) {
			// The last segment with a record: the empty one after it goes.
			if err := os.Remove(paths[3]); err != nil {
				t.Fatal(err)
			}
			overwrite(t, paths[2], 0, make([]byte, 64))
		}},
		{"a byte far behind", func(t *testing.T, dir string, paths []string) {
			zero(t, paths[3])
			overwrite(t, paths[3], 3<<20, []byte{1})
		}},
		{"entries in its index", func(t *testing.T, dir string, paths []string) {
			if err := os.Remove(paths[3]); err != nil {
				t.Fatal(err)
			}
			zero(t, paths[2]) // its index still says that it held an event
		}},
		{"offsets missing before it", func(t *testing.T, dir string, paths []string) {
			zero(t, paths[3])
			if err := os.Remove(paths[2]); err != nil {
				t.Fatal(err)
			}
		}},
		{"a segment before it that ends in something else", func(t *testing.T, dir string, paths []string) {
			zero(t, paths[3])
			info, err := os.Stat(paths[2])
			if err != nil {
				t.Fatal(err)
			}
			overwrite(t, paths[2], info.Size(), []byte{0, 0, 0, 99, 1, 2, 3})
		}},
		{"segments after it", func(t *testing.T, dir string, paths []string) {
			zero(t, paths[2])
			if err := os.Remove(filepath.Join(dir, "index", fmt.Sprintf("%020d.index", 2))); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			paths := closedLog(t, dir, 3)
			tc.damage(t, dir, paths)
			for _, repair := range []bool{false, true} {
				if check, err := CheckLog(dir, nil, repair); err == nil {
					t.Fatalf("check-log, repair=%v, accepted the log: %+v", repair, check)
				}
			}
			w, err := NewWAL(dir, 0, damageConfig, nil)
			if err == nil {
				w.Close()
				t.Fatal("the log opened")
			}
			if errors.Is(err, os.ErrNotExist) {
				t.Fatalf("the log was refused for another reason: %v", err)
			}
			if _, err := os.Stat(paths[2]); err != nil && tc.name != "offsets missing before it" {
				t.Fatalf("the refused log lost a file: %v", err)
			}
		})
	}
}
