package storage

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
)

// cutOf cuts w's log now.
func cutOf(t *testing.T, w *WAL) *CheckpointCut {
	t.Helper()
	cuts, err := CutCheckpoints([]*WAL{w})
	if err != nil {
		t.Fatal(err)
	}
	return cuts[0]
}

// received puts what a reader of the files gets, Size bytes of each, into a
// new directory, or fails as the reader does.
func received(t *testing.T, files []CheckpointFile) (string, error) {
	t.Helper()
	staging := t.TempDir()
	for _, file := range files {
		dir := "segments"
		if file.IsIndex {
			dir = "index"
		}
		if err := os.MkdirAll(filepath.Join(staging, dir), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := copyFilePrefix(file.Path, filepath.Join(staging, dir, file.Filename), file.Size); err != nil {
			return "", err
		}
	}
	return staging, nil
}

// A linked cut is the log as it was, whatever the log does next: it grows, and
// retention removes the segments the cut holds. Neither waits for the cut to
// be read, and the partition's data directory gains no copy of the log.
func TestLinkedCutKeepsTheLogWhileTheLogMovesOn(t *testing.T) {
	w := openWAL(t, t.TempDir())
	appendTagged(t, w, "log", 40)
	served := filepath.Join(w.GetDataDir(), ServedSnapshotDir)
	files, last, err := cutOf(t, w).LinkTo(served)
	if err != nil {
		t.Fatal(err)
	}
	if last != 39 {
		t.Fatalf("cut ends at offset %d, want 39", last)
	}
	for _, file := range files {
		if file.IsIndex {
			continue
		}
		own, err := os.Stat(filepath.Join(w.GetDataDir(), "segments", file.Filename))
		if err != nil {
			t.Fatal(err)
		}
		if linked, err := os.Stat(file.Path); err != nil || !os.SameFile(own, linked) {
			t.Fatalf("%s was copied, not linked (%v)", file.Filename, err)
		}
	}

	appendTagged(t, w, "log", 40)
	// Both would wait forever if the cut were still held.
	if dropped, err := w.DropBelow(40); err != nil || dropped == 0 {
		t.Fatalf("retention removed %d segments: %v", dropped, err)
	}

	staging, err := received(t, files)
	if err != nil {
		t.Fatalf("read the cut: %v", err)
	}
	target := openWAL(t, t.TempDir())
	if err := target.InstallCheckpoint(staging, last); err != nil {
		t.Fatalf("install what was read: %v", err)
	}
	if tag, count := generation(t, target); tag != "log" || count != 40 {
		t.Fatalf("the cut holds %d %q entries, want 40", count, tag)
	}
}

// A replica that discards the end of its log takes entries out of the files a
// cut shares with it. What is left of the cut cannot be read as if it were
// whole.
func TestLinkedCutOfALogCutShortCannotBeReadAsWhole(t *testing.T) {
	w := openWAL(t, t.TempDir())
	appendTagged(t, w, "log", 5)
	files, _, err := cutOf(t, w).LinkTo(filepath.Join(w.GetDataDir(), ServedSnapshotDir))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.TruncateToOffset(2); err != nil {
		t.Fatal(err)
	}
	// Entries of another leader follow. They go to a new segment: were they
	// written where the old ones were, they would be read as part of the cut.
	appendTagged(t, w, "other", 40)
	if _, err := received(t, files); !errors.Is(err, io.EOF) {
		t.Fatalf("reading a cut that lost entries: %v, want the end of the file", err)
	}
}

// Without hard links the files are copied, and the cut is released all the
// same.
func TestCutIsCopiedWhereFilesCannotBeLinked(t *testing.T) {
	linkFile = func(string, string) error { return errors.ErrUnsupported }
	t.Cleanup(func() { linkFile = os.Link })
	w := openWAL(t, t.TempDir())
	appendTagged(t, w, "log", 40)
	files, last, err := cutOf(t, w).LinkTo(filepath.Join(w.GetDataDir(), ServedSnapshotDir))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.DropBelow(40); err != nil {
		t.Fatal(err)
	}
	staging, err := received(t, files)
	if err != nil {
		t.Fatal(err)
	}
	target := openWAL(t, t.TempDir())
	if err := target.InstallCheckpoint(staging, last); err != nil {
		t.Fatal(err)
	}
	if _, count := generation(t, target); count != 40 {
		t.Fatalf("the copy holds %d entries, want 40", count)
	}
}
