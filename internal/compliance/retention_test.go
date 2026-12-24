package compliance

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestNewEnforcer(t *testing.T) {
	tmpDir := t.TempDir()
	policy := RetentionPolicy{
		MaxAge:       24 * time.Hour,
		MaxSizeBytes: 1024 * 1024,
	}
	e := NewEnforcer(tmpDir, policy)
	if e == nil {
		t.Fatal("NewEnforcer should not return nil")
	}
	if e.dataDir != tmpDir {
		t.Errorf("expected dataDir %s, got %s", tmpDir, e.dataDir)
	}
}

func TestEnforcer_Run_NoPolicy(t *testing.T) {
	tmpDir := t.TempDir()
	segmentsDir := filepath.Join(tmpDir, "segments")
	os.MkdirAll(segmentsDir, 0755)
	segmentFile := filepath.Join(segmentsDir, "00000000000000000001.log")
	os.WriteFile(segmentFile, []byte("data"), 0644)

	e := NewEnforcer(tmpDir, RetentionPolicy{})
	if err := e.Run(context.Background()); err != nil {
		t.Fatalf("Run failed: %v", err)
	}

	// File should still exist
	if _, err := os.Stat(segmentFile); os.IsNotExist(err) {
		t.Error("file should still exist with no policy")
	}
}

func TestEnforcer_Run_Age(t *testing.T) {
	tmpDir := t.TempDir()
	segmentsDir := filepath.Join(tmpDir, "segments")
	os.MkdirAll(segmentsDir, 0755)
	oldFile := filepath.Join(segmentsDir, "00000000000000000001.log")
	newFile := filepath.Join(segmentsDir, "00000000000000000002.log")

	os.WriteFile(oldFile, []byte("old"), 0644)
	os.WriteFile(newFile, []byte("new"), 0644)

	// Make old file actually old
	oldTime := time.Now().Add(-48 * time.Hour)
	os.Chtimes(oldFile, oldTime, oldTime)

	policy := RetentionPolicy{MaxAge: 24 * time.Hour}
	e := NewEnforcer(tmpDir, policy)
	if err := e.Run(context.Background()); err != nil {
		t.Fatalf("Run failed: %v", err)
	}

	if _, err := os.Stat(oldFile); !os.IsNotExist(err) {
		t.Error("old file should be deleted")
	}
	if _, err := os.Stat(newFile); os.IsNotExist(err) {
		t.Error("new file should still exist")
	}
}

func TestEnforcer_Run_Age_ContextCancel(t *testing.T) {
	tmpDir := t.TempDir()
	segmentsDir := filepath.Join(tmpDir, "segments")
	os.MkdirAll(segmentsDir, 0755)
	oldFile := filepath.Join(segmentsDir, "00000000000000000001.log")
	os.WriteFile(oldFile, []byte("old"), 0644)
	oldTime := time.Now().Add(-48 * time.Hour)
	os.Chtimes(oldFile, oldTime, oldTime)

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // immediately cancel

	policy := RetentionPolicy{MaxAge: 24 * time.Hour}
	e := NewEnforcer(tmpDir, policy)
	err := e.Run(ctx)
	if err == nil {
		t.Error("expected error for cancelled context")
	}
}

func TestEnforcer_Run_Size(t *testing.T) {
	tmpDir := t.TempDir()
	segmentsDir := filepath.Join(tmpDir, "segments")
	os.MkdirAll(segmentsDir, 0755)
	file1 := filepath.Join(segmentsDir, "00000000000000000001.log")
	file2 := filepath.Join(segmentsDir, "00000000000000000002.log")
	file3 := filepath.Join(segmentsDir, "00000000000000000003.log")

	// Write files with known sizes. file3 is the active (highest offset) segment.
	os.WriteFile(file1, make([]byte, 100), 0644)
	os.WriteFile(file2, make([]byte, 100), 0644)
	os.WriteFile(file3, make([]byte, 100), 0644)

	// Make file1 older than file2 so it is deleted first.
	oldTime := time.Now().Add(-2 * time.Hour)
	os.Chtimes(file1, oldTime, oldTime)
	os.Chtimes(file2, time.Now(), time.Now())

	policy := RetentionPolicy{MaxSizeBytes: 150}
	e := NewEnforcer(tmpDir, policy)
	if err := e.Run(context.Background()); err != nil {
		t.Fatalf("Run failed: %v", err)
	}

	// Oldest non-active file should be deleted to get non-active total under 150 bytes
	if _, err := os.Stat(file1); !os.IsNotExist(err) {
		t.Error("oldest non-active file should be deleted")
	}
	if _, err := os.Stat(file2); !os.IsNotExist(err) {
		t.Error("both closed segments must be deleted to include the active segment in the 150-byte budget")
	}
	if _, err := os.Stat(file3); os.IsNotExist(err) {
		t.Error("active segment should still exist")
	}
}

func TestEnforcer_Run_Size_UnderLimit(t *testing.T) {
	tmpDir := t.TempDir()
	segmentsDir := filepath.Join(tmpDir, "segments")
	os.MkdirAll(segmentsDir, 0755)
	smallFile := filepath.Join(segmentsDir, "00000000000000000001.log")
	os.WriteFile(smallFile, []byte("x"), 0644)

	policy := RetentionPolicy{MaxSizeBytes: 10000}
	e := NewEnforcer(tmpDir, policy)
	if err := e.Run(context.Background()); err != nil {
		t.Fatalf("Run failed: %v", err)
	}

	if _, err := os.Stat(smallFile); os.IsNotExist(err) {
		t.Error("file should still exist when under limit")
	}
}

func TestEnforcer_Run_Size_ContextCancel(t *testing.T) {
	tmpDir := t.TempDir()
	segmentsDir := filepath.Join(tmpDir, "segments")
	os.MkdirAll(segmentsDir, 0755)
	file1 := filepath.Join(segmentsDir, "00000000000000000001.log")
	file2 := filepath.Join(segmentsDir, "00000000000000000002.log")
	os.WriteFile(file1, make([]byte, 100), 0644)
	os.WriteFile(file2, make([]byte, 100), 0644)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	policy := RetentionPolicy{MaxSizeBytes: 1}
	e := NewEnforcer(tmpDir, policy)
	err := e.Run(ctx)
	if err == nil {
		t.Error("expected error for cancelled context")
	}
}

func TestEnforcer_Run_BothPolicies(t *testing.T) {
	tmpDir := t.TempDir()
	segmentsDir := filepath.Join(tmpDir, "segments")
	os.MkdirAll(segmentsDir, 0755)
	oldFile := filepath.Join(segmentsDir, "00000000000000000001.log")
	bigFile := filepath.Join(segmentsDir, "00000000000000000002.log")
	activeFile := filepath.Join(segmentsDir, "00000000000000000003.log")

	os.WriteFile(oldFile, []byte("old"), 0644)
	os.WriteFile(bigFile, make([]byte, 200), 0644)
	os.WriteFile(activeFile, []byte("active"), 0644)

	oldTime := time.Now().Add(-48 * time.Hour)
	os.Chtimes(oldFile, oldTime, oldTime)

	policy := RetentionPolicy{
		MaxAge:       24 * time.Hour,
		MaxSizeBytes: 150,
	}
	e := NewEnforcer(tmpDir, policy)
	if err := e.Run(context.Background()); err != nil {
		t.Fatalf("Run failed: %v", err)
	}

	if _, err := os.Stat(oldFile); !os.IsNotExist(err) {
		t.Error("old file should be deleted by age policy")
	}
	if _, err := os.Stat(bigFile); !os.IsNotExist(err) {
		t.Error("big file should be deleted by size policy")
	}
	if _, err := os.Stat(activeFile); os.IsNotExist(err) {
		t.Error("active segment should still exist")
	}
}

func TestEnforcer_enforceAge_SkipDirs(t *testing.T) {
	tmpDir := t.TempDir()
	subDir := filepath.Join(tmpDir, "partition-1")
	segmentsDir := filepath.Join(subDir, "segments")
	os.MkdirAll(segmentsDir, 0755)
	oldFile := filepath.Join(segmentsDir, "00000000000000000001.log")
	activeFile := filepath.Join(segmentsDir, "00000000000000000002.log")
	os.WriteFile(oldFile, []byte("old"), 0644)
	os.WriteFile(activeFile, []byte("active"), 0644)
	oldTime := time.Now().Add(-48 * time.Hour)
	os.Chtimes(oldFile, oldTime, oldTime)

	policy := RetentionPolicy{MaxAge: 24 * time.Hour}
	e := NewEnforcer(tmpDir, policy)
	if err := e.Run(context.Background()); err != nil {
		t.Fatalf("Run failed: %v", err)
	}

	if _, err := os.Stat(oldFile); !os.IsNotExist(err) {
		t.Error("old file in subdir should be deleted")
	}
	if _, err := os.Stat(activeFile); os.IsNotExist(err) {
		t.Error("active segment should still exist")
	}
}

func TestEnforcer_enforceAge_Unreadable(t *testing.T) {
	tmpDir := t.TempDir()
	policy := RetentionPolicy{MaxAge: 24 * time.Hour}
	e := NewEnforcer(tmpDir, policy)
	// Running on empty dir should not error
	if err := e.Run(context.Background()); err != nil {
		t.Fatalf("Run failed on empty dir: %v", err)
	}
}

func TestEnforcer_SafeExclusions(t *testing.T) {
	tmpDir := t.TempDir()

	// 1. Create protected directories
	raftDir := filepath.Join(tmpDir, "raft")
	pebbleDir := filepath.Join(tmpDir, "dedup")
	indexDir := filepath.Join(tmpDir, "index")
	os.MkdirAll(raftDir, 0755)
	os.MkdirAll(pebbleDir, 0755)
	os.MkdirAll(indexDir, 0755)

	// 2. Create actual WAL segments inside segments directory. Add an active segment
	// with a higher offset so the old log file is eligible for deletion.
	segmentsDir := filepath.Join(tmpDir, "segments")
	os.MkdirAll(segmentsDir, 0755)
	logFile := filepath.Join(segmentsDir, "00000000000000000001.log")
	activeFile := filepath.Join(segmentsDir, "00000000000000000002.log")
	os.WriteFile(logFile, make([]byte, 100), 0644)
	os.WriteFile(activeFile, []byte("active"), 0644)

	// 3. Create critical files in root and protected dirs
	raftDb := filepath.Join(raftDir, "raft.db")
	sstFile := filepath.Join(pebbleDir, "000012.sst")
	idxFile := filepath.Join(indexDir, "00000000000000000001.index")
	unrelatedIdxFile := filepath.Join(indexDir, "00000000000000000003.index")
	txLog := filepath.Join(tmpDir, "tx_log.json")
	checkpoint := filepath.Join(tmpDir, "timer_replay_checkpoint.json")

	os.WriteFile(raftDb, []byte("raft"), 0644)
	os.WriteFile(sstFile, []byte("pebble sst"), 0644)
	os.WriteFile(idxFile, []byte("index"), 0644)
	os.WriteFile(unrelatedIdxFile, []byte("unrelated index"), 0644)
	os.WriteFile(txLog, []byte("tx log"), 0644)
	os.WriteFile(checkpoint, []byte("checkpoint"), 0644)

	// Back-date ALL files (so both age and size policies would trigger on them)
	oldTime := time.Now().Add(-100 * time.Hour)
	os.Chtimes(logFile, oldTime, oldTime)
	os.Chtimes(raftDb, oldTime, oldTime)
	os.Chtimes(sstFile, oldTime, oldTime)
	os.Chtimes(idxFile, oldTime, oldTime)
	os.Chtimes(unrelatedIdxFile, oldTime, oldTime)
	os.Chtimes(txLog, oldTime, oldTime)
	os.Chtimes(checkpoint, oldTime, oldTime)

	// Run enforcer with both policies to trigger complete deletion
	policy := RetentionPolicy{
		MaxAge:       24 * time.Hour,
		MaxSizeBytes: 10, // extremely small, forces size deletion
	}
	e := NewEnforcer(tmpDir, policy)
	if err := e.Run(context.Background()); err != nil {
		t.Fatalf("Run failed: %v", err)
	}

	// 4. Verify results: WAL segment log should be deleted
	if _, err := os.Stat(logFile); !os.IsNotExist(err) {
		t.Error("WAL log file should be deleted")
	}

	// 5. A deleted WAL segment takes its sparse index with it. Other system
	// metadata, including unrelated index files, must be preserved.
	if _, err := os.Stat(raftDb); os.IsNotExist(err) {
		t.Error("raft.db was deleted!")
	}
	if _, err := os.Stat(sstFile); os.IsNotExist(err) {
		t.Error("pebble sst file was deleted!")
	}
	if _, err := os.Stat(idxFile); !os.IsNotExist(err) {
		t.Error("deleted WAL segment's sparse index should be deleted")
	}
	if _, err := os.Stat(unrelatedIdxFile); os.IsNotExist(err) {
		t.Error("unrelated index file was deleted!")
	}
	if _, err := os.Stat(txLog); os.IsNotExist(err) {
		t.Error("tx_log.json was deleted!")
	}
	if _, err := os.Stat(checkpoint); os.IsNotExist(err) {
		t.Error("timer_replay_checkpoint.json was deleted!")
	}
}

// The files of a snapshot that is sent to another node are the log's own under
// a second name. They are neither counted as more of the log nor removed.
func TestEnforcer_LeavesServedSnapshotsAlone(t *testing.T) {
	partition := filepath.Join(t.TempDir(), "partitions", "0")
	segments := filepath.Join(partition, "segments")
	served := filepath.Join(partition, "snapshot-serving", "snapshot-1", "segments")
	old := time.Now().Add(-100 * time.Hour)
	for _, dir := range []string{segments, served} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	names := []string{"00000000000000000001.log", "00000000000000000002.log"}
	for _, name := range names {
		if err := os.WriteFile(filepath.Join(segments, name), make([]byte, 100), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Link(filepath.Join(segments, name), filepath.Join(served, name)); err != nil {
			t.Skipf("the filesystem has no hard links: %v", err)
		}
		if err := os.Chtimes(filepath.Join(segments, name), old, old); err != nil {
			t.Fatal(err)
		}
	}

	// The log takes 200 bytes, which the policy allows.
	e := NewEnforcer(filepath.Dir(filepath.Dir(partition)), RetentionPolicy{MaxSizeBytes: 250})
	if err := e.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	for _, dir := range []string{segments, served} {
		for _, name := range names {
			if _, err := os.Stat(filepath.Join(dir, name)); err != nil {
				t.Errorf("%s/%s was removed: %v", dir, name, err)
			}
		}
	}
}
