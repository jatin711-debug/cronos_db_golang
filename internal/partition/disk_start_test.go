package partition

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
)

func TestCheckStartSpace(t *testing.T) {
	dir := t.TempDir()
	if err := CheckStartSpace(dir, 4); err != nil {
		t.Fatal(err)
	}
	// One left by a node that was killed while it checked.
	if err := os.WriteFile(filepath.Join(dir, "start-space-probe"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := CheckStartSpace(dir, 4); err != nil {
		t.Fatal(err)
	}

	old := diskFree
	t.Cleanup(func() { diskFree = old })
	diskFree = func(string) (uint64, error) { return 4096, nil }
	full := func(path string, size int64) error {
		if size != 4*startSpace {
			t.Errorf("asked for %d bytes", size)
		}
		if err := os.WriteFile(path, []byte("as far as it went"), 0o600); err != nil {
			t.Fatal(err)
		}
		return syscall.ENOSPC
	}
	err := checkStartSpace(dir, 4, full)
	if !errors.Is(err, syscall.ENOSPC) || !strings.Contains(err.Error(), "4096 bytes free") || strings.Contains(err.Error(), BallastFile) {
		t.Fatalf("error %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, BallastFile), make([]byte, 100), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := checkStartSpace(dir, 4, full); err == nil || !strings.Contains(err.Error(), "the 100 bytes of "+filepath.Join(dir, BallastFile)) {
		t.Fatalf("error %v", err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 1 {
		t.Fatalf("left behind: %v, %v", entries, err)
	}
}
