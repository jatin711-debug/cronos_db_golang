package dedup

import (
	"errors"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/vfs"
	"github.com/cockroachdb/pebble/vfs/errorfs"
)

// diskOf is a disk with an amount of space that the store asks for.
type diskOf struct {
	vfs.FS
	free atomic.Uint64
}

func (d *diskOf) GetDiskUsage(string) (vfs.DiskUsage, error) {
	return vfs.DiskUsage{AvailBytes: d.free.Load()}, nil
}

// Pebble tries to flush for as long as it takes, which on a full disk is until
// somebody makes room. Retention does, once it knows which IDs are recorded.
func TestSavingARecoveryPointDoesNotWaitForAFullDisk(t *testing.T) {
	var full atomic.Bool
	disk := &diskOf{FS: errorfs.Wrap(vfs.Default, errorfs.InjectorFunc(func(op errorfs.Op, _ string) error {
		if full.Load() && (op == errorfs.OpFileWrite || op == errorfs.OpCreate) {
			return syscall.ENOSPC
		}
		return nil
	}))}
	disk.free.Store(1 << 30)
	store, err := newPebbleStore(t.TempDir(), 0, 24, nil, disk)
	if err != nil {
		t.Fatal(err)
	}
	m := NewManager(store)
	within := func(what string, do func() error) error {
		t.Helper()
		done := make(chan error, 1)
		go func() { done <- do() }()
		select {
		case err := <-done:
			return err
		case <-time.After(10 * time.Second):
			t.Fatalf("%s waits for the disk", what)
			return nil
		}
	}
	save := func(offset int64) error {
		t.Helper()
		if err := m.PutBatch([]string{Key("t", "a")}, []int64{offset}, []int64{1}); err != nil {
			t.Fatal(err)
		}
		return within("saving", func() error { return m.SaveRecoveryPoint(RecoveryPoint{Offset: offset}) })
	}
	want := func(offset int64) {
		t.Helper()
		if point, err := m.LoadRecoveryPoint(); err != nil || point == nil || point.Offset != offset {
			t.Fatalf("the point on disk is %+v (%v), want offset %d", point, err, offset)
		}
	}
	if err := save(1); err != nil {
		t.Fatal(err)
	}
	disk.free.Store(minFlushSpace - 1) // is not even tried
	if err := save(2); !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("saved on a full disk: %v", err)
	}
	disk.free.Store(1 << 30) // less than it takes
	full.Store(true)
	if err := save(3); !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("saved on a full disk: %v", err)
	}
	want(1)
	if _, offset, found, err := m.Outcome(Key("t", "a")); err != nil || !found || offset != 3 {
		t.Fatalf("the ID is recorded for offset %d: %v, %v", offset, found, err)
	}
	full.Store(false)
	if err := save(4); err != nil {
		t.Fatalf("with room again: %v", err)
	}
	want(4)

	disk.free.Store(0)
	if err := within("closing", m.Close); !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("closed: %v", err)
	}
}
