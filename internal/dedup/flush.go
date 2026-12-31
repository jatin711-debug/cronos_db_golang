package dedup

import (
	"fmt"
	"log"
	"sync"
	"syscall"
	"time"
)

// minFlushSpace is how much of the disk has to be free for a flush to be tried.
const minFlushSpace = 1 << 20

// flushFailures passes on the errors of what Pebble does in the background.
type flushFailures struct {
	partitionID int32

	mu       sync.Mutex
	waiting  map[chan error]struct{}
	loggedAt time.Time
}

// failed is called by Pebble, which tries again at once and calls it again, for
// as long as a disk is full.
func (f *flushFailures) failed(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for ch := range f.waiting {
		select {
		case ch <- err:
		default: // it has one already
		}
	}
	if time.Since(f.loggedAt) >= time.Minute {
		f.loggedAt = time.Now()
		log.Printf("[Partition %d] The dedup store could not write its tables, and tries again: %v", f.partitionID, err)
	}
}

// watch returns a channel that gets the next error.
func (f *flushFailures) watch() (failed chan error, stop func()) {
	failed = make(chan error, 1)
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.waiting == nil {
		f.waiting = make(map[chan error]struct{})
	}
	f.waiting[failed] = struct{}{}
	return failed, func() {
		f.mu.Lock()
		defer f.mu.Unlock()
		delete(f.waiting, failed)
	}
}

// flushTables writes what is only in memory to the disk. Pebble's own Flush waits
// until that has succeeded, which on a full disk is until somebody makes room:
// those who would do so, retention among them, must not wait for it. This fails
// when Pebble has, which goes on trying.
func (p *PebbleStore) flushTables() error {
	if usage, err := p.fs.GetDiskUsage(p.dataDir); err == nil && usage.AvailBytes < minFlushSpace {
		return fmt.Errorf("flush the dedup store with %d bytes of disk free: %w", usage.AvailBytes, syscall.ENOSPC)
	}
	failed, stop := p.flushes.watch()
	defer stop()
	done, err := p.db.AsyncFlush()
	if err != nil {
		return err
	}
	select {
	case <-done:
		return nil
	case err := <-failed:
		select {
		case <-done: // at the next attempt
			return nil
		default:
			return fmt.Errorf("flush the dedup store: %w", err)
		}
	}
}
