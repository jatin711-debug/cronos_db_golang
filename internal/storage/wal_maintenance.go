package storage

import (
	"errors"
	"fmt"
	"log"
	"path/filepath"
	"time"
)

// backgroundFlushBuffer is invoked by the global FsyncCoalescer. It flushes the
// active segment's bufio buffer under the WAL lock and reports whether the
// segment should also be fsynced (periodic/batch modes). Returns nil when the
// WAL is clean since the last flush.
func (w *WAL) backgroundFlushBuffer() (*Segment, bool, error) {
	if !w.dirty.CompareAndSwap(true, false) {
		return nil, false, nil
	}

	// Only the segment pointer needs the WAL lock. The flush itself is disk
	// I/O for mmap segments and is serialized by the segment's own locks;
	// doing it under w.mu would stall every append for its duration.
	w.mu.RLock()
	seg := w.activeSegment
	w.mu.RUnlock()
	var err error
	if seg != nil {
		err = seg.FlushBuffer()
	}

	needsSync := w.fsyncMode == FsyncPeriodic || w.fsyncMode == FsyncBatch
	return seg, needsSync, err
}

// periodicFlushLoop runs in the background to flush and optionally sync
// the active segment at regular intervals. This eliminates syscall spikes
// from inline syncing and provides predictable latency.
func (w *WAL) periodicFlushLoop() {
	defer w.wg.Done()
	ticker := time.NewTicker(time.Duration(w.config.FlushIntervalMS) * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			// FIX: Skip flush if nothing was written since last flush.
			// This eliminates unnecessary RLock + syscall overhead on idle partitions.
			if !w.dirty.CompareAndSwap(true, false) {
				continue
			}

			// Flush outside the WAL lock: for mmap segments this is disk I/O,
			// and the segment serializes it with appends on its own.
			w.mu.RLock()
			seg := w.activeSegment
			w.mu.RUnlock()
			var flushErr error
			if seg != nil {
				flushErr = seg.FlushBuffer()
			}

			if seg == nil || flushErr != nil {
				if flushErr != nil {
					w.backgroundWriteFailed(fmt.Errorf("background flush: %w", flushErr))
				}
				continue
			}

			// Sync OUTSIDE the lock — fsync doesn't need to block writers
			// Writers can continue appending to the bufio.Writer while we sync.
			if w.fsyncMode == FsyncPeriodic || w.fsyncMode == FsyncBatch {
				if err := seg.Sync(); err != nil {
					w.backgroundWriteFailed(fmt.Errorf("background sync: %w", err))
					continue
				}
			}

			// The index is reconstructable from the segment, so we do not need to
			// sync it on every entry. Flushing it here (outside the WAL lock) moves
			// the index fsync out of the write hot path.
			if seg.index != nil {
				if err := seg.index.Flush(); err != nil {
					w.recordFlushError()
					log.Printf("[WAL-%d] background index flush error: %v", w.partitionID, err)
				}
			}

		case <-w.quit:
			return
		}
	}
}

// recordFlushError increments the local flush error counter and the Prometheus counter.
func (w *WAL) recordFlushError() {
	w.flushErrors.Add(1)
	walFlushErrorsTotal.WithLabelValues(w.partitionLabel).Inc()
}

// backgroundWriteFailed records that a background flush or sync of the active
// segment failed. Appends that will be acknowledged after it were written to
// the same pages, so the log fails: no later sync can be trusted for them.
func (w *WAL) backgroundWriteFailed(err error) {
	w.recordFlushError()
	_ = w.fail(err)
}

// GetFlushErrors returns the number of background flush/sync errors observed.
func (w *WAL) GetFlushErrors() int64 {
	return w.flushErrors.Load()
}

// Flush flushes all pending writes to disk.
// This performs both buffer flush and fsync regardless of mode,
// and is intended for explicit durability checkpoints (e.g. shutdown).
//
// It returns the log's failure once the log has failed, since no flush can
// make its appends durable then.
func (w *WAL) Flush() error {
	if err := w.Failure(); err != nil {
		return err
	}
	w.mu.RLock()
	seg := w.activeSegment
	w.mu.RUnlock()
	if seg == nil {
		return nil
	}
	if err := seg.Flush(); err != nil {
		return w.fail(fmt.Errorf("flush: %w", err))
	}
	return w.Failure()
}

// groupCommitSync makes a completed append durable, sharing the flush and fsync
// between concurrent writers: an append in FsyncBatch mode, and in either
// syncing mode one whose caller waits for the sync itself (PendingSync.Wait).
//
// A writer may only rely on a sync that started after its append finished: a
// sync already in flight captured the segment's write position earlier and
// says nothing about later bytes. So a writer that finds no sync in flight
// runs one itself, and a writer that finds one in flight joins the next sync,
// which starts as soon as the current one ends. Everything appended during one
// fsync is therefore covered by a single following fsync, and no append is
// acknowledged before a sync that includes it has succeeded.
//
// A queued sync covers one segment. A writer whose segment differs (a rotation
// happened in between) flushes that segment directly.
func (w *WAL) groupCommitSync(seg *Segment) error {
	w.gcMu.Lock()
	current := w.gcCurrent
	if current == nil {
		current = &groupSync{seg: seg, done: make(chan struct{})}
		w.gcCurrent = current
		w.gcMu.Unlock()
		return w.runGroupSync(current)
	}
	next := w.gcNext
	if next == nil {
		next = &groupSync{seg: seg, done: make(chan struct{})}
		w.gcNext = next
		w.gcMu.Unlock()
		<-current.done // promoted to gcCurrent by the sync that just ended
		return w.runGroupSync(next)
	}
	w.gcMu.Unlock()
	if next.seg != seg {
		return seg.Flush()
	}
	<-next.done
	return next.err
}

// runGroupSync flushes and syncs the group's segment, then hands the turn to
// the queued sync, if any, before waking the group.
func (w *WAL) runGroupSync(group *groupSync) error {
	group.err = group.seg.Flush()
	w.gcMu.Lock()
	w.gcCurrent, w.gcNext = w.gcNext, nil
	w.gcMu.Unlock()
	close(group.done)
	return group.err
}

// CompactByOffset removes all segments whose last offset is less than upToOffset.
// Returns the number of segments deleted.
func (w *WAL) CompactByOffset(upToOffset int64) (int, error) {
	w.checkpointMu.Lock()
	defer w.checkpointMu.Unlock()
	w.mu.Lock()
	defer w.mu.Unlock()

	if len(w.segments) <= 1 {
		return 0, nil // Never delete the active/only segment
	}

	// Build a new slice with only segments to keep - avoids in-place deletion bugs
	kept := make([]*Segment, 0, len(w.segments))
	deletedCount := 0

	for i, segment := range w.segments {
		// Never delete the active segment
		if segment == w.activeSegment {
			kept = append(kept, segment)
			continue
		}

		// Check if segment should be deleted (all offsets before upToOffset)
		if segment.GetLastOffset() < upToOffset && segment.GetLastOffset() > 0 {
			if err := segment.Delete(); err != nil {
				w.segments = append(kept, w.segments[i:]...)
				return deletedCount, fmt.Errorf("failed to delete segment %s: %w", segment.GetFilename(), err)
			}
			deletedCount++
		} else {
			kept = append(kept, segment)
		}
	}

	w.segments = kept
	return deletedCount, nil
}

// TruncateToOffset removes all events at or after `offset`, rewinding the WAL so
// the next appended event lands at `offset`. It is used for follower log
// truncation: when a higher-term leader's replicated log starts before the
// follower's next offset, the follower must discard its divergent tail before it
// can accept the leader's entries.
//
// Segments entirely at/after `offset` are deleted; the segment containing
// `offset` is truncated in place. The active segment is preserved (truncated, not
// deleted). This must only be invoked by an epoch-fenced caller — the replication
// Append handler verifies the leader's term before calling it.
func (w *WAL) TruncateToOffset(offset int64) (int, error) {
	w.checkpointMu.Lock()
	defer w.checkpointMu.Unlock()
	w.mu.Lock()
	defer w.mu.Unlock()

	if offset < 0 {
		offset = 0
	}
	oldNext := w.nextOffset.Load()
	if offset >= oldNext {
		return 0, nil // nothing at/after offset
	}
	// The number of events removed is exactly oldNext - offset (offsets are dense).
	removed := int(oldNext - offset)
	// Entries appended at these offsets from now on may be of other terms.
	w.dropTermsFromLocked(offset)

	// Segments entirely at/after `offset` are deleted (including the current
	// active segment). The segment straddling `offset` is truncated to keep
	// [.., offset-1] and stays as a read-only (rotated) segment. A brand-new
	// active segment starting at `offset` is then created so subsequent appends
	// land contiguously — this avoids the complexity of re-activating a rotated
	// segment's torn-down write path.
	//
	// The newest goes first, and the straddling one is cut last, once the
	// others are durably gone. Interrupted anywhere, the log is then a shorter
	// one without holes, which the leader makes this replica cut again. In the
	// other order it lost entries from its middle: the segments that were left
	// opened as a log that ends where it used to, with a gap no one looked for,
	// or the one that was cut no longer matched what its successor recorded of
	// it, and the replica had to be rebuilt.
	deleted := false
	for len(w.segments) > 0 {
		segment := w.segments[len(w.segments)-1]
		if segment.GetFirstOffset() < offset {
			break
		}
		w.segments = w.segments[:len(w.segments)-1]
		if segment == w.activeSegment {
			w.activeSegment = nil
		}
		if err := segment.Delete(); err != nil {
			return removed, w.fail(fmt.Errorf("delete segment %s during truncate: %w", segment.GetFilename(), err))
		}
		deleted = true
	}
	if deleted {
		if err := SyncDirectory(filepath.Join(w.dataDir, "segments")); err != nil {
			return removed, w.fail(fmt.Errorf("sync segments directory during truncate: %w", err))
		}
	}
	if len(w.segments) > 0 {
		segment := w.segments[len(w.segments)-1]
		if segment.GetLastOffset() >= offset {
			if _, err := segment.TruncateAfterOffset(offset - 1); err != nil {
				return removed, w.fail(fmt.Errorf("truncate segment %s to offset %d: %w", segment.GetFilename(), offset, err))
			}
		}
		// Ensure it is not treated as active (its write path is still live if
		// it was the active segment before truncation).
		if segment == w.activeSegment {
			if err := segment.Deactivate(); err != nil {
				// Deactivating writes out and syncs what the segment keeps.
				_ = w.fail(fmt.Errorf("deactivate segment %s cut at offset %d: %w", segment.GetFilename(), offset, err))
			}
		}
	}

	// Create a fresh active segment beginning at `offset`.
	var boundary *segmentBoundary
	if len(w.segments) > 0 {
		previous := w.segments[len(w.segments)-1]
		boundary = &segmentBoundary{first: previous.GetFirstOffset(), last: previous.GetLastOffset(), size: previous.GetSize()}
	}
	newActive, err := newSegmentWithBoundary(w.dataDir, offset, true, w.cipher, w.config.SegmentSizeBytes, boundary)
	if err != nil {
		w.activeSegment = nil
		return removed, w.fail(fmt.Errorf("create new active segment at offset %d: %w", offset, err))
	}
	w.segments = append(w.segments, newActive)
	w.activeSegment = newActive

	// Rewind offset counters so the next append lands exactly at `offset`.
	w.nextOffset.Store(offset)
	w.appendSeq.Store(offset)
	w.highWatermark = offset - 1
	w.dirty.Store(true)

	log.Printf("[WAL-%d] Truncated to offset %d, removed %d events", w.partitionID, offset, removed)
	return removed, nil
}

// CompactByTimestamp removes all segments whose last timestamp is less than upToTS.
// Returns the number of segments deleted.
func (w *WAL) CompactByTimestamp(upToTS int64) (int, error) {
	w.checkpointMu.Lock()
	defer w.checkpointMu.Unlock()
	w.mu.Lock()
	defer w.mu.Unlock()

	if len(w.segments) <= 1 {
		return 0, nil // Never delete the active/only segment
	}

	// Build a new slice with only segments to keep - avoids in-place deletion bugs
	kept := make([]*Segment, 0, len(w.segments))
	deletedCount := 0

	for i, segment := range w.segments {
		// Never delete the active segment
		if segment == w.activeSegment {
			kept = append(kept, segment)
			continue
		}

		// Check if segment should be deleted (all timestamps before upToTS)
		if segment.GetLastTS() < upToTS && segment.GetLastTS() > 0 {
			if err := segment.Delete(); err != nil {
				w.segments = append(kept, w.segments[i:]...)
				return deletedCount, fmt.Errorf("failed to delete segment %s: %w", segment.GetFilename(), err)
			}
			deletedCount++
		} else {
			kept = append(kept, segment)
		}
	}

	w.segments = kept
	return deletedCount, nil
}

// ReloadSegments reloads segments from disk after bulk file sync (e.g. snapshot
// install). Existing open segment handles are closed first.
func (w *WAL) ReloadSegments() error {
	w.checkpointMu.Lock()
	defer w.checkpointMu.Unlock()
	w.mu.Lock()
	defer w.mu.Unlock()

	// Close existing segments
	var closeErrs []error
	for _, seg := range w.segments {
		if err := seg.Close(); err != nil {
			closeErrs = append(closeErrs, fmt.Errorf("close segment %s: %w", seg.GetFilename(), err))
		}
	}
	w.segments = make([]*Segment, 0)
	w.activeSegment = nil

	// Reload from disk
	if err := w.loadSegments(); err != nil {
		for _, seg := range w.segments {
			_ = seg.Close()
		}
		w.segments = nil
		w.activeSegment = nil
		return w.fail(fmt.Errorf("reload segments: %w", err))
	}

	// Open or create active segment
	if err := w.openActiveSegment(); err != nil {
		return w.fail(fmt.Errorf("reload open active segment: %w", err))
	}
	w.appendSeq.Store(w.nextOffset.Load())

	return errors.Join(closeErrs...)
}

// Compact compacts old segments based on consumer offsets.
// It removes segments whose last offset is less than the minimum
// offset that any consumer has processed.
func (w *WAL) Compact(beforeOffset int64, consumerOffsets map[int64]bool) error {
	w.checkpointMu.Lock()
	defer w.checkpointMu.Unlock()
	w.mu.Lock()
	defer w.mu.Unlock()

	if len(consumerOffsets) == 0 {
		return nil
	}

	// Find minimum offset across all consumers
	minOffset := int64(^uint64(0) >> 1) // Max int64
	for offset := range consumerOffsets {
		if offset < minOffset {
			minOffset = offset
		}
	}

	// Nothing to compact if no progress or all are at beginning
	if minOffset == 0 || minOffset >= w.highWatermark {
		return nil
	}

	// Use CompactByOffset which handles segment deletion properly
	deleted, err := w.compactByOffsetUnsafe(minOffset)
	if err != nil {
		return err
	}

	if deleted > 0 {
		log.Printf("WAL compaction deleted %d segments, minConsumerOffset=%d", deleted, minOffset)
	}

	return nil
}

// compactByOffsetUnsafe compacts without acquiring lock (caller must hold lock)
func (w *WAL) compactByOffsetUnsafe(upToOffset int64) (int, error) {
	if len(w.segments) <= 1 {
		return 0, nil
	}

	kept := make([]*Segment, 0, len(w.segments))
	deletedCount := 0

	for i, segment := range w.segments {
		if segment == w.activeSegment {
			kept = append(kept, segment)
			continue
		}

		if segment.GetLastOffset() < upToOffset && segment.GetLastOffset() > 0 {
			if err := segment.Delete(); err != nil {
				w.segments = append(kept, w.segments[i:]...)
				return deletedCount, fmt.Errorf("failed to delete segment %s: %w", segment.GetFilename(), err)
			}
			deletedCount++
		} else {
			kept = append(kept, segment)
		}
	}

	w.segments = kept
	return deletedCount, nil
}
