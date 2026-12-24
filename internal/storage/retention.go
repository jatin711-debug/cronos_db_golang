package storage

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log"
	"slices"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

// PruneOptions selects closed segments. Every selected event must also pass the
// completion predicate; neither Force nor an operator cursor bypasses it.
type PruneOptions struct {
	Filename        string
	BeforeOffset    int64
	BeforeTimestamp int64
	MaxBytes        int64
	AllCompleted    bool
	// PrefixOnly lets only the oldest segments go: pruning stops at the first
	// segment that has to stay, so that the log remains one unbroken range of
	// offsets. A replicated log is pruned this way, because its replicas are
	// kept in step by where the log starts and where it ends.
	PrefixOnly bool
	// Terminal identifies records durably canceled or superseded by a retained
	// replacement. It only relaxes the schedule guard; eligible must still pass.
	// Public retention requests never supply this predicate.
	Terminal func(*types.Event) bool
	// Commit has the last word on a segment whose every event passed. It is
	// called without any lock, and calls remove to have the segment, which ends
	// at offset last, removed. Reading a segment takes long, and a caller whose
	// answers depend on locks of its own need not hold them for that: it takes
	// them here, checks what may have changed, and removes. It returns what
	// remove returns, or false to keep the segment, which ends the pass when
	// PrefixOnly is set. It can be called again for the same segment. Nil
	// removes.
	Commit func(last int64, remove func() (bool, error)) (bool, error)
}

// errCheckpointRunning is returned to PruneOptions.Commit by remove while a
// checkpoint holds the files of the log.
var errCheckpointRunning = errors.New("a checkpoint of the log is being taken")

// Prune deletes completed segments. Memory during verification is bounded by
// one record. eligible must not call back into this WAL. A nil predicate fails
// closed.
//
// A segment is read through without the lock that appends take. Only closed
// segments are candidates, and a closed segment does not gain entries; reading
// a whole segment under that lock stopped every publish to the partition for
// as long as the read took. Nothing else waits for the read either, except
// what closes or cuts that very segment.
func (w *WAL) Prune(ctx context.Context, opts PruneOptions, eligible func(*types.Event) bool) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if eligible == nil {
		return 0, nil
	}

	w.mu.RLock()
	candidates := slices.Clone(w.segments)
	active := w.activeSegment
	var total int64
	for _, seg := range candidates {
		total += seg.GetSize()
	}
	w.mu.RUnlock()

	deleted := 0
	now := time.Now().UnixMilli()
	for _, seg := range candidates {
		removed := false
		if seg != active {
			selected := opts.AllCompleted || (opts.Filename != "" && seg.filename == opts.Filename) ||
				(opts.BeforeOffset > 0 && seg.GetLastOffset() < opts.BeforeOffset) || opts.BeforeTimestamp > 0 ||
				(opts.MaxBytes > 0 && total > opts.MaxBytes)
			if selected {
				ok, err := seg.allEventsMatch(ctx, func(event *types.Event) bool {
					event.PartitionId = w.partitionID // partition identity is implicit in the WAL directory
					// The caller is asked first, so that it learns which entry
					// is in the way even when the log would keep it regardless.
					return eligible(event) && ((opts.Terminal != nil && opts.Terminal(event)) || (event.ScheduleTs <= now && (opts.BeforeTimestamp <= 0 || event.ScheduleTs < opts.BeforeTimestamp)))
				})
				if err != nil {
					return deleted, fmt.Errorf("verify retention of %s: %w", seg.filename, err)
				}
				if ok {
					size := seg.GetSize()
					removed, err = w.removeVerified(ctx, seg, opts)
					if removed {
						total -= size
						deleted++
					}
					if err != nil {
						return deleted, err
					}
				}
			}
		}
		if !removed && opts.PrefixOnly {
			break
		}
	}
	return deleted, nil
}

// removeVerified removes a segment whose events have all been found to be
// removable, if opts.Commit agrees.
//
// A checkpoint being taken must not lose a file it has listed, and may go on
// for as long as copying the log takes. It is waited for without the locks of
// the caller: on a leader, publishes wait for those.
func (w *WAL) removeVerified(ctx context.Context, seg *Segment, opts PruneOptions) (bool, error) {
	remove := func() (bool, error) {
		if !w.checkpointMu.TryLock() {
			return false, errCheckpointRunning
		}
		defer w.checkpointMu.Unlock()
		return w.unlinkSegment(seg)
	}
	for {
		var removed bool
		var err error
		if opts.Commit != nil {
			removed, err = opts.Commit(seg.GetLastOffset(), remove)
		} else {
			removed, err = remove()
		}
		if !errors.Is(err, errCheckpointRunning) {
			return removed, err
		}
		w.waitForCheckpoint()
		if err := ctx.Err(); err != nil {
			return false, err
		}
	}
}

// waitForCheckpoint returns once the checkpoint being taken, if any, is done.
func (w *WAL) waitForCheckpoint() {
	w.checkpointMu.Lock()
	defer w.checkpointMu.Unlock()
}

// unlinkSegment takes a closed segment out of the log and deletes its files.
// It reports false, and does nothing, when the segment left the log or became
// the one being appended to since the caller looked.
func (w *WAL) unlinkSegment(seg *Segment) (bool, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	index := slices.Index(w.segments, seg)
	if index < 0 || seg == w.activeSegment {
		return false, nil
	}
	if err := seg.Delete(); err != nil {
		return false, err
	}
	w.segments = slices.Delete(w.segments, index, index+1)
	return true, nil
}

// DropBelow removes the closed segments that lie wholly below offset, oldest
// first, and returns how many. It is how a replica follows the start of its
// leader's log: the leader has decided that those entries are no longer
// needed, so they are not examined here.
func (w *WAL) DropBelow(offset int64) (int, error) {
	w.checkpointMu.Lock()
	defer w.checkpointMu.Unlock()
	w.mu.Lock()
	defer w.mu.Unlock()

	dropped := 0
	for len(w.segments) > 0 {
		seg := w.segments[0]
		if seg == w.activeSegment || seg.GetLastOffset() < 0 || seg.GetLastOffset() >= offset {
			break
		}
		if err := seg.Delete(); err != nil {
			return dropped, fmt.Errorf("delete segment %s: %w", seg.GetFilename(), err)
		}
		w.segments = slices.Delete(w.segments, 0, 1)
		dropped++
	}
	return dropped, nil
}

// ResetTo empties the log and makes it start at offset: the next entry
// appended gets that offset. A replica does this when its log ends before the
// leader's begins. What lies between was released by the leader and cannot be
// sent any more, and nothing will ask for it again.
//
// Segments are removed oldest first, so a crash on the way leaves the end of
// the old log, which still ends before offset, and the reset happens again.
func (w *WAL) ResetTo(offset int64) error {
	w.checkpointMu.Lock()
	defer w.checkpointMu.Unlock()
	w.mu.Lock()
	defer w.mu.Unlock()

	if offset < 0 {
		return fmt.Errorf("log cannot start at offset %d", offset)
	}
	removed := w.nextOffset.Load() - func() int64 {
		if len(w.segments) == 0 {
			return w.nextOffset.Load()
		}
		return w.segments[0].GetFirstOffset()
	}()
	for len(w.segments) > 0 {
		seg := w.segments[0]
		if err := seg.Delete(); err != nil {
			return fmt.Errorf("delete segment %s: %w", seg.GetFilename(), err)
		}
		w.segments = slices.Delete(w.segments, 0, 1)
	}
	w.activeSegment = nil
	w.resetTermsLocked()
	active, err := NewSegmentWithSize(w.dataDir, offset, true, w.cipher, w.config.SegmentSizeBytes)
	if err != nil {
		return w.fail(fmt.Errorf("create segment at offset %d: %w", offset, err))
	}
	w.segments = append(w.segments, active)
	w.activeSegment = active
	w.nextOffset.Store(offset)
	w.appendSeq.Store(offset)
	w.highWatermark = offset - 1
	w.dirty.Store(true)

	log.Printf("[WAL-%d] Log restarted at offset %d; %d earlier entries removed", w.partitionID, offset, removed)
	return nil
}

// allEventsMatch verifies CRCs, contiguous offsets and the complete logical
// segment, rather than treating a damaged record as the end of a valid prefix.
//
// The segment's lock is held for one record at a time, and not while eligible
// runs. A checkpoint flushes every segment with the WAL lock held, and would
// keep appends waiting until a segment was read through; and eligible may wait
// for someone who reads this segment. A segment that is closed or cut short
// meanwhile does not match.
func (s *Segment) allEventsMatch(ctx context.Context, eligible func(*types.Event) bool) (bool, error) {
	if s.buffered.Load() {
		_ = s.WriteOut()
	}
	lastOffset := s.lastOffset.Load()
	if lastOffset < s.firstOffset {
		return false, nil
	}
	var buf []byte
	next := s.firstOffset
	for pos := int64(64); ; next++ {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		s.mu.RLock()
		if s.closed || s.lastOffset.Load() != lastOffset {
			s.mu.RUnlock()
			return false, nil
		}
		if pos >= s.sizeBytes {
			s.mu.RUnlock()
			break
		}
		event, length, err := s.verifiedRecordLocked(pos, &buf)
		s.mu.RUnlock()
		if err != nil {
			return false, err
		}
		if event.Offset != next {
			return false, fmt.Errorf("offset gap: got %d want %d", event.Offset, next)
		}
		if !eligible(event) {
			return false, nil
		}
		pos += length
	}
	if next != lastOffset+1 {
		return false, fmt.Errorf("incomplete segment: next %d last %d", next, lastOffset)
	}
	return true, nil
}

// verifiedRecordLocked reads the record at pos into buf, which it replaces when
// it is too small, and returns its event and its length in the file. The
// caller holds s.mu, for reading at least.
func (s *Segment) verifiedRecordLocked(pos int64, buf *[]byte) (*types.Event, int64, error) {
	var lengthBytes [4]byte
	if _, err := s.segmentFile.ReadAt(lengthBytes[:], pos); err != nil {
		return nil, 0, err
	}
	length := int64(binary.BigEndian.Uint32(lengthBytes[:]))
	if length < 32 || length > MaxRecordLength || length > s.sizeBytes-pos {
		return nil, 0, fmt.Errorf("invalid record length %d at %d", length, pos)
	}
	if cap(*buf) < int(length-4) {
		*buf = make([]byte, length-4)
	}
	record := (*buf)[:length-4]
	if _, err := s.segmentFile.ReadAt(record, pos+4); err != nil {
		return nil, 0, err
	}
	plain, err := s.decryptRecord(record, pos+4)
	if err != nil {
		return nil, 0, err
	}
	event, err := parseEventRecordWithoutLength(plain)
	return event, length, err
}
