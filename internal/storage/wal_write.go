package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"github.com/jatin711-debug/cronos_db_golang/internal/metrics"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"hash/crc32"
	"log"
	"strconv"
	"sync"
	"time"
)

// PreparedRecord holds a pre-encoded WAL record buffer for fast serialization.
// Offset and CRC placeholders in Buf are filled after the offset is reserved.
type PreparedRecord struct {
	// Event is the source event; Offset and PartitionId are filled during append.
	Event *types.Event
	// Buf is the full on-disk record (length prefix through meta), with offset/CRC
	// placeholders until assignment.
	Buf []byte
	// Term is the Raft term encoded into the record.
	Term int64
}

var recordBufPool = sync.Pool{
	New: func() interface{} {
		return make([]byte, 4096)
	},
}

// preparedRecordPool recycles the []*PreparedRecord slice used by AppendBatch and
// AppendReplicatedBatch. This avoids one allocation per WAL append.
var preparedRecordPool = sync.Pool{
	New: func() interface{} {
		return make([]*PreparedRecord, 0, 64)
	},
}

func acquirePreparedSlice(n int) []*PreparedRecord {
	p := preparedRecordPool.Get().([]*PreparedRecord)
	if cap(p) < n {
		// Pool slot is too small for this batch; allocate a dedicated slice and
		// return the small one so it can be reused by smaller batches.
		preparedRecordPool.Put(p)
		return make([]*PreparedRecord, n)
	}
	return p[:n]
}

func releasePreparedSlice(prepared []*PreparedRecord) {
	// Don't retain oversized slices in the pool; they likely won't be reused.
	if cap(prepared) <= 4096 {
		preparedRecordPool.Put(prepared[:0])
	}
}

// MaxRecordLength is the largest value a record's length field may hold.
// Readers and recovery take a larger one for damage, so no append may write it.
const MaxRecordLength = 10 << 20

// maxCipherOverhead is the most that encrypting a record adds to it: a version
// byte, a nonce and an authentication tag, with room to spare.
const maxCipherOverhead = 64

// MaxEventRecordSize is the largest event, as a record before encryption, that
// a log takes. It is the same with and without encryption, so every replica of
// a partition takes the same events.
const MaxEventRecordSize = MaxRecordLength - maxCipherOverhead

// ErrRecordTooLarge is returned for an event whose record would be larger than
// MaxEventRecordSize.
var ErrRecordTooLarge = errors.New("event is too large for a log record")

// EventRecordSize returns the size of event's record before encryption,
// length field included.
func EventRecordSize(event *types.Event) int {
	size := 4 + 4 + 8 + 8 + 8 + 2 + len(event.GetMessageId()) + 2 + len(event.Topic) + 4 + len(event.Payload) + 4 + 2
	for k, v := range event.Meta {
		size += 2 + len(k) + 2 + len(v)
	}
	return size
}

// CheckEventSize returns an error wrapping ErrRecordTooLarge when event is too
// large for a log record. A publish checks this before it claims anything, so
// that what it accepts can always be read back.
func CheckEventSize(event *types.Event) error {
	return CheckRecordSize(EventRecordSize(event))
}

// CheckRecordSize returns an error wrapping ErrRecordTooLarge when a record of
// size bytes, as EventRecordSize counts them, is too large for a log.
func CheckRecordSize(size int) error {
	if size > MaxEventRecordSize {
		return fmt.Errorf("%w: %d bytes encoded, at most %d", ErrRecordTooLarge, size, MaxEventRecordSize)
	}
	return nil
}

// PrepareRecord serializes an event to a byte slice with placeholders for offset and CRC.
// The record format v2 is: [crc32 4][term 8][offset 8][schedule_ts 8][msgID len 2][msgID]
// [topic len 2][topic][payload len 4][payload][checksum 4][meta count 2][meta...].
//
// The record carries term, not the event's own Term: which term an entry has is
// for the log to say (see WAL.AppendBatch and WAL.AppendReplicatedBatch).
func PrepareRecord(event *types.Event, term int64) (*PreparedRecord, error) {
	if event == nil {
		return nil, fmt.Errorf("event is nil")
	}

	// Serialize local values instead of mutating the caller's event. Producers
	// may reuse an event object across concurrent appenders; WAL preparation must
	// not introduce a data race on Term or Checksum.
	eventTerm := term
	eventChecksum := event.Checksum
	if eventChecksum == 0 && len(event.Payload) > 0 {
		eventChecksum = crc32.ChecksumIEEE(event.Payload)
	}

	msgIDLen := len(event.GetMessageId())
	topicLen := len(event.Topic)
	payloadLen := len(event.Payload)
	metaCount := len(event.Meta)
	maxUint16 := int(^uint16(0))
	if msgIDLen > maxUint16 || topicLen > maxUint16 || metaCount > maxUint16 {
		return nil, fmt.Errorf("event record field exceeds uint16 limit")
	}
	for key, value := range event.Meta {
		if len(key) > maxUint16 || len(value) > maxUint16 {
			return nil, fmt.Errorf("event metadata field exceeds uint16 limit")
		}
	}

	size := EventRecordSize(event)
	if size > MaxEventRecordSize {
		return nil, fmt.Errorf("%w: %d bytes encoded, at most %d", ErrRecordTooLarge, size, MaxEventRecordSize)
	}

	var buf []byte
	if size <= 4096 {
		x := recordBufPool.Get().([]byte)
		buf = x[:size]
	} else {
		buf = make([]byte, size)
	}

	offset := 0

	// Length (4 bytes)
	binary.BigEndian.PutUint32(buf[offset:offset+4], uint32(size))
	offset += 4

	// CRC32 (4 bytes) - placeholder
	offset += 4

	// Term (8 bytes)
	binary.BigEndian.PutUint64(buf[offset:offset+8], uint64(eventTerm))
	offset += 8

	// Offset (8 bytes) - placeholder
	offset += 8

	// Schedule timestamp (8 bytes)
	binary.BigEndian.PutUint64(buf[offset:offset+8], uint64(event.GetScheduleTs()))
	offset += 8

	// Message ID length (2 bytes)
	binary.BigEndian.PutUint16(buf[offset:offset+2], uint16(msgIDLen))
	offset += 2
	copy(buf[offset:offset+msgIDLen], event.GetMessageId())
	offset += msgIDLen

	// Topic length (2 bytes)
	binary.BigEndian.PutUint16(buf[offset:offset+2], uint16(topicLen))
	offset += 2
	copy(buf[offset:offset+topicLen], event.Topic)
	offset += topicLen

	// Payload length (4 bytes)
	binary.BigEndian.PutUint32(buf[offset:offset+4], uint32(payloadLen))
	offset += 4
	copy(buf[offset:offset+payloadLen], event.Payload)
	offset += payloadLen

	// Payload checksum (4 bytes)
	binary.BigEndian.PutUint32(buf[offset:offset+4], eventChecksum)
	offset += 4

	// Meta count (2 bytes)
	binary.BigEndian.PutUint16(buf[offset:offset+2], uint16(metaCount))
	offset += 2

	for k, v := range event.Meta {
		binary.BigEndian.PutUint16(buf[offset:offset+2], uint16(len(k)))
		offset += 2
		copy(buf[offset:offset+len(k)], k)
		offset += len(k)

		binary.BigEndian.PutUint16(buf[offset:offset+2], uint16(len(v)))
		offset += 2
		copy(buf[offset:offset+len(v)], v)
		offset += len(v)
	}

	return &PreparedRecord{
		Event: event,
		Buf:   buf,
		Term:  eventTerm,
	}, nil
}

// replicatedTerm returns the term a follower stores for an entry it is sent:
// the one the leader gave it. Entries a log appends for itself always take the
// log's current term, whatever the event says (see AppendBatch).
func (w *WAL) replicatedTerm(event *types.Event) int64 {
	if event.Term != 0 {
		return event.Term
	}
	return w.GetCurrentTerm()
}

// waitAppendTurn blocks until the reserved startOffset is the next offset that
// must be appended. This preserves strict in-order segment writes when offsets
// are reserved outside w.mu.
func (w *WAL) waitAppendTurn(startOffset int64) {
	w.appendSeqMu.Lock()
	for w.appendSeq.Load() != startOffset {
		w.appendSeqCond.Wait()
	}
	w.appendSeqMu.Unlock()
}

// advanceAppendTurn releases the turn for the next waiter.
func (w *WAL) advanceAppendTurn(endOffset int64) {
	w.appendSeq.Store(endOffset)
	w.appendSeqMu.Lock()
	w.appendSeqCond.Broadcast()
	w.appendSeqMu.Unlock()
}

// AppendBatch appends a batch of events to the WAL, assigning contiguous offsets
// and applying the configured fsync mode. Empty batches are a no-op.
//
// Each event is stored under the log's current term, and gets its offset,
// partition and term set. A term the event already carried is ignored: terms
// say which leader wrote an entry, and elections and the matching of logs rely
// on that, so they are not for a producer, another region or another
// partition's log to choose.
//
// An error for which EventsAppended reports true means the events are in the
// log at the offsets they were given; any other error means they are not. After
// an error wrapping ErrLogFailed the log takes no more appends.
func (w *WAL) AppendBatch(events []*types.Event) error {
	_, err := w.appendBatch(events, false)
	return err
}

// AppendBatchDeferred appends as AppendBatch does, but returns once the events
// are in the log and written out, before they are durable. The caller makes
// them durable with the PendingSync it is given, and must call its Wait
// whether or not it still needs the answer.
//
// It is for a caller that orders its appends under a lock of its own, as a
// replication leader does: the lock is held for the append and not for the
// disk, so the appends of every writer that arrives during one sync share the
// next, and what the caller does besides (sending to followers) runs while the
// disk works. Until Wait has returned nil the events count as not durable:
// DurableThrough stays below them.
//
// An error means what it means for AppendBatch, and that there is nothing to
// wait for.
func (w *WAL) AppendBatchDeferred(events []*types.Event) (*PendingSync, error) {
	return w.appendBatch(events, true)
}

// AppendEventDeferred appends a single event, as AppendBatchDeferred does.
func (w *WAL) AppendEventDeferred(event *types.Event) (*PendingSync, error) {
	return w.appendBatch([]*types.Event{event}, true)
}

// deferredAppend is an append that is in the log and not yet known durable.
type deferredAppend struct {
	first int64
	done  bool
}

// PendingSync is the durability of an append made with AppendBatchDeferred.
type PendingSync struct {
	w     *WAL
	seg   *Segment
	entry *deferredAppend // nil when the fsync mode promises nothing to wait for
}

// Wait returns once the append is durable, sharing the sync with every append
// that was waiting for one. It is called once. An error means the append is
// in the log and may not be durable (EventsAppended reports true), and that
// the log takes no more appends.
func (p *PendingSync) Wait() error {
	w := p.w
	if p.entry != nil {
		if err := w.groupCommitSync(p.seg); err != nil {
			return &AppendedError{Err: w.fail(fmt.Errorf("sync batch: %w", err))}
		}
	}
	// A sync of this append that succeeded after another one failed does not
	// make it durable: the failed one may have dropped its pages.
	if err := w.Failure(); err != nil {
		return &AppendedError{Err: err}
	}
	if p.entry != nil {
		w.deferMu.Lock()
		p.entry.done = true
		for len(w.deferred) > 0 && w.deferred[0].done {
			w.deferred[0] = nil
			w.deferred = w.deferred[1:]
		}
		if len(w.deferred) == 0 {
			w.deferred = nil // lets go of the array the queue ran through
		}
		w.deferMu.Unlock()
	}
	return nil
}

// DurableThrough returns the offset up to which the log's entries are as
// durable as its fsync mode makes them: its last offset, unless an append made
// with AppendBatchDeferred is still waiting for its sync, and then the offset
// before the first such append. -1 means none.
//
// A replication leader counts itself among the replicas that hold an entry
// only up to here. It sends an entry to its followers while its own disk
// still works on it, so a follower can acknowledge the entry first; were the
// leader counted then, an entry held durably by that one follower alone would
// pass for replicated, and be handed to consumers.
//
// A sync that failed leaves its append waiting for good: the log has failed
// and vouches for nothing from that append on.
func (w *WAL) DurableThrough() int64 {
	// The log end is read first. An append is entered in deferred before it
	// reaches a segment, and leaves only when it is durable, so every entry
	// this log end covers is either durable or still in deferred below.
	last := w.GetLastOffset()
	w.deferMu.Lock()
	if len(w.deferred) > 0 {
		last = min(last, w.deferred[0].first-1)
	}
	w.deferMu.Unlock()
	return max(last, -1)
}

func (w *WAL) appendBatch(events []*types.Event, deferSync bool) (*PendingSync, error) {
	if len(events) == 0 {
		if deferSync {
			return &PendingSync{w: w}, nil
		}
		return nil, nil
	}
	if err := w.Failure(); err != nil {
		return nil, err
	}

	start := time.Now()
	defer func() {
		metrics.ObserveWALAppend(w.partitionLabel, time.Since(start))
	}()

	// 1. Prepare records OUTSIDE the lock; serialization is the most expensive
	//    part of the write path and does not depend on the assigned offset.
	//    A single event, which is what AppendEvent appends, needs no pooled
	//    slice: the pool round trip costs more than the rest of preparing it.
	var single [1]*PreparedRecord
	prepared := single[:]
	if len(events) > 1 {
		pooled := acquirePreparedSlice(len(events))
		defer releasePreparedSlice(pooled)
		prepared = pooled
	}

	term := w.GetCurrentTerm()
	for i, event := range events {
		prep, err := PrepareRecord(event, term)
		if err != nil {
			// If error, return already allocated buffers to pool
			for j := 0; j < i; j++ {
				if len(prepared[j].Buf) <= 4096 {
					recordBufPool.Put(prepared[j].Buf)
				}
			}
			return nil, err
		}
		prepared[i] = prep
	}
	defer returnBuffersToPool(prepared)

	// 2. Reserve a contiguous offset range atomically. This is safe because the
	//    actual segment append is serialized by the append sequencer below.
	n := int64(len(events))
	endOffset := w.nextOffset.Add(n)
	startOffset := endOffset - n

	// 3. Fill offsets, partition IDs, and CRCs OUTSIDE the lock. CRC32 is
	//    hardware-accelerated but still measurable at high throughput.
	for i, prep := range prepared {
		offset := startOffset + int64(i)
		prep.Event.Offset = offset
		prep.Event.PartitionId = w.partitionID
		// The record's term travels with the event: replication sends it to
		// followers, which store the same term for the same offset.
		prep.Event.Term = prep.Term

		// Fill offset (bytes 16-24)
		binary.BigEndian.PutUint64(prep.Buf[16:24], uint64(offset))

		// Compute and fill CRC32 (bytes 4-8)
		crc := crc32.ChecksumIEEE(prep.Buf[8:])
		binary.BigEndian.PutUint32(prep.Buf[4:8], crc)
	}

	// 4. Wait until it is our turn to write to the segment. Offsets may be
	//    reserved out of order, but segment writes must remain strictly ordered.
	w.waitAppendTurn(startOffset)

	// 5. Append to active segment — caller holds w.mu, so use the lock-free variant.
	w.mu.Lock()
	// A writer before this one may have failed after reserving offsets it
	// did not write. Appending behind it would leave a hole in the log.
	if err := w.appendableLocked(); err != nil {
		w.mu.Unlock()
		w.advanceAppendTurn(endOffset)
		return nil, err
	}
	// A deferred append is entered before its records reach the segment, so
	// that the log end never covers one that DurableThrough does not know of.
	// With periodic sync nothing is promised, and nothing is waited for.
	pending := (*PendingSync)(nil)
	if deferSync {
		pending = &PendingSync{w: w}
		if w.fsyncMode != FsyncPeriodic {
			pending.entry = &deferredAppend{first: startOffset}
			w.deferMu.Lock()
			w.deferred = append(w.deferred, pending.entry)
			w.deferMu.Unlock()
		}
	}
	if err := w.activeSegment.AppendPreparedBatchLocked(prepared, w.config.IndexInterval); err != nil {
		// Part of the batch may be in the segment, and the offsets are
		// reserved: only reopening the log can say where it ends now.
		err = w.fail(fmt.Errorf("append prepared batch to segment: %w", err))
		w.mu.Unlock()
		w.advanceAppendTurn(endOffset)
		return nil, err
	}
	w.noteTermsLocked(prepared)

	if lastOffset := events[len(events)-1].Offset; lastOffset > w.highWatermark {
		w.highWatermark = lastOffset
	}
	w.dirty.Store(true)

	// every_event flushes and syncs inline, under the WAL lock. batch does both
	// after releasing it (groupCommitSync), so other writers keep appending
	// while the disk works and then share one sync. A deferred append leaves
	// the sync to its caller in both modes (PendingSync.Wait), and only writes
	// the records out here: whoever reads the log from now on, a send that
	// has to catch a follower up for one, finds them in the file.
	syncSegment := w.activeSegment
	if pending != nil {
		pending.seg = syncSegment
		if pending.entry != nil {
			if err := syncSegment.WriteOut(); err != nil {
				err = w.fail(fmt.Errorf("write batch: %w", err))
				w.mu.Unlock()
				w.advanceAppendTurn(endOffset)
				return nil, &AppendedError{Err: err}
			}
		}
	} else if w.fsyncMode == FsyncEveryEvent {
		if err := syncSegment.Flush(); err != nil {
			err = w.fail(fmt.Errorf("sync batch: %w", err))
			w.mu.Unlock()
			w.advanceAppendTurn(endOffset)
			return nil, &AppendedError{Err: err}
		}
	}

	w.rotateIfFullLocked()

	// Advance the sequencer while still holding w.mu so the next writer cannot
	// interleave appends, then release both locks.
	w.advanceAppendTurn(endOffset)
	w.mu.Unlock()

	if pending != nil {
		return pending, nil
	}

	// Batch mode: make the append durable outside the WAL lock, sharing the
	// flush and fsync with every writer that appended in the meantime.
	if w.fsyncMode == FsyncBatch {
		if err := w.groupCommitSync(syncSegment); err != nil {
			return nil, &AppendedError{Err: w.fail(fmt.Errorf("sync batch: %w", err))}
		}
	}
	// A sync of this append that succeeded after another one failed does not
	// make it durable: the failed one may have dropped its pages.
	if err := w.Failure(); err != nil {
		return nil, &AppendedError{Err: err}
	}
	return nil, nil
}

// appendableLocked returns why the log takes no append, or nil. The caller
// must hold w.mu, and append before it lets go of it.
func (w *WAL) appendableLocked() error {
	if w.closed {
		return fmt.Errorf("partition %d: %w", w.partitionID, ErrLogClosed)
	}
	return w.Failure()
}

// returnBuffersToPool returns prepared record buffers to the sync.Pool if they
// are small enough to be reused.
func returnBuffersToPool(prepared []*PreparedRecord) {
	for _, prep := range prepared {
		if prep != nil && len(prep.Buf) <= 4096 {
			recordBufPool.Put(prep.Buf)
		}
	}
}

// AppendReplicatedBatch appends a batch of events that already carry their leader-assigned
// offsets. It verifies that the batch starts at the WAL's next expected offset and that
// the offsets are contiguous, then writes the records without reassigning offsets.
// This is the path used by followers during leader-follower replication.
//
// Errors mean what they mean for AppendBatch.
func (w *WAL) AppendReplicatedBatch(events []*types.Event) error {
	if len(events) == 0 {
		return nil
	}
	if err := w.Failure(); err != nil {
		return err
	}

	start := time.Now()
	defer func() {
		metrics.ObserveWALAppend(w.partitionLabel, time.Since(start))
	}()

	prepared := acquirePreparedSlice(len(events))
	defer releasePreparedSlice(prepared)

	for i, event := range events {
		prep, err := PrepareRecord(event, w.replicatedTerm(event))
		if err != nil {
			for j := 0; j < i; j++ {
				if len(prepared[j].Buf) <= 4096 {
					recordBufPool.Put(prepared[j].Buf)
				}
			}
			return err
		}
		prepared[i] = prep
	}
	defer returnBuffersToPool(prepared)

	// Fill offsets, partition IDs, and CRCs outside the lock; offsets are already
	// leader-assigned so the expensive CRC work can overlap with other replication.
	for _, prep := range prepared {
		prep.Event.PartitionId = w.partitionID
		binary.BigEndian.PutUint64(prep.Buf[16:24], uint64(prep.Event.Offset))
		crc := crc32.ChecksumIEEE(prep.Buf[8:])
		binary.BigEndian.PutUint32(prep.Buf[4:8], crc)
	}

	w.mu.Lock()
	if err := w.appendableLocked(); err != nil {
		w.mu.Unlock()
		return err
	}

	// Verify contiguity and starting offset against WAL's expected next offset.
	nextOffset := w.nextOffset.Load()
	if events[0].Offset != nextOffset {
		w.mu.Unlock()
		return fmt.Errorf("replicated batch gap: expected start offset %d, got %d", nextOffset, events[0].Offset)
	}
	for i := 1; i < len(events); i++ {
		if events[i].Offset != events[i-1].Offset+1 {
			w.mu.Unlock()
			return fmt.Errorf("non-contiguous replicated offsets: %d followed by %d", events[i-1].Offset, events[i].Offset)
		}
	}

	if err := w.activeSegment.AppendPreparedBatchLocked(prepared, w.config.IndexInterval); err != nil {
		err = w.fail(fmt.Errorf("append replicated batch to segment: %w", err))
		w.mu.Unlock()
		return err
	}
	w.noteTermsLocked(prepared)

	endOffset := events[len(events)-1].Offset + 1
	w.nextOffset.Store(endOffset)
	w.appendSeq.Store(endOffset)
	if lastOffset := events[len(events)-1].Offset; lastOffset > w.highWatermark {
		w.highWatermark = lastOffset
	}
	w.dirty.Store(true)

	// Flush and sync under the WAL lock for every_event; batch does both after
	// the lock is released (groupCommitSync).
	syncSegment := w.activeSegment
	if w.fsyncMode == FsyncEveryEvent {
		if err := syncSegment.Flush(); err != nil {
			err = w.fail(fmt.Errorf("sync replicated batch: %w", err))
			w.mu.Unlock()
			return &AppendedError{Err: err}
		}
	}

	w.rotateIfFullLocked()
	w.mu.Unlock()

	if w.fsyncMode == FsyncBatch {
		if err := w.groupCommitSync(syncSegment); err != nil {
			return &AppendedError{Err: w.fail(fmt.Errorf("sync replicated batch: %w", err))}
		}
	}
	if err := w.Failure(); err != nil {
		return &AppendedError{Err: err}
	}
	return nil
}

// openActiveSegment opens the last active segment or creates a new one.
func (w *WAL) openActiveSegment() error {
	if len(w.segments) > 0 {
		lastSegment := w.segments[len(w.segments)-1]
		if lastSegment.IsActive() {
			w.activeSegment = lastSegment
			return nil
		}
	}

	// Create new active segment
	segment, err := NewSegmentWithSize(w.dataDir, w.nextOffset.Load(), true, w.cipher, w.config.SegmentSizeBytes)
	if err != nil {
		return fmt.Errorf("create new segment: %w", err)
	}
	w.segments = append(w.segments, segment)
	w.activeSegment = segment
	return nil
}

// AppendEvent appends a single event to the WAL, as AppendBatch does.
func (w *WAL) AppendEvent(event *types.Event) error {
	return w.AppendBatch([]*types.Event{event})
}

// rotateIfFullLocked starts a new segment once the active one is full. The
// append that filled it is complete either way, so a failure to start one is
// not that append's: the segment takes the next append, which tries again.
// The caller must hold w.mu.
func (w *WAL) rotateIfFullLocked() {
	if !w.activeSegment.IsFull(w.config.SegmentSizeBytes) {
		return
	}
	if err := w.rotateSegment(); err != nil {
		walRotationErrorsTotal.WithLabelValues(w.partitionLabel).Inc()
		if w.Failure() != nil {
			return // The failure was logged when the WAL was fenced.
		}
		if now := time.Now(); now.Sub(w.rotateErrorLogged) >= 10*time.Second {
			w.rotateErrorLogged = now
			log.Printf("[WAL-%d] Starting a new segment failed; the active segment takes the next append, which tries again: %v", w.partitionID, err)
		}
	}
}

// rotateSegment creates a segment at the actual appended offset boundary.
// The caller must hold w.mu.
func (w *WAL) rotateSegment() error {
	start := time.Now()
	defer func() {
		metrics.ObserveSegmentRotation(strconv.FormatInt(int64(w.partitionID), 10), time.Since(start))
	}()

	// nextOffset includes reservations by waiting writers. The new segment's
	// start must follow the last record actually appended, not those reservations.
	// Speculatively naming a segment at 75% capacity also gets this boundary wrong.
	firstOffset := w.activeSegment.GetLastOffset() + 1
	// The successor's header is evidence only after the closed prefix itself is
	// durable. Creating it first could turn an interrupted flush into damage.
	if err := w.activeSegment.Flush(); err != nil {
		return w.fail(fmt.Errorf("sync segment before rotation: %w", err))
	}
	boundary := &segmentBoundary{first: w.activeSegment.GetFirstOffset(), last: w.activeSegment.GetLastOffset(), size: w.activeSegment.GetSize()}
	nextSeg, err := newSegmentWithBoundary(w.dataDir, firstOffset, true, w.cipher, w.config.SegmentSizeBytes, boundary)
	if err != nil {
		if errors.Is(err, errBoundaryPublication) {
			return w.fail(err)
		}
		return fmt.Errorf("create new active segment: %w", err)
	}

	// Now we have the new segment ready!
	oldActive := w.activeSegment
	w.segments = append(w.segments, nextSeg)
	w.activeSegment = nextSeg

	// Deactivate (not Close) the old active segment: release its write-side/mmap
	// resources but keep its read handle + index open so historical reads of this
	// now-rotated segment keep working (Replay, follower catch-up, cross-region
	// fetch). Closing the handle here previously made every read of a rotated
	// segment fail with os.ErrClosed. Retention/Delete closes it for good later.
	if oldActive != nil {
		if err := oldActive.Deactivate(); err != nil {
			// The rotation stands: the new segment is active. But deactivating
			// writes out and syncs what the old one holds, and that failed.
			_ = w.fail(fmt.Errorf("deactivate rotated segment %s: %w", oldActive.GetFilename(), err))
		}
	}

	return nil
}
