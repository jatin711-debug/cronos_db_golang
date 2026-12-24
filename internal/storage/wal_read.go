package storage

import (
	"errors"
	"fmt"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

// ReadEvents reads events in the inclusive offset range [startOffset, endOffset]
// across all segments that overlap the range.
//
// The whole range is held in memory when it returns. A caller that walks the
// log, or cannot say how large its events are, uses ReadEventsWithin.
func (w *WAL) ReadEvents(startOffset, endOffset int64) ([]*types.Event, error) {
	return w.ReadEventsWithin(startOffset, endOffset, 0)
}

// ReadEventsWithin reads events from startOffset on, as far as endOffset, and
// stops, after at least one event, once the records it has read come to
// maxBytes. The caller continues after the last event it was given. Zero or
// less for maxBytes reads the whole range.
//
// An event can be as large as a publish may be, megabytes, so a count of
// events does not bound the memory a read takes. Reads of ten thousand
// events at a time were sized for small events and came to gigabytes with
// large ones.
func (w *WAL) ReadEventsWithin(startOffset, endOffset, maxBytes int64) ([]*types.Event, error) {
	// Only the segment list and where each segment ends need the WAL lock.
	// Reading under it would hold up every append to this partition for the
	// length of the read; each segment guards its own data. The ends are noted
	// here because an append moves the active segment's while holding this
	// lock, and looking again after releasing it would race with that.
	type span struct {
		segment     *Segment
		first, last int64
	}
	w.mu.RLock()
	spans := make([]span, 0, 2)
	for _, segment := range w.segments {
		first, last := segment.GetFirstOffset(), segment.GetLastOffset()
		if last < startOffset || first > endOffset {
			continue
		}
		spans = append(spans, span{segment, first, last})
	}
	w.mu.RUnlock()

	// Pre-allocate with a reasonable capacity estimate
	// (endOffset-startOffset+1) capped at 1024 to avoid over-allocation
	estimated := endOffset - startOffset + 1
	if estimated < 0 {
		estimated = 0
	}
	if estimated > 1024 {
		estimated = 1024
	}
	result := make([]*types.Event, 0, estimated)

	remaining := maxBytes
	for _, sp := range spans {
		segment := sp.segment
		// Read events from this segment
		readOffset := max(startOffset, sp.first)
		endForSegment := min(endOffset, sp.last)

		events, size, err := segment.readOffsetRange(readOffset, endForSegment, remaining)
		if err != nil {
			if segment.deleted.Load() {
				// Pruned since the list was taken: its entries are no longer
				// in the log, which is what the caller gets to see.
				continue
			}
			return nil, fmt.Errorf("read offset range from segment %s: %w", segment.GetFilename(), err)
		}

		for _, event := range events {
			event.PartitionId = w.partitionID
			result = append(result, event)
		}
		if maxBytes > 0 && len(result) > 0 {
			if remaining -= size; remaining <= 0 {
				break
			}
		}
	}

	return result, nil
}

// ErrEventNotInLog is returned by ReadEvent for an offset that no segment of
// the log covers: it was pruned, given up in a repair, or never written. A
// record that a segment should hold and that cannot be read is another error.
var ErrEventNotInLog = errors.New("not found in the log")

// ReadEvent reads a single event by absolute partition offset. The error is
// ErrEventNotInLog when the log does not hold that offset.
func (w *WAL) ReadEvent(offset int64) (*types.Event, error) {
	w.mu.RLock()
	defer w.mu.RUnlock()

	for _, segment := range w.segments {
		if segment.GetFirstOffset() > offset || segment.GetLastOffset() < offset {
			continue
		}
		event, err := segment.ReadEvent(offset)
		if err != nil {
			return nil, fmt.Errorf("read event at offset %d from segment %s: %w", offset, segment.GetFilename(), err)
		}
		if event != nil {
			event.PartitionId = w.partitionID
			return event, nil
		}
	}
	return nil, fmt.Errorf("event at offset %d %w", offset, ErrEventNotInLog)
}

// ReadEventsByTime reads events whose schedule timestamp falls in the inclusive
// range [startTS, endTS] (milliseconds since epoch).
func (w *WAL) ReadEventsByTime(startTS, endTS int64) ([]*types.Event, error) {
	w.mu.RLock()
	defer w.mu.RUnlock()

	// Pre-allocate with a reasonable capacity estimate
	result := make([]*types.Event, 0, 256)

	// Find segments that contain the timestamp range
	for _, segment := range w.segments {
		if !segment.MayHoldTime(startTS, endTS) {
			continue
		}
		events, err := segment.ReadEventsByTime(startTS, endTS)
		if err != nil {
			return nil, fmt.Errorf("read from segment %s: %w", segment.GetFilename(), err)
		}

		for _, event := range events {
			event.PartitionId = w.partitionID
			result = append(result, event)
		}
	}

	return result, nil
}

// TimeSpan returns the first run of offsets at or after from, and no further
// than last, that lies in segments which can hold an event scheduled in
// [startTS, endTS]. ok is false when no segment from there on can.
//
// Events are not in time order in the log, so a reader still has to look at
// every event of the span. What it is spared is the segments that hold none:
// a read by time used to go through the whole log whatever the window was.
func (w *WAL) TimeSpan(from, last, startTS, endTS int64) (first, end int64, ok bool) {
	w.mu.RLock()
	defer w.mu.RUnlock()

	for _, segment := range w.segments {
		segFirst, segLast := segment.GetFirstOffset(), segment.GetLastOffset()
		if segLast < segFirst || segLast < from {
			continue // empty, or before where the reader is
		}
		if segFirst > last {
			break
		}
		if !segment.MayHoldTime(startTS, endTS) {
			if ok {
				break // the run ends at the first segment that holds none
			}
			continue
		}
		if !ok {
			first, ok = max(from, segFirst), true
		}
		end = min(segLast, last)
	}
	return first, end, ok
}
