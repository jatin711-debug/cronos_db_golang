package storage

import (
	"encoding/binary"
	"fmt"
	"io"
	"sync"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

// decryptRecord decrypts record payload if encryption is enabled.
// ciphertextPos is the byte offset of the ciphertext after the 4-byte length prefix.
func (s *Segment) decryptRecord(ciphertext []byte, ciphertextPos int64) ([]byte, error) {
	if s.cipher == nil {
		return ciphertext, nil
	}
	return s.cipher.DecryptRecord(ciphertext, ciphertextPos)
}

// decryptRecordInto is decryptRecord writing the plaintext into plain's
// storage when it has room, and keeping plain pointed at it for the next
// record. A scan used to allocate a new plaintext for every record it read,
// the largest source of garbage on a busy node; parseEventRecordWithoutLength
// copies what it keeps, so one buffer serves the whole scan. Without
// encryption the record is returned as it is and plain is left alone.
func (s *Segment) decryptRecordInto(plain *[]byte, ciphertext []byte, ciphertextPos int64) ([]byte, error) {
	if s.cipher == nil {
		return ciphertext, nil
	}
	decrypted, err := s.cipher.DecryptRecordInto(*plain, ciphertext, ciphertextPos)
	if err == nil {
		*plain = decrypted
	}
	return decrypted, err
}

// plainBuffers keeps plaintext buffers for reads of a single record.
var plainBuffers = sync.Pool{New: func() any {
	buf := make([]byte, 0, 4096)
	return &buf
}}

// maxPooledPlain is the largest plaintext buffer kept for reuse.
const maxPooledPlain = 1 << 20

func putPlainBuffer(buf *[]byte) {
	if cap(*buf) <= maxPooledPlain {
		*buf = (*buf)[:0]
		plainBuffers.Put(buf)
	}
}

// ReadEvent reads the event at targetOffset, using the sparse index for seeking.
func (s *Segment) ReadEvent(targetOffset int64) (*types.Event, error) {
	if s.buffered.Load() {
		if err := s.WriteOut(); err != nil {
			return nil, fmt.Errorf("flush buffered segment before read: %w", err)
		}
	}
	s.mu.RLock()
	defer s.mu.RUnlock()

	if s.closed {
		return nil, fmt.Errorf("segment closed")
	}
	if last := s.lastOffset.Load(); targetOffset < s.firstOffset || (last >= 0 && targetOffset > last) {
		return nil, types.ErrOffsetOutOfRange
	}

	// Use index to find starting position
	startPos := int64(64) // Default to after header
	if s.index != nil {
		if entry, found := s.index.FindEntryByOffset(targetOffset); found {
			startPos = entry.FilePosition
			// Skip to the record by its place, reading only record lengths,
			// and decrypt that one record (see skipRecords).
			if pos, ok := s.skipRecords(entry.FilePosition, targetOffset-entry.Offset); ok {
				if event, err := s.readEventFrom(targetOffset, pos); err == nil {
					return event, nil
				}
			}
		}
	}

	event, err := s.readEventFrom(targetOffset, startPos)
	if err != nil && startPos > 64 {
		// The index only says where to start; it can be wrong. The record is
		// in the segment, so look from its start.
		return s.readEventFrom(targetOffset, 64)
	}
	return event, err
}

// rebuiltIndexInterval is how many records apart the index entries are that a
// segment adds when it is opened and finds its index stops short.
const rebuiltIndexInterval = 1000

// skipRecordsChunk is how much of the segment file skipRecords reads at once.
const skipRecordsChunk = 64 << 10

var skipRecordsBuffers = sync.Pool{New: func() any {
	buf := make([]byte, skipRecordsChunk)
	return &buf
}}

// skipRecords returns the position of the record n records after the one at
// pos, found from the records' length prefixes alone. The caller holds s.mu.
//
// Each record holds one offset, and offsets follow one another within a
// segment, so the record at offset o+n is n records after the one at o. A
// point read used to scan forward from the nearest index entry instead,
// reading and, with encryption, decrypting up to an index interval of records
// to learn each one's offset: a thousand records for one event. Lengths are
// stored in the clear, so the records in between are skipped unread. The
// caller still checks the offset of the record it finds and falls back to the
// scan if it is not the one.
func (s *Segment) skipRecords(pos, n int64) (int64, bool) {
	if n < 0 {
		return 0, false
	}
	if n == 0 {
		return pos, true
	}
	if data := s.mmapData; data != nil && pos < int64(len(data)) {
		for ; n > 0; n-- {
			if pos+4 > int64(len(data)) {
				return 0, false
			}
			length := int64(binary.BigEndian.Uint32(data[pos : pos+4]))
			if length <= 4 || length > MaxRecordLength {
				return 0, false
			}
			pos += length
		}
		return pos, true
	}
	if s.segmentFile == nil {
		return 0, false
	}
	pooled := skipRecordsBuffers.Get().(*[]byte)
	defer skipRecordsBuffers.Put(pooled)
	buf := *pooled
	bufStart, bufLen := int64(-1), 0
	for ; n > 0; n-- {
		if bufStart < 0 || pos < bufStart || pos+4 > bufStart+int64(bufLen) {
			read, err := s.segmentFile.ReadAt(buf, pos)
			if read < 4 && err != nil {
				return 0, false
			}
			bufStart, bufLen = pos, read
		}
		at := pos - bufStart
		length := int64(binary.BigEndian.Uint32(buf[at : at+4]))
		if length <= 4 || length > MaxRecordLength {
			return 0, false
		}
		pos += length
	}
	return pos, true
}

// readEventFrom reads the event at targetOffset scanning from startPos. The
// caller holds s.mu.
func (s *Segment) readEventFrom(targetOffset, startPos int64) (*types.Event, error) {
	if s.mmapData != nil && startPos < int64(len(s.mmapData)) {
		return s.readEventMmap(targetOffset, startPos)
	}
	return s.readEventFile(targetOffset, startPos)
}

// readEventMmap reads event from memory mapped data
func (s *Segment) readEventMmap(targetOffset int64, startPos int64) (*types.Event, error) {
	pos := int(startPos)
	data := s.mmapData

	for pos < len(data) {
		// Read length
		if pos+4 > len(data) {
			break
		}
		length := int64(binary.BigEndian.Uint32(data[pos : pos+4]))
		if length <= 4 || length > MaxRecordLength {
			break
		}

		// Check if full record is available
		if pos+int(length) > len(data) {
			break
		}

		// Parse event
		// Record data starts after length (4 bytes).
		// recordData includes CRC + data.
		recordData := data[pos+4 : pos+int(length)]

		decrypted, err := s.decryptRecord(recordData, int64(pos+4))
		if err != nil {
			return nil, fmt.Errorf("decrypt: %w", err)
		}

		if len(decrypted) > 20 {
			offsetVal := int64(binary.BigEndian.Uint64(decrypted[12:20]))
			if offsetVal > targetOffset {
				return nil, fmt.Errorf("event not found (passed target)")
			}
			if offsetVal < targetOffset {
				pos += int(length)
				continue
			}
		}

		event, err := parseEventRecordWithoutLength(decrypted)
		if err != nil {
			return nil, fmt.Errorf("parse event: %w", err)
		}

		if event.Offset == targetOffset {
			return event, nil
		}

		pos += int(length)
	}

	// If not found in mmap (maybe partial mmap), fall back to file
	return s.readEventFile(targetOffset, int64(pos))
}

// readEventFile reads event from file using ReadAt (pread, no file handle allocation)
func (s *Segment) readEventFile(targetOffset int64, startPos int64) (*types.Event, error) {
	plain := plainBuffers.Get().(*[]byte)
	defer putPlainBuffer(plain)
	lengthBytes := make([]byte, 4)
	recordBuf := make([]byte, 0, 4096)
	currentPos := startPos

	// Scan from index position to find target event
	for {
		// Read record length using ReadAt (thread-safe pread)
		if _, err := s.segmentFile.ReadAt(lengthBytes, currentPos); err != nil {
			if err == io.EOF {
				break
			}
			return nil, fmt.Errorf("read length: %w", err)
		}
		currentPos += 4

		length := int64(binary.BigEndian.Uint32(lengthBytes))
		if length <= 4 || length > MaxRecordLength { // Sanity check
			break
		}

		// Read full record (length includes the 4-byte length field)
		recordLen := int(length - 4)
		if cap(recordBuf) < recordLen {
			recordBuf = make([]byte, recordLen)
		}
		record := recordBuf[:recordLen]
		ciphertextPos := currentPos
		if _, err := s.segmentFile.ReadAt(record, currentPos); err != nil {
			if err == io.EOF {
				break
			}
			return nil, fmt.Errorf("read record: %w", err)
		}
		currentPos += int64(recordLen)

		// Decrypt if needed before parsing
		decrypted, err := s.decryptRecordInto(plain, record, ciphertextPos)
		if err != nil {
			return nil, fmt.Errorf("decrypt: %w", err)
		}

		// Early offset check: offset is at bytes 16-24 of record (after CRC + term).
		if len(decrypted) > 20 {
			offsetVal := int64(binary.BigEndian.Uint64(decrypted[12:20]))
			if offsetVal > targetOffset {
				break // Past target
			}
			if offsetVal < targetOffset {
				continue // Skip full parse
			}
		}

		// Parse event - record doesn't include length prefix
		event, err := parseEventRecordWithoutLength(decrypted)
		if err != nil {
			return nil, fmt.Errorf("parse event: %w", err)
		}

		if event.Offset == targetOffset {
			return event, nil
		}
	}

	return nil, fmt.Errorf("event not found at offset %d", targetOffset)
}

// ReadEventsByTime reads events whose schedule timestamp is in [startTS, endTS]
// (inclusive, Unix milliseconds).
func (s *Segment) ReadEventsByTime(startTS, endTS int64) ([]*types.Event, error) {
	if s.buffered.Load() {
		if err := s.WriteOut(); err != nil {
			return nil, fmt.Errorf("flush buffered segment before time read: %w", err)
		}
	}
	s.mu.RLock()
	defer s.mu.RUnlock()

	if s.closed {
		return nil, nil
	}
	var result []*types.Event

	// Schedule timestamps need not increase with offsets. The offset index and
	// first/last appended timestamps cannot safely prune a time-range query.
	startPos := int64(64)

	scanner := newRecordScanner(s.segmentFile, startPos)
	defer scanner.release()
	plain := plainBuffers.Get().(*[]byte)
	defer putPlainBuffer(plain)

	for {
		record, ciphertextPos, ok, err := scanner.record()
		if err != nil {
			return nil, fmt.Errorf("read record: %w", err)
		}
		if !ok {
			break
		}

		decrypted, err := s.decryptRecordInto(plain, record, ciphertextPos)
		if err != nil {
			return nil, fmt.Errorf("decrypt: %w", err)
		}

		event, err := parseEventRecordWithoutLength(decrypted)
		if err != nil {
			return nil, fmt.Errorf("parse event: %w", err)
		}

		// Check timestamp
		if event.GetScheduleTs() >= startTS && event.GetScheduleTs() <= endTS {
			result = append(result, event)
		}

		if event.Offset == s.lastOffset.Load() {
			break
		}
	}

	return result, nil
}

// ReadEventsByOffsetRange reads events in the inclusive offset range
// [startOffset, endOffset].
func (s *Segment) ReadEventsByOffsetRange(startOffset, endOffset int64) ([]*types.Event, error) {
	events, _, err := s.readOffsetRange(startOffset, endOffset, 0)
	return events, err
}

// readOffsetRange reads the events of an inclusive offset range. With
// maxBytes above zero it stops, after at least one event, once the records
// it has read come to that many bytes; size is what they came to.
//
// The segment holds every offset from its first to its last. If the file has
// none of those in the range, or not all of them, it is damaged, and that is an
// error. It is most often found by the checksum of a record. But damage to the
// length of a record looks like the end of the data, and damage to its offset
// like the end of the range, and reads used to return the events before it as
// if there were no others: a reader that goes through the log took those that
// were missing for pruned ones and passed over them.
func (s *Segment) readOffsetRange(startOffset, endOffset, maxBytes int64) (result []*types.Event, size int64, err error) {
	if s.buffered.Load() {
		if err := s.WriteOut(); err != nil {
			return nil, 0, fmt.Errorf("flush buffered segment before range read: %w", err)
		}
	}
	s.mu.RLock()
	defer s.mu.RUnlock()

	if s.closed {
		return result, 0, nil // removed (retention, truncation) after the caller listed it
	}

	// Find starting position using index: the nearest record before the
	// range whose position is known, and how many records lie between it and
	// the range. Without an entry that is the segment's first record.
	startPos := int64(64) // Default to after header
	between := startOffset - s.firstOffset
	if s.index != nil {
		if entry, found := s.index.FindEntryByOffset(startOffset); found {
			startPos, between = entry.FilePosition, startOffset-entry.Offset
		}
	}
	// want is the first offset of the range that the segment holds. A scan
	// that does not begin with it started in the wrong place.
	want, last := max(startOffset, s.firstOffset), min(endOffset, s.lastOffset.Load())
	expected := want <= last
	defer func() {
		if err != nil || !expected {
			return
		}
		next, found := want, 0
		for found < len(result) && result[found].Offset == next {
			next, found = next+1, found+1
		}
		full := maxBytes > 0 && size >= maxBytes
		if found < len(result) || (next <= last && !full) {
			result, size, err = nil, 0, fmt.Errorf("%w: segment %s holds offsets %d to %d, and the record of offset %d is not found",
				ErrLogDamaged, s.filename, s.firstOffset, s.lastOffset.Load(), next)
		}
	}()
	begins := func() bool { return err == nil && len(result) > 0 && result[0].Offset == want }

	// Each record holds one offset, and offsets follow one another within a
	// segment, so the records between are passed over by their lengths
	// (recordScanner.skip), as a point read does (skipRecords). A range read
	// used to decrypt each of them to learn its offset: with an index entry
	// every thousand events, a reader following the end of the log, the change
	// feed for one, decrypted five hundred records on average to be given the
	// one or two that were new. In the soak that was a sixth of a leader's CPU.
	if between > 0 && expected {
		result, size, err = s.scanOffsetRange(startPos, between, startOffset, endOffset, maxBytes)
		if begins() {
			return result, size, nil
		}
		// Not where the lengths said: read from the known record instead.
	}
	result, size, err = s.scanOffsetRange(startPos, 0, startOffset, endOffset, maxBytes)
	if startPos > 64 && expected && !begins() {
		// The index only says where to start; it can be wrong. The scan is
		// done again from the segment's start. It used to return nothing,
		// and no error.
		return s.scanOffsetRange(64, 0, startOffset, endOffset, maxBytes)
	}
	return result, size, err
}

// scanOffsetRange reads the events of an inclusive offset range, scanning the
// segment from startPos after passing over skip records there. The caller
// holds s.mu.
func (s *Segment) scanOffsetRange(startPos, skip, startOffset, endOffset, maxBytes int64) (result []*types.Event, size int64, err error) {
	// ReadAt on the existing file handle is safe alongside appends.
	scanner := newRecordScanner(s.segmentFile, startPos)
	defer scanner.release()
	plain := plainBuffers.Get().(*[]byte)
	defer putPlainBuffer(plain)

	if skip > 0 {
		ok, err := scanner.skip(skip)
		if err != nil {
			return nil, 0, fmt.Errorf("read record lengths: %w", err)
		}
		if !ok {
			return nil, 0, nil
		}
	}

	for {
		record, ciphertextPos, ok, err := scanner.record()
		if err != nil {
			return nil, 0, fmt.Errorf("read record: %w", err)
		}
		if !ok {
			break
		}

		decrypted, err := s.decryptRecordInto(plain, record, ciphertextPos)
		if err != nil {
			return nil, 0, fmt.Errorf("decrypt: %w", err)
		}

		// Early offset check before full event parsing.
		// Offset is at bytes 12-20 of record (after 4-byte CRC + 8-byte term).
		// This avoids CRC check + string allocs for out-of-range records.
		if len(decrypted) > 20 {
			eventOffset := int64(binary.BigEndian.Uint64(decrypted[12:20]))
			if eventOffset > endOffset {
				break // Past range, done
			}
			if eventOffset < startOffset {
				continue // Before range, skip full parse
			}
		}

		event, err := parseEventRecordWithoutLength(decrypted)
		if err != nil {
			return nil, 0, fmt.Errorf("parse event: %w", err)
		}

		if event.Offset >= startOffset && event.Offset <= endOffset {
			result = append(result, event)
			size += int64(len(decrypted))
		}

		if event.Offset >= endOffset || (maxBytes > 0 && size >= maxBytes) {
			break
		}
	}

	return result, size, nil
}
