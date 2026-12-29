package storage

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"math"
	"os"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

// AppendEvent appends a single event to the active segment. indexInterval
// controls sparse index density (one entry every N events).
func (s *Segment) AppendEvent(event *types.Event, indexInterval int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.isActive.Load() {
		return s.appendEventActive(event, indexInterval)
	}
	return fmt.Errorf("cannot append to closed segment")
}

// AppendBatch appends a batch of events to the segment (thread-safe; acquires s.mu).
func (s *Segment) AppendBatch(events []*types.Event, indexInterval int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.appendBatchInternal(events, indexInterval)
}

// AppendBatchLocked appends a batch of events to the segment.
// The caller MUST already hold the segment lock (or an outer lock that
// serializes access, such as WAL.mu). This avoids double-locking on the
// hot write path.
func (s *Segment) AppendBatchLocked(events []*types.Event, indexInterval int64) error {
	return s.appendBatchInternal(events, indexInterval)
}

// AppendBatchUnsafe is a convenience wrapper that acquires s.mu before calling
// AppendBatchLocked. Prefer AppendBatchLocked when the caller already guarantees
// exclusive access.
func (s *Segment) AppendBatchUnsafe(events []*types.Event, indexInterval int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.appendBatchInternal(events, indexInterval)
}

// AppendPreparedBatchLocked appends a batch of pre-encoded records.
// The caller MUST hold the WAL lock (or any other outer lock that serializes
// access to the active segment). This method acquires the segment lock so that
// mmap writes/metadata remain consistent with concurrent Sync/FlushBuffer/Read
// callers. This avoids the previous double-lock deadlock because the segment
// lock is never held while waiting for the WAL lock.
func (s *Segment) AppendPreparedBatchLocked(prepared []*PreparedRecord, indexInterval int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if !s.isActive.Load() {
		return fmt.Errorf("cannot append to closed segment")
	}

	// Make room for the whole batch at once, before anything of it is written.
	if s.mmapData != nil && s.cipher == nil {
		var size int64
		for _, prep := range prepared {
			size += int64(len(prep.Buf))
		}
		if err := s.reserveMmap(size); err != nil {
			return err
		}
	}

	// Track position from current size (buffered writes)
	filePos := s.sizeBytes

	for _, prep := range prepared {
		// Write record to buffer
		written, err := s.writeRecord(prep.Buf)
		if err != nil {
			return fmt.Errorf("write record: %w", err)
		}

		// Update metadata
		s.lastOffset.Store(prep.Event.Offset)
		s.lastTS.Store(prep.Event.GetScheduleTs())
		if s.firstTS.Load() == 0 {
			s.firstTS.Store(prep.Event.GetScheduleTs())
		}
		s.times.note(prep.Event.GetScheduleTs())
		s.nextOffset++

		s.sizeBytes = filePos + written

		if err := s.indexRecord(prep.Event.GetScheduleTs(), prep.Event.Offset, filePos, indexInterval); err != nil {
			return err
		}

		// Advance file pos for next event in batch
		filePos += written
	}

	return nil
}

// AppendPreparedBatchUnsafe is a convenience wrapper that acquires s.mu before
// calling AppendPreparedBatchLocked. Prefer AppendPreparedBatchLocked when the
// caller already guarantees exclusive access.
func (s *Segment) AppendPreparedBatchUnsafe(prepared []*PreparedRecord, indexInterval int64) error {
	return s.AppendPreparedBatchLocked(prepared, indexInterval)
}

// appendBatchInternal is the shared batch append implementation.
// Caller must already hold s.mu (or equivalent exclusive access).
func (s *Segment) appendBatchInternal(events []*types.Event, indexInterval int64) error {
	if !s.isActive.Load() {
		return fmt.Errorf("cannot append to closed segment")
	}

	// Track position from current size (buffered writes)
	filePos := s.sizeBytes

	for _, event := range events {
		// Build event record
		record, err := s.buildEventRecord(event)
		if err != nil {
			return fmt.Errorf("build event record: %w", err)
		}

		// Write record to buffer
		written, err := s.writeRecord(record)
		if err != nil {
			return fmt.Errorf("write record: %w", err)
		}

		// Update metadata
		s.lastOffset.Store(event.Offset)
		s.lastTS.Store(event.GetScheduleTs())
		if s.firstTS.Load() == 0 {
			s.firstTS.Store(event.GetScheduleTs())
		}
		s.times.note(event.GetScheduleTs())
		s.nextOffset++

		s.sizeBytes = filePos + written

		if err := s.indexRecord(event.GetScheduleTs(), event.Offset, filePos, indexInterval); err != nil {
			return err
		}

		// Advance file pos for next event in batch
		filePos += written
	}

	return nil
}

// appendEventActive appends to active segment (internal, caller holds lock)
func (s *Segment) appendEventActive(event *types.Event, indexInterval int64) error {
	// Get current buffered position (approximation - will be exact after flush)
	filePos := s.sizeBytes

	// Build event record
	record, err := s.buildEventRecord(event)
	if err != nil {
		return fmt.Errorf("build event record: %w", err)
	}

	// Write record to buffer (buffered I/O)
	written, err := s.writeRecord(record)
	if err != nil {
		return fmt.Errorf("write record: %w", err)
	}

	// Update metadata
	s.lastOffset.Store(event.Offset)
	s.lastTS.Store(event.GetScheduleTs())
	if s.firstTS.Load() == 0 {
		s.firstTS.Store(event.GetScheduleTs())
	}
	s.times.note(event.GetScheduleTs())
	s.nextOffset++
	s.sizeBytes = filePos + written

	return s.indexRecord(event.GetScheduleTs(), event.Offset, filePos, indexInterval)
}

// indexSpanBytes is the most record bytes the index leaves between two of its
// entries, whatever the interval in events.
//
// A read finds its record from the nearest entry before it, passing over the
// records in between by their lengths, and has to read them from the file to
// do so. With an entry every thousand events of a kilobyte or two, a point
// read read a megabyte on average for one event: in the soak, bringing events
// back from the cold store this way took a tenth of a leader's CPU. An entry
// is 24 bytes, held in memory for every segment, so this costs at most 10 MiB
// of memory for 100 GiB of log.
const indexSpanBytes = 256 << 10

// indexRecord adds an index entry for the record just appended at filePos,
// when one is due: every indexInterval events, and whenever indexSpanBytes of
// records have been written since the last entry. The caller holds s.mu, and
// has counted the record in s.nextOffset.
//
// It takes the index's own lock (AddEntryUnsafe), not the WAL's or the
// segment's, which the caller already holds.
func (s *Segment) indexRecord(scheduleTs, offset, filePos, indexInterval int64) error {
	byCount := s.nextOffset-s.firstOffset >= s.nextIndexOffset
	if !byCount && filePos-s.lastIndexPos < indexSpanBytes {
		return nil
	}
	if err := s.index.AddEntryUnsafe(scheduleTs, offset, filePos); err != nil {
		return fmt.Errorf("write index: %w", err)
	}
	if byCount {
		s.nextIndexOffset += indexInterval
	}
	s.lastIndexPos = filePos
	s.indexEntries++
	return nil
}

// AppendEventUnsafe appends an event without acquiring s.mu.
// The caller MUST guarantee exclusive access.
func (s *Segment) AppendEventUnsafe(event *types.Event, indexInterval int64) error {
	if s.isActive.Load() {
		return s.appendEventActive(event, indexInterval)
	}
	return fmt.Errorf("cannot append to closed segment")
}

// buildEventRecord builds binary event record (v2 format).
// Layout: [length 4][crc32 4][term 8][offset 8][schedule_ts 8][msgID len 2][msgID]
// [topic len 2][topic][payload len 4][payload][checksum 4][meta count 2][meta...]
func (s *Segment) buildEventRecord(event *types.Event) ([]byte, error) {
	// Calculate sizes
	msgIDLen := len(event.GetMessageId())
	topicLen := len(event.Topic)
	payloadLen := len(event.Payload)
	metaCount := len(event.Meta)

	if event.Checksum == 0 && payloadLen > 0 {
		event.Checksum = crc32.ChecksumIEEE(event.Payload)
	}

	// Calculate total size with overflow checking
	size := 4 + 4 + 8 + 8 + 8 + 2 + msgIDLen + 2 + topicLen + 4 + payloadLen + 4 + 2
	for k, v := range event.Meta {
		metaEntrySize := 2 + len(k) + 2 + len(v)
		// Check for integer overflow
		if size > math.MaxInt-metaEntrySize {
			return nil, fmt.Errorf("event record too large: overflow in size calculation")
		}
		size += metaEntrySize
	}

	// Reuse buffer if possible
	if cap(s.recordBuf) < size {
		// Grow buffer efficiently
		s.recordBuf = make([]byte, size*2)
	}

	// Slice to required size
	record := s.recordBuf[:size]
	offset := 0

	// Length (4 bytes)
	binary.BigEndian.PutUint32(record[offset:offset+4], uint32(size))
	offset += 4

	// CRC32 (4 bytes) - skip for now, fill later
	offset += 4

	// Term (8 bytes)
	binary.BigEndian.PutUint64(record[offset:offset+8], uint64(event.GetTerm()))
	offset += 8

	// Offset (8 bytes)
	binary.BigEndian.PutUint64(record[offset:offset+8], uint64(event.Offset))
	offset += 8

	// Schedule timestamp (8 bytes)
	binary.BigEndian.PutUint64(record[offset:offset+8], uint64(event.GetScheduleTs()))
	offset += 8

	// Message ID length (2 bytes)
	binary.BigEndian.PutUint16(record[offset:offset+2], uint16(msgIDLen))
	offset += 2

	// Message ID (N bytes)
	copy(record[offset:offset+msgIDLen], event.GetMessageId())
	offset += msgIDLen

	// Topic length (2 bytes)
	binary.BigEndian.PutUint16(record[offset:offset+2], uint16(topicLen))
	offset += 2

	// Topic (N bytes)
	copy(record[offset:offset+topicLen], event.Topic)
	offset += topicLen

	// Payload length (4 bytes)
	binary.BigEndian.PutUint32(record[offset:offset+4], uint32(payloadLen))
	offset += 4

	// Payload (N bytes)
	copy(record[offset:offset+payloadLen], event.Payload)
	offset += payloadLen

	// Payload checksum (4 bytes)
	binary.BigEndian.PutUint32(record[offset:offset+4], event.Checksum)
	offset += 4

	// Meta count (2 bytes)
	binary.BigEndian.PutUint16(record[offset:offset+2], uint16(metaCount))
	offset += 2

	// Meta entries
	for k, v := range event.Meta {
		// Key length (2 bytes)
		binary.BigEndian.PutUint16(record[offset:offset+2], uint16(len(k)))
		offset += 2

		// Key (N bytes)
		copy(record[offset:offset+len(k)], k)
		offset += len(k)

		// Value length (2 bytes)
		binary.BigEndian.PutUint16(record[offset:offset+2], uint16(len(v)))
		offset += 2

		// Value (N bytes)
		copy(record[offset:offset+len(v)], v)
		offset += len(v)
	}

	// Calculate and write CRC32 (covers term, offset, payload, checksum, meta)
	crc := crc32.ChecksumIEEE(record[8:])
	binary.BigEndian.PutUint32(record[4:8], crc)

	return record, nil
}

// parseEventRecordWithoutLength parses binary event record that doesn't include length prefix.
// The v2 record layout is: [crc32 4][term 8][offset 8][schedule_ts 8][msgID len 2][msgID]
// [topic len 2][topic][payload len 4][payload][checksum 4][meta count 2][meta...]
func parseEventRecordWithoutLength(record []byte) (*types.Event, error) {
	if len(record) < 4+8+8+8 {
		return nil, fmt.Errorf("record too short")
	}

	// Validate CRC32 checksum
	storedCRC := binary.BigEndian.Uint32(record[0:4])
	computedCRC := crc32.ChecksumIEEE(record[4:])
	if storedCRC != computedCRC {
		return nil, fmt.Errorf("CRC32 mismatch: stored=0x%08x computed=0x%08x (data corruption detected)", storedCRC, computedCRC)
	}

	offset := 4 // Skip CRC32 (4 bytes), length was already read separately

	// Term (8 bytes)
	term := int64(binary.BigEndian.Uint64(record[offset : offset+8]))
	offset += 8

	// Offset (8 bytes)
	eventOffset := int64(binary.BigEndian.Uint64(record[offset : offset+8]))
	offset += 8

	// Schedule timestamp (8 bytes)
	scheduleTs := int64(binary.BigEndian.Uint64(record[offset : offset+8]))
	offset += 8

	// Message ID length (2 bytes)
	if offset+2 > len(record) {
		return nil, fmt.Errorf("record bounds exceeded for message ID length")
	}
	msgIDLen := int(binary.BigEndian.Uint16(record[offset : offset+2]))
	offset += 2

	// Message ID (N bytes)
	if offset+msgIDLen > len(record) {
		return nil, fmt.Errorf("record bounds exceeded for message ID")
	}
	messageID := string(record[offset : offset+msgIDLen])
	offset += msgIDLen

	// Topic length (2 bytes)
	if offset+2 > len(record) {
		return nil, fmt.Errorf("record bounds exceeded for topic length")
	}
	topicLen := int(binary.BigEndian.Uint16(record[offset : offset+2]))
	offset += 2

	// Topic (N bytes)
	if offset+topicLen > len(record) {
		return nil, fmt.Errorf("record bounds exceeded for topic")
	}
	topic := string(record[offset : offset+topicLen])
	offset += topicLen

	// Payload length (4 bytes)
	if offset+4 > len(record) {
		return nil, fmt.Errorf("record bounds exceeded for payload length")
	}
	payloadLen := int(binary.BigEndian.Uint32(record[offset : offset+4]))
	offset += 4

	// Payload (N bytes)
	if offset+payloadLen > len(record) {
		return nil, fmt.Errorf("record bounds exceeded for payload")
	}
	payload := make([]byte, payloadLen)
	copy(payload, record[offset:offset+payloadLen])
	offset += payloadLen

	// Payload checksum (4 bytes)
	if offset+4 > len(record) {
		return nil, fmt.Errorf("record bounds exceeded for checksum")
	}
	checksum := binary.BigEndian.Uint32(record[offset : offset+4])
	offset += 4

	// Meta count (2 bytes)
	if offset+2 > len(record) {
		return nil, fmt.Errorf("record bounds exceeded for meta count")
	}
	metaCount := int(binary.BigEndian.Uint16(record[offset : offset+2]))
	offset += 2

	// Meta entries
	meta := make(map[string]string)
	for i := 0; i < metaCount; i++ {
		// Key length (2 bytes)
		if offset+2 > len(record) {
			return nil, fmt.Errorf("record bounds exceeded for meta key length at index %d", i)
		}
		keyLen := int(binary.BigEndian.Uint16(record[offset : offset+2]))
		offset += 2

		// Key (N bytes)
		if offset+keyLen > len(record) {
			return nil, fmt.Errorf("record bounds exceeded for meta key at index %d", i)
		}
		key := string(record[offset : offset+keyLen])
		offset += keyLen

		// Value length (2 bytes)
		if offset+2 > len(record) {
			return nil, fmt.Errorf("record bounds exceeded for meta value length at index %d", i)
		}
		valLen := int(binary.BigEndian.Uint16(record[offset : offset+2]))
		offset += 2

		// Value (N bytes)
		if offset+valLen > len(record) {
			return nil, fmt.Errorf("record bounds exceeded for meta value at index %d", i)
		}
		value := string(record[offset : offset+valLen])
		offset += valLen

		meta[key] = value
	}

	return &types.Event{
		MessageId:   messageID,
		ScheduleTs:  scheduleTs,
		Payload:     payload,
		Topic:       topic,
		Meta:        meta,
		Offset:      eventOffset,
		PartitionId: 0,
		Term:        term,
		Checksum:    checksum,
	}, nil
}

// writeRecord writes record to segment using mmap if available, otherwise bufio.Writer.
// If encryption is enabled, the record payload is encrypted with AES-256-GCM.
// Returns the actual number of bytes written to the segment file.
func (s *Segment) writeRecord(record []byte) (int64, error) {
	// Fast path: use mmap for zero-copy writes if available
	if s.mmapData != nil && s.cipher == nil {
		return s.writeRecordMmap(record)
	}

	// Slow path: use bufio.Writer (for encrypted or non-mmap segments)
	return s.writeRecordBuffered(record)
}

// writeRecordMmap writes directly to memory-mapped file (zero-copy, zero-syscall).
func (s *Segment) writeRecordMmap(record []byte) (int64, error) {
	recordLen := int64(len(record))
	if recordLen == 0 {
		return 0, nil
	}

	if err := s.reserveMmap(recordLen); err != nil {
		return 0, err
	}

	// Copy directly to mmap (single memcpy, no syscall)
	copy(s.mmapData[s.mmapWritePos:], record)
	s.mmapWritePos += recordLen
	s.sizeBytes = s.mmapWritePos

	return recordLen, nil
}

// mmapHeadroom is the most room a mapping is given beyond what an append needs
// when it grows.
//
// A segment is preallocated to the size at which it is closed, so what makes
// it grow is as a rule its last batch, which runs a little past that size. The
// mapping, and the file with it, used to double then: every closed segment of
// an unencrypted log kept twice its size on disk, 1 GiB for each 512 MiB, and
// the node ran out of disk at the last append of a segment with half a
// segment's worth of space still free. A segment that has a way to go, one
// that a restore or a cut left without preallocated space, still doubles while
// it is small, and grows by this much at a time after that.
const mmapHeadroom = 4 << 20

// reserveMmap makes sure the mapping has room for n more bytes of records,
// and grows it when it does not. It uses len(s.mmapData) — the actual mapped
// length — as the authoritative bound rather than s.mmapSize, so a
// stale/oversized mmapSize can never let a copy run past the end of the real
// buffer. The caller holds s.mu.
func (s *Segment) reserveMmap(n int64) error {
	needed := s.mmapWritePos + n
	if needed <= int64(len(s.mmapData)) {
		return nil
	}
	if err := s.remapMmap(needed, min(s.mmapSize, mmapHeadroom)); err != nil {
		return fmt.Errorf("remap mmap: %w", err)
	}
	return nil
}

// segmentWriteBufSize is the size of the buffer a segment writes through when
// it does not write to its mapping.
const segmentWriteBufSize = 4 << 20

// bufferedWriter returns that buffer, and makes it on first use. Only a segment
// that is appended to without a mapping needs one: an encrypted segment, or one
// whose file could not be mapped. Every segment used to get one when it was
// created or opened, so a node held 4 MiB for each segment of its logs from the
// moment it started, whether or not the segment would ever be written again.
func (s *Segment) bufferedWriter() *bufio.Writer {
	if s.writer == nil {
		s.writer = bufio.NewWriterSize(s.segmentFile, segmentWriteBufSize)
	}
	return s.writer
}

// flushWriter writes out what the buffer holds, when there is a buffer.
func (s *Segment) flushWriter() error {
	if s.writer == nil {
		s.buffered.Store(false)
		return nil
	}
	if err := s.writer.Flush(); err != nil {
		return err
	}
	s.buffered.Store(false)
	return nil
}

// writeRecordBuffered writes using bufio.Writer (for encryption or fallback).
func (s *Segment) writeRecordBuffered(record []byte) (int64, error) {
	if s.cipher != nil {
		// record includes 4-byte length prefix; encrypt payload after it.
		if len(record) < 4 {
			return 0, fmt.Errorf("record too short for encryption")
		}
		plaintext := record[4:]
		// The ciphertext starts at the byte position immediately after the length
		// prefix we are about to write. Positions are unique and monotonic within a
		// partition, so they make a safe deterministic GCM counter nonce.
		ciphertextPos := s.sizeBytes + 4
		ciphertext, err := s.cipher.EncryptRecord(plaintext, ciphertextPos)
		if err != nil {
			return 0, fmt.Errorf("encrypt: %w", err)
		}
		// Write new length prefix for encrypted payload
		var length [4]byte
		binary.BigEndian.PutUint32(length[:], uint32(4+len(ciphertext)))
		n1, err := s.bufferedWriter().Write(length[:])
		if n1 > 0 {
			s.buffered.Store(true)
		}
		if err != nil {
			return int64(n1), err
		}
		n2, err := s.bufferedWriter().Write(ciphertext)
		if n2 > 0 {
			s.buffered.Store(true)
		}
		return int64(n1 + n2), err
	}
	n, err := s.bufferedWriter().Write(record)
	if n > 0 {
		s.buffered.Store(true)
	}
	return int64(n), err
}

// failedWriteLocked records err, if it is the segment's first failed write-out
// or sync, and returns the first one, or nil when none has failed.
//
// A failure sticks. Linux reports a failed writeback once, to the next fsync,
// and may drop the pages it could not write; an fsync after that succeeds
// without them. A flush that started after a failed one, and found nothing
// wrong, could otherwise make an append look durable before the log learned
// of the failure. The caller must hold flushMu.
func (s *Segment) failedWriteLocked(err error) error {
	if err != nil && s.writeErr == nil {
		s.writeErr = err
	}
	return s.writeErr
}

// remapMmap remaps the file with a new size: needed, and headroom beyond it if
// the disk has that much.
func (s *Segment) remapMmap(needed, headroom int64) error {
	s.flushMu.Lock()
	defer s.flushMu.Unlock()
	if err := s.failedWriteLocked(nil); err != nil {
		return err
	}

	if s.mmapData != nil {
		// The mapping is written out before it goes, and a failure is the
		// append's: what the mapping held may not be on disk.
		if err := syncMmap(s.mmapData); err != nil {
			return s.failedWriteLocked(fmt.Errorf("sync mapping before remap: %w", err))
		}
		if err := munmapFile(s.mmapData); err != nil {
			return fmt.Errorf("unmap old mmap: %w", err)
		}
		s.mmapData = nil
	}

	// Extend file. Room to spare is not worth failing an append for.
	newSize := needed + headroom
	err := preallocateFile(s.segmentFile, newSize)
	if err != nil && headroom > 0 {
		newSize = needed
		err = preallocateFile(s.segmentFile, newSize)
	}
	if err != nil {
		return fmt.Errorf("preallocate for remap: %w", err)
	}

	// Remap
	mmapData, err := mmapFile(s.segmentFile, newSize)
	if err != nil {
		return fmt.Errorf("mmap after preallocate: %w", err)
	}

	s.mmapData = mmapData
	// Track the ACTUAL mapped length, not the requested newSize. They are equal
	// here, but sourcing mmapSize from len(mmapData) guarantees the two never
	// diverge — the write path relies on that invariant to bound its copies.
	s.mmapSize = int64(len(mmapData))
	return nil
}

// FlushBuffer flushes the buffered writer without syncing to disk.
// For mmap segments, this syncs the mmap view to disk.
// Safe to call on a closed segment — returns nil without action.
func (s *Segment) FlushBuffer() error {
	s.mu.RLock()
	closed := s.closed
	mapped := s.mmapData != nil
	pos := s.mmapWritePos
	s.mu.RUnlock()
	if closed {
		return nil
	}
	// If using mmap, sync mmap to disk. s.mu is released before waiting for
	// flushMu: a flush queued behind an in-flight sync while still holding the
	// read lock would park the next appender (a writer on s.mu) for the rest of
	// that sync. mmapData and closed only change with flushMu held, so they are
	// re-read under it.
	if mapped {
		s.flushMu.Lock()
		defer s.flushMu.Unlock()
		if s.closed {
			return nil
		}
		if err := s.failedWriteLocked(nil); err != nil {
			return err
		}
		if s.mmapData == nil {
			return nil // deactivated meanwhile, which flushes before unmapping
		}
		return s.failedWriteLocked(s.syncMmapTailLocked(pos))
	}
	// Buffered writer is not thread-safe, so flush it under s.mu, then release
	// s.mu before acquiring flushMu so an in-flight Sync never blocks readers or
	// appends on s.mu.
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	err := s.flushWriter()
	s.mu.Unlock()

	s.flushMu.Lock()
	defer s.flushMu.Unlock()
	if s.closed && err == nil {
		return nil
	}
	return s.failedWriteLocked(err)
}

// WriteOut hands what the segment's buffer holds to the operating system,
// without syncing it: the records are then in the file for whoever reads it,
// and a later Sync makes them durable. A mapped segment has no buffer; what
// was appended to it is in the file already.
//
// It does not wait for flushMu, which a sync holds for as long as the disk
// takes: an append that writes out behind a sync in flight would wait for
// that sync, and the appends that arrive during one sync could not share the
// next. The buffer is guarded by s.mu. A write that fails is recorded as
// FlushBuffer records it; one that failed earlier is reported by the sync
// that follows, as it would be anyway.
func (s *Segment) WriteOut() error {
	s.mu.Lock()
	if s.closed || s.mmapData != nil || s.writer == nil {
		s.mu.Unlock()
		return nil
	}
	err := s.flushWriter()
	s.mu.Unlock()
	if err == nil {
		return nil
	}
	s.flushMu.Lock()
	defer s.flushMu.Unlock()
	return s.failedWriteLocked(err)
}

// Sync persists the segment file to disk (fdatasync).
// For mmap segments, this flushes the mmap view.
// Safe to call on a closed segment — returns nil without action.
func (s *Segment) Sync() error {
	s.mu.RLock()
	closed := s.closed
	pos := s.mmapWritePos
	s.mu.RUnlock()
	if closed {
		return nil
	}
	// As in FlushBuffer, wait for flushMu without holding s.mu so appends can
	// continue while another sync is in flight, then re-read the state that
	// only changes under flushMu.
	s.flushMu.Lock()
	defer s.flushMu.Unlock()
	if s.closed {
		return nil
	}
	if err := s.failedWriteLocked(nil); err != nil {
		return err
	}
	if s.mmapData != nil {
		if err := s.syncMmapTailLocked(pos); err != nil {
			return s.failedWriteLocked(err)
		}
	}
	return s.failedWriteLocked(s.segmentFile.Sync())
}

// mmapPageSize aligns partial flushes: msync rejects unaligned addresses.
var mmapPageSize = int64(os.Getpagesize())

// syncMmapTailLocked flushes the mapped bytes written since the last flush, up
// to pos. Records are append-only, so the already-flushed prefix cannot have
// changed; re-walking it on every flush costs time proportional to the whole
// segment. The caller must hold flushMu and have checked mmapData != nil.
func (s *Segment) syncMmapTailLocked(pos int64) error {
	if pos > int64(len(s.mmapData)) {
		pos = int64(len(s.mmapData))
	}
	if pos <= s.mmapFlushedPos {
		return nil
	}
	start := s.mmapFlushedPos - s.mmapFlushedPos%mmapPageSize
	if err := syncMmap(s.mmapData[start:pos]); err != nil {
		return err
	}
	s.mmapFlushedPos = pos
	return nil
}

// Flush flushes pending writes and syncs to disk.
// This is expensive; prefer FlushBuffer for routine flushing.
func (s *Segment) Flush() error {
	if err := s.FlushBuffer(); err != nil {
		return err
	}
	return s.Sync()
}
