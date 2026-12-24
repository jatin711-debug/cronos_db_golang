package storage

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

// TruncateAfterOffset removes all records with offset > keepThroughOffset from
// this segment, so its new last offset becomes keepThroughOffset. It is used by
// follower log truncation when a higher-term leader's log diverges from (starts
// before) the follower's tail. Records are located by scanning from the header;
// the byte position of the first record to drop becomes the new segment size.
//
// Returns the number of records removed. If keepThroughOffset is at or past the
// segment's last offset, it is a no-op.
func (s *Segment) TruncateAfterOffset(keepThroughOffset int64) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return 0, fmt.Errorf("truncate on closed segment")
	}
	if keepThroughOffset >= s.lastOffset.Load() {
		return 0, nil // nothing to drop
	}

	// Flush buffered/mmap writes so the on-disk view is complete before scanning.
	if s.mmapData != nil {
		s.flushMu.Lock()
		syncErr := syncMmap(s.mmapData[:s.mmapWritePos])
		s.flushMu.Unlock()
		if syncErr != nil {
			return 0, fmt.Errorf("sync mmap before truncate: %w", syncErr)
		}
	} else if err := s.flushWriter(); err != nil {
		return 0, fmt.Errorf("flush writer before truncate: %w", err)
	}

	// Scan from the header to find the byte position of the first record whose
	// offset exceeds keepThroughOffset, and the new last-good offset.
	var cutPos int64 = -1
	var newLastOffset int64 = s.firstOffset - 1
	var newLastTS int64
	var kept timeRange // of the events that stay
	lengthBytes := make([]byte, 4)
	recordBuf := make([]byte, 0, 4096)
	var plain []byte
	currentPos := int64(64) // after header

	for currentPos < s.sizeBytes {
		recordStart := currentPos
		if _, err := s.segmentFile.ReadAt(lengthBytes, currentPos); err != nil {
			if err == io.EOF {
				break
			}
			return 0, fmt.Errorf("read length: %w", err)
		}
		length := int64(binary.BigEndian.Uint32(lengthBytes))
		if length <= 4 || length > MaxRecordLength {
			break
		}
		recordLen := int(length - 4)
		if cap(recordBuf) < recordLen {
			recordBuf = make([]byte, recordLen)
		}
		record := recordBuf[:recordLen]
		if _, err := s.segmentFile.ReadAt(record, currentPos+4); err != nil {
			return 0, fmt.Errorf("read record: %w", err)
		}
		decrypted, err := s.decryptRecordInto(&plain, record, currentPos+4)
		if err != nil {
			return 0, fmt.Errorf("decrypt during truncate: %w", err)
		}
		event, err := parseEventRecordWithoutLength(decrypted)
		if err != nil {
			return 0, fmt.Errorf("parse during truncate: %w", err)
		}

		if event.Offset > keepThroughOffset {
			cutPos = recordStart
			break
		}
		newLastOffset = event.Offset
		newLastTS = event.GetScheduleTs()
		kept.note(event.GetScheduleTs())
		currentPos += 4 + int64(recordLen)
	}

	if cutPos < 0 {
		return 0, nil // did not find any record to drop
	}

	// Physically truncate the file to cutPos. truncateToPosition handles the
	// munmap/remap dance and updates sizeBytes + mmapWritePos. Lock order is
	// s.mu (held) -> flushMu (taken inside), consistent with Close/closeLocked.
	if err := s.truncateToPosition(cutPos); err != nil {
		return 0, fmt.Errorf("truncate segment file to %d: %w", cutPos, err)
	}

	s.lastOffset.Store(newLastOffset)
	s.lastTS.Store(newLastTS)
	s.times = kept
	s.nextOffset = newLastOffset + 1

	// Reconcile the sparse index so it holds no entries past the new last offset.
	if s.index != nil {
		if err := s.index.Truncate(newLastOffset); err != nil {
			return 0, fmt.Errorf("truncate index to %d: %w", newLastOffset, err)
		}
	}

	// Return value is advisory; the WAL computes the authoritative removed count
	// from its offset counters. Report 1 to signal that a truncation occurred.
	return 1, nil
}

// scan scans segment to recover metadata and handles tail corruption
// by truncating any half-written or corrupt frames at the end of the file.
func (s *Segment) scan() error {
	// Scan segment file to find last offset and timestamp
	file := s.segmentFile

	// Seek to start (after header)
	if _, err := file.Seek(64, io.SeekStart); err != nil {
		return fmt.Errorf("seek to start: %w", err)
	}

	s.lastOffset.Store(-1)
	s.firstTS.Store(0)
	s.lastTS.Store(0)
	s.times = timeRange{}

	// Capture the on-disk size before the scan loop mutates s.sizeBytes (line
	// below: s.sizeBytes = lastGoodPos on each valid record). The truncation
	// guard must compare against the original file size, otherwise a corrupt
	// tail that lies within the preallocated region never triggers truncation
	// (lastGoodPos == s.sizeBytes after the loop).
	origSizeBytes := s.sizeBytes

	var lastGoodPos int64 = 64 // Track position of last valid record end
	var recordStartPos int64 = 64
	lengthBytes := make([]byte, 4)
	recordBuf := make([]byte, 0, 4096)
	var plain []byte
	// invalid is why reading stopped before the end of the file, when it was
	// for anything but reaching space that was never written.
	invalid := ""
	// Positions are tracked in lastGoodPos, and OpenSegment repositions the file
	// handle after the scan, so reading ahead here is safe.
	reader := bufio.NewReaderSize(file, 1<<20)

	// The index on disk can stop short of the segment: its entries are
	// buffered and written out from time to time, so a process that is killed
	// loses the latest. Every record is read here anyway; the missing entries
	// are noted on the way and added below. Without them a point read beyond
	// the last entry scanned, and decrypted, everything from that entry on.
	indexedThrough := int64(-1)
	if s.index != nil {
		indexedThrough = s.index.lastEntryOffset()
	}
	var missing []IndexEntry
	nextMissing := indexedThrough + rebuiltIndexInterval
	if indexedThrough < 0 {
		nextMissing = -1 // the first record gets an entry
	}
	// The entries added are also no more than indexSpanBytes apart, as the
	// ones written with the records are (indexRecord).
	lastIndexedPos := int64(0)
	if s.index != nil {
		if last, found := s.index.FindEntryByOffset(indexedThrough); found {
			lastIndexedPos = last.FilePosition
		}
	}

	// Read through all records
	for {
		recordStartPos = lastGoodPos

		// Read record length
		if _, err := io.ReadFull(reader, lengthBytes); err != nil {
			if err == io.EOF {
				// Clean end of file
				break
			}
			if err == io.ErrUnexpectedEOF {
				invalid = "the file ends inside a record length"
				break
			}
			return fmt.Errorf("read length: %w", err)
		}

		length := int64(binary.BigEndian.Uint32(lengthBytes))
		if length == 0 {
			// Space that was never written, which a preallocated file ends
			// with, unless something follows it.
			if follows, err := dataFollows(reader); err != nil {
				return fmt.Errorf("read after the last record: %w", err)
			} else if follows {
				invalid = "a record length of 0 with data after it"
			}
			break
		}
		if length <= 4 || length > MaxRecordLength { // Sanity check: must be > 4 bytes, max 10MB record
			invalid = fmt.Sprintf("a record length of %d", length)
			break
		}

		// Read remainder of record (length includes the 4-byte length field itself)
		recordLen := int(length - 4)
		if cap(recordBuf) < recordLen {
			recordBuf = make([]byte, recordLen)
		}
		recordData := recordBuf[:recordLen]
		if _, err := io.ReadFull(reader, recordData); err != nil {
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				invalid = fmt.Sprintf("a record of %d bytes that the file ends inside of", length)
				break
			}
			return fmt.Errorf("read record: %w", err)
		}

		// Decrypt if needed, then parse event to get offset and timestamp
		decrypted, err := s.decryptRecordInto(&plain, recordData, lastGoodPos+4)
		if err != nil {
			torn, tornErr := s.tornRecord(recordData, lastGoodPos, reader)
			if tornErr != nil {
				return fmt.Errorf("read after the record at %d: %w", lastGoodPos, tornErr)
			}
			if !torn {
				return fmt.Errorf("decrypt existing record at %d (wrong key or corrupt data): %w", lastGoodPos, err)
			}
			invalid = fmt.Sprintf("a record of %d bytes that was not completely written", length)
			break
		}
		if s.cipher != nil && lastGoodPos == 64 {
			s.cipher.proven.Store(true)
		}
		event, err := parseEventRecordWithoutLength(decrypted)
		if err != nil {
			// CRC mismatch or parse error
			invalid = fmt.Sprintf("a record that does not read (%v)", err)
			break
		}

		// Valid record - update last good position
		if lastGoodPos == 64 {
			s.firstTS.Store(event.GetScheduleTs())
		}
		s.lastOffset.Store(event.Offset)
		s.lastTS.Store(event.GetScheduleTs())
		s.times.note(event.GetScheduleTs())
		if s.index != nil && event.Offset > indexedThrough &&
			(event.Offset >= nextMissing || recordStartPos-lastIndexedPos >= indexSpanBytes) {
			missing = append(missing, IndexEntry{Timestamp: event.GetScheduleTs(), Offset: event.Offset, FilePosition: recordStartPos})
			nextMissing = event.Offset + rebuiltIndexInterval
			lastIndexedPos = recordStartPos
		}
		lastGoodPos = recordStartPos + 4 + int64(len(recordData)) // After length + recordData
	}
	if len(missing) > 0 {
		if err := s.index.addMissing(missing); err != nil {
			return fmt.Errorf("add %d missing index entries: %w", len(missing), err)
		}
	}

	// Position the logical size at the real data end. OpenSegment then sets the
	// mmap write cursor (mmapWritePos) to this value. This is the actual corruption
	// fix: appends land immediately after the last valid record and reads stop at
	// lastOffset, so a preallocated or corrupt tail past lastGoodPos is never
	// written into or read. Previously the scan loop advanced s.sizeBytes to
	// lastGoodPos, which left mmapWritePos at the preallocated EOF — so the first
	// append after reopen wrote ~prealloc-size bytes past the data, corrupting
	// range reads on every restart.
	// An indexed, independently verified record beyond the scan boundary proves
	// this is not simply an interrupted final write or preallocated space. Check
	// before truncating the advisory index, so repeated opens retain the proof.
	if s.index != nil {
		offset, err := s.indexedRecordAfter(lastGoodPos, origSizeBytes)
		if err != nil {
			return err
		}
		s.validAfterTail = offset
		if offset >= 0 && invalid == "" {
			invalid = "zero-filled space before a later valid indexed record"
		}
	}
	realDataEnd := lastGoodPos
	s.sizeBytes = realDataEnd
	s.invalidTail, s.invalidAt, s.invalidWhy = invalid != "", lastGoodPos, invalid

	// Do NOT physically truncate the file/mmap here. Retaining the preallocated
	// tail keeps the segment's mmap at its full size so continued appends have
	// write headroom and never trigger a remap-on-grow. Trimming on reopen shrank
	// the mmap and forced that remap path, which on Windows could desynchronize the
	// mmap size bookkeeping from the actual mapped length and panic on the next
	// write (mmapWritePos past len(mmapData)). Correctness does not need the trim —
	// the write cursor is already at the real data end and reads are bounded by
	// lastOffset. Deliberate truncation (follower realign, retention) still goes
	// through WAL.TruncateToOffset / truncateToPosition.
	if realDataEnd < origSizeBytes && s.index != nil && s.validAfterTail < 0 {
		// Reconcile the sparse index so it holds no entries past the real data end
		// (a genuine corrupt tail could otherwise leave index entries pointing past
		// lastOffset). s.lastOffset is the last valid event offset.
		lastOff := s.lastOffset.Load()
		if err := s.index.Truncate(lastOff); err != nil {
			return fmt.Errorf("truncate index to offset %d: %w", lastOff, err)
		}
	}

	// If we couldn't find any events, start from firstOffset
	if s.lastOffset.Load() < s.firstOffset {
		s.lastOffset.Store(s.firstOffset - 1)
	}

	return nil
}

// indexedRecordAfter uses the index only as a hint. A record is evidence of
// damage only if its length, checksum (and authentication when encrypted),
// and offset all verify. Stale or missing index entries are not evidence.
func (s *Segment) indexedRecordAfter(position, fileSize int64) (int64, error) {
	for _, entry := range s.index.entriesAfter(s.lastOffset.Load()) {
		if entry.FilePosition <= position || entry.FilePosition > fileSize-4 {
			continue
		}
		var lengthBytes [4]byte
		if _, err := s.segmentFile.ReadAt(lengthBytes[:], entry.FilePosition); err != nil {
			return -1, fmt.Errorf("read indexed record length: %w", err)
		}
		length := int64(binary.BigEndian.Uint32(lengthBytes[:]))
		if length <= 4 || length > MaxRecordLength || length > fileSize-entry.FilePosition {
			continue
		}
		data := make([]byte, int(length-4))
		if _, err := s.segmentFile.ReadAt(data, entry.FilePosition+4); err != nil {
			return -1, fmt.Errorf("read indexed record: %w", err)
		}
		plain, err := s.decryptRecord(data, entry.FilePosition+4)
		if err != nil {
			continue
		}
		event, err := parseEventRecordWithoutLength(plain)
		if err == nil && event.Offset == entry.Offset {
			return event.Offset, nil
		}
	}
	return -1, nil
}

// dataFollows reports whether anything but zero bytes comes next in r. It
// looks at the next 64 KiB: enough to tell space that was never written from
// a hole punched into written data, without reading the whole of a
// preallocated file every time a log is opened.
func dataFollows(r io.Reader) (bool, error) {
	window := make([]byte, 64<<10)
	n, err := io.ReadFull(r, window)
	if err != nil && err != io.EOF && err != io.ErrUnexpectedEOF {
		return false, err
	}
	return !allZero(window[:n]), nil
}

// tornRecord reports whether an encrypted record that does not decrypt, at
// position in the file, is what an interrupted write leaves. rest is what
// comes after it.
//
// An encrypted segment is written through a buffer that may put out part of a
// record and keep the rest until the next flush. A record is written front to
// back and ends with its authentication tag, so when nothing is written after
// it and it ends in bytes that were never written, the zeros of preallocated
// space, the write did not complete.
//
// What the buffer has put out is not on disk either until it is synced, and a
// crash of the system can lose any part of it, whatever comes after: the disk
// takes the pages in no particular order. A page that did not get there reads
// as zeros, inside a record or across several. Ciphertext does not (see
// unwrittenHole).
//
// A wrong key fails every record, the first included. After a record of the
// same segment has decrypted, the key is known to be right and an unwritten
// last byte is enough; the first record of a segment must have its whole tag
// unwritten, which a written tag is with negligible probability. A hole counts
// once any record of the log has decrypted. Anything else is reported as it
// was: a wrong key or damage. A torn record is then handled like a plaintext
// record whose checksum fails (see WAL.judgeInvalidTails): cut off at the end
// of the log, with what follows it, and damage anywhere before that or when a
// valid record that the index knows follows.
func (s *Segment) tornRecord(record []byte, position int64, rest io.Reader) (bool, error) {
	if s.cipher == nil || len(record) == 0 {
		return false, nil
	}
	follows, err := dataFollows(rest)
	if err != nil {
		return false, err
	}
	if !follows {
		unwritten := 1
		if position == 64 {
			unwritten = s.cipher.aead.Overhead()
		}
		if allZero(record[len(record)-min(unwritten, len(record)):]) {
			return true, nil
		}
	}
	if !s.cipher.proven.Load() {
		return false, nil
	}
	return s.unwrittenHole(position, position+4+int64(len(record)), follows)
}

// diskSector is the least that a disk writes or leaves out, and what a hole
// left by an unfinished write begins and ends at multiples of. Filesystems
// write whole blocks, which are larger.
const diskSector = 512

// unwrittenHole reports whether a sector that the record at start to end lies
// in, or reaches into, was never written: it reads as zeros throughout,
// although at least as many of its bytes as an authentication tag has belong
// to the record or, when data follows, to what comes after it. An encrypted
// record holds that many zeros in a row, at a given place, with a probability
// of 2^-128.
func (s *Segment) unwrittenHole(start, end int64, follows bool) (bool, error) {
	from := start - start%diskSector
	sectors := make([]byte, (end-from+diskSector-1)/diskSector*diskSector)
	n, err := s.segmentFile.ReadAt(sectors, from)
	if err != nil && err != io.EOF {
		return false, err
	}
	for at := 0; at < n; at += diskSector {
		sector := sectors[at:min(at+diskSector, n)]
		first, last := from+int64(at), from+int64(at+len(sector))
		if !follows {
			last = min(last, end)
		}
		if last-max(first, start) >= int64(s.cipher.aead.Overhead()) && allZero(sector) {
			return true, nil
		}
	}
	return false, nil
}

// unfinishedSegmentFound says what CheckLog found in an unfinishedSegment.
const unfinishedSegmentFound = "a segment file that was being created and has no header yet"

// unfinishedSegment reports whether the last segment file of a log, filename,
// is what a crash left of one that was being created. before are the segments
// that come before it.
//
// Versions before 1.0 gave the file its name before its header was on disk
// (see writeUnpublishedSegment). Such a file is empty or holds nothing but
// zeros, no index points into it, and the segment before it is complete and
// ends where this one was to begin: that one is synced before a new one is
// made. All of it has to hold. A file that lacks a header and any of the rest
// may have held records, and is opened like any other, which fails.
func unfinishedSegment(dataDir, filename string, before []*Segment) (bool, error) {
	firstOffset, err := parseSegmentOffset(filename)
	if err != nil {
		return false, nil
	}
	if len(before) > 0 {
		previous := before[len(before)-1]
		if previous.invalidTail || previous.GetLastOffset()+1 != firstOffset {
			return false, nil
		}
	}
	index, err := os.Stat(filepath.Join(dataDir, "index", fmt.Sprintf("%020d.index", firstOffset)))
	if err != nil && !os.IsNotExist(err) {
		return false, fmt.Errorf("stat index of segment %s: %w", filename, err)
	}
	if err == nil && index.Size() > 0 {
		return false, nil
	}
	file, err := os.Open(filepath.Join(dataDir, "segments", filename))
	if err != nil {
		return false, err
	}
	defer file.Close()
	// A segment with a header is told apart by its first bytes.
	chunk := make([]byte, 1<<20)
	for size := 64; ; size = len(chunk) {
		n, err := io.ReadFull(file, chunk[:size])
		if !allZero(chunk[:n]) {
			return false, nil
		}
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			return true, nil
		}
		if err != nil {
			return false, fmt.Errorf("read segment %s: %w", filename, err)
		}
	}
}

func allZero(data []byte) bool {
	for _, b := range data {
		if b != 0 {
			return false
		}
	}
	return true
}

// InvalidTail reports whether the bytes after the segment's last valid record
// are something other than empty space, where they begin and what was found.
func (s *Segment) InvalidTail() (invalid bool, position int64, found string) {
	return s.invalidTail, s.invalidAt, s.invalidWhy
}

// clearInvalidTail overwrites everything after the segment's last valid record
// with zeros, which is what never-written space looks like.
//
// New records are written over an interrupted write from its start, but they
// need not reach its end. Whatever stuck out would still be there when the
// segment is full and closed, and the next time the log is opened it would be
// found in a closed segment, where bytes that are not records mean damage.
func (s *Segment) clearInvalidTail() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.invalidTail {
		return nil
	}
	info, err := s.segmentFile.Stat()
	if err != nil {
		return fmt.Errorf("stat segment: %w", err)
	}
	zeros := make([]byte, 1<<20)
	for position := s.invalidAt; position < info.Size(); position += int64(len(zeros)) {
		chunk := zeros[:min(int64(len(zeros)), info.Size()-position)]
		if _, err := s.segmentFile.WriteAt(chunk, position); err != nil {
			return fmt.Errorf("clear segment from byte %d: %w", s.invalidAt, err)
		}
	}
	if err := s.segmentFile.Sync(); err != nil {
		return fmt.Errorf("sync cleared segment: %w", err)
	}
	s.invalidTail, s.invalidWhy = false, ""
	return nil
}

// truncateToPosition truncates the segment file to the given position
func (s *Segment) truncateToPosition(pos int64) error {
	if pos >= s.sizeBytes {
		return nil // Nothing to truncate
	}

	s.flushMu.Lock()
	defer s.flushMu.Unlock()

	// Sync before truncating to ensure data integrity
	if err := s.segmentFile.Sync(); err != nil {
		return fmt.Errorf("sync before truncate: %w", err)
	}

	// Windows cannot truncate a file while it has an active memory mapping.
	// Unmap before truncating, then remap to the new size so reads/writes can
	// continue. Do this under flushMu to serialize with flush/sync/remap.
	hadMmap := s.mmapData != nil
	if hadMmap {
		if err := munmapFile(s.mmapData); err != nil {
			return fmt.Errorf("unmap before truncate: %w", err)
		}
		s.mmapData = nil
	}

	// Truncate the file. If this fails (e.g. Windows refuses to truncate a file
	// that another handle still has memory-mapped), remap at the ORIGINAL size so
	// the segment remains fully usable, and surface the error to the caller. The
	// caller in scan() treats trim failure as non-fatal because sizeBytes and
	// mmapWritePos are already positioned at the real data end — physical
	// truncation only reclaims the unused preallocated/corrupt tail on disk.
	if err := s.segmentFile.Truncate(pos); err != nil {
		if hadMmap {
			if remapData, remapErr := mmapFile(s.segmentFile, s.mmapSize); remapErr == nil {
				s.mmapData = remapData
			}
		}
		return fmt.Errorf("truncate to %d: %w", pos, err)
	}

	// Remap if the segment was memory-mapped.
	if hadMmap {
		mmapData, err := mmapFile(s.segmentFile, pos)
		if err != nil {
			return fmt.Errorf("remap after truncate: %w", err)
		}
		s.mmapData = mmapData
		s.mmapSize = pos
		s.mmapWritePos = pos
	}
	if s.mmapFlushedPos > pos {
		s.mmapFlushedPos = pos
	}

	// Reposition the OS file cursor and reset any buffered writer so subsequent
	// encrypted or non-mmap appends write at pos rather than past EOF (leaving a
	// zero hole; POSIX ftruncate does not move the file offset).
	if _, err := s.segmentFile.Seek(pos, io.SeekStart); err != nil {
		return fmt.Errorf("seek after truncate to %d: %w", pos, err)
	}
	if s.writer != nil {
		s.writer.Reset(s.segmentFile)
		s.buffered.Store(false)
	}

	// Sync again to ensure truncation is persisted
	if err := s.segmentFile.Sync(); err != nil {
		return fmt.Errorf("sync after truncate: %w", err)
	}

	s.sizeBytes = pos
	return nil
}
