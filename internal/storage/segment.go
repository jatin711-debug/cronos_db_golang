package storage

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"log"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"
)

// Segment is a single WAL segment file holding a contiguous offset range.
// Active segments accept appends via mmap (plaintext) or a buffered writer
// (encrypted); rotated segments remain readable until retention deletes them.
type Segment struct {
	mu              sync.RWMutex
	flushMu         sync.Mutex // serializes flush/sync with mmap remapping
	segmentFile     *os.File
	writer          *bufio.Writer // buffered path for encrypted or non-mmap writes; nil until one is made (bufferedWriter)
	reader          io.ReaderAt
	mmapData        []byte       // memory-mapped file view; nil when encrypted or unmapped
	mmapWritePos    int64        // current write cursor within mmapData (bytes)
	mmapSize        int64        // mapped length in bytes (tracks len(mmapData))
	mmapFlushedPos  int64        // mmap prefix already handed to the OS by syncMmap; guarded by flushMu
	writeErr        error        // first failed write-out or sync, returned by every later one; guarded by flushMu (see failedWriteLocked)
	firstOffset     int64        // first event offset stored in this segment
	lastOffset      atomic.Int64 // last event offset; -1 when empty
	firstTS         atomic.Int64 // schedule timestamp of first event (ms); 0 if unknown
	lastTS          atomic.Int64 // schedule timestamp of last event (ms)
	times           timeRange    // least and greatest schedule timestamp of its events
	nextOffset      int64        // next offset expected to be appended in this segment
	indexEntries    int64        // number of sparse index entries written
	nextIndexOffset int64        // relative event count threshold for next index entry
	lastIndexPos    int64        // file position of the record the last index entry was added for
	sizeBytes       int64        // logical data end in bytes (header + records)
	createdTS       int64        // segment creation time (Unix ms)
	isActive        atomic.Bool  // true while this segment accepts appends
	closed          bool         // true after Close(); reads/writes are rejected
	dataDir         string
	filename        string // e.g. "00000000000000000012.log"
	indexFilename   string // e.g. "00000000000000000012.index"
	index           *Index // sparse index for fast seeking by offset/timestamp
	recordBuf       []byte // reusable buffer for serialization
	cipher          *SegmentCipher

	// deleted is set by Delete: the segment has left the log.
	deleted atomic.Bool
	// buffered is true while writer holds bytes not yet flushed to segmentFile.
	// Readers check this without taking an exclusive lock in the common case.
	buffered atomic.Bool

	// invalidTail is set when the bytes after the last valid record are not
	// empty space: a record that was never finished, or one that no longer
	// reads. What that means depends on where the segment is in the log (see
	// WAL.loadSegments). invalidAt is where those bytes begin, invalidWhy what
	// was found there.
	invalidTail bool
	invalidAt   int64
	invalidWhy  string
	// validAfterTail is a verified indexed record beyond the scan boundary,
	// or -1 when the sparse index proves nothing about the tail.
	validAfterTail int64
	// predecessor is a durable boundary of the preceding segment, stored in
	// this segment's checksummed header. The first retained segment may omit it.
	predecessor    *segmentBoundary
	boundaryDamage bool
}

type segmentBoundary struct {
	first, last, size int64
}

const boundaryMagic = "BND1"

// SegmentHeaderVersion is the on-disk WAL segment format understood by this build.
const SegmentHeaderVersion = 2

var errBoundaryPublication = errors.New("segment boundary publication is uncertain")

const defaultSegmentPreallocSize = 64 * 1024 * 1024

// NewSegment creates a new segment using a conservative default preallocation
// size. WAL callers should use NewSegmentWithSize so the configured segment
// size is honored.
func NewSegment(dataDir string, firstOffset int64, isActive bool, cipher *SegmentCipher) (*Segment, error) {
	return NewSegmentWithSize(dataDir, firstOffset, isActive, cipher, defaultSegmentPreallocSize)
}

// NewSegmentWithSize creates a new segment and preallocates at most the
// configured segment size. Keeping this value tied to WALConfig avoids mapping
// 1GB for every partition regardless of the requested segment size.
func NewSegmentWithSize(dataDir string, firstOffset int64, isActive bool, cipher *SegmentCipher, segmentSize int64) (*Segment, error) {
	return newSegmentWithBoundary(dataDir, firstOffset, isActive, cipher, segmentSize, nil)
}

// unpublishedSuffix ends the name of a segment file whose header is not known to
// be on disk yet. Nothing that looks for segments takes such a name for one.
const unpublishedSuffix = ".tmp"

// writeUnpublishedSegment writes a file with nothing but a segment header, and
// space for records, and syncs it. It returns the file's name, which is the one
// it is to have with unpublishedSuffix.
//
// A segment file used to get its own name first, and its header after its space
// was reserved. A crash in between, or a disk that was full by then, left a file
// without a header at the end of the log, and the partition did not start
// again: a segment without a readable header is damaged.
func writeUnpublishedSegment(filePath string, header []byte, preallocSize int64) (unpublished string, err error) {
	unpublished = filePath + unpublishedSuffix
	file, err := os.OpenFile(unpublished, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0644)
	if err != nil {
		return "", fmt.Errorf("create segment file: %w", err)
	}
	defer func() {
		// Closed before it is renamed, which Windows insists on.
		if closeErr := file.Close(); err == nil && closeErr != nil {
			err = fmt.Errorf("close new segment file: %w", closeErr)
		}
		if err != nil {
			_ = os.Remove(unpublished)
		}
	}()
	// Pre-allocate segment file for zero-allocation writes.
	if err := preallocateFile(file, preallocSize); err != nil {
		// Pre-allocation is optional — log warning but continue
		log.Printf("[SEGMENT] Pre-allocation failed for %s: %v (continuing without pre-allocation)", filepath.Base(filePath), err)
	}
	if _, err := file.WriteAt(header, 0); err != nil {
		return "", fmt.Errorf("write header: %w", err)
	}
	if err := file.Sync(); err != nil {
		return "", fmt.Errorf("sync header: %w", err)
	}
	return unpublished, nil
}

// publicationError reports a failure after a segment file may have got its
// name. When it follows a segment that is still being written to, the log
// cannot go on: the new file records where that one ends (errBoundaryPublication).
func publicationError(predecessor *segmentBoundary, what string, err error) error {
	if predecessor != nil {
		return fmt.Errorf("%w: %s: %v", errBoundaryPublication, what, err)
	}
	return fmt.Errorf("%s: %w", what, err)
}

func newSegmentWithBoundary(dataDir string, firstOffset int64, isActive bool, cipher *SegmentCipher, segmentSize int64, predecessor *segmentBoundary) (*Segment, error) {
	filename := fmt.Sprintf("%020d.log", firstOffset)
	filePath := filepath.Join(dataDir, "segments", filename)

	// Create segments directory if it doesn't exist
	segmentsDir := filepath.Join(dataDir, "segments")
	if err := os.MkdirAll(segmentsDir, 0755); err != nil {
		return nil, fmt.Errorf("create segments dir: %w", err)
	}
	if _, err := os.Lstat(filePath); err == nil {
		return nil, fmt.Errorf("create segment file %s: %w", filename, os.ErrExist)
	} else if !os.IsNotExist(err) {
		return nil, fmt.Errorf("create segment file: %w", err)
	}

	preallocSize := segmentSize
	if preallocSize <= 0 {
		preallocSize = defaultSegmentPreallocSize
	}
	createdTS := time.Now().UnixMilli()
	unpublished, err := writeUnpublishedSegment(filePath, buildSegmentHeaderWithBoundary(firstOffset, createdTS, predecessor), preallocSize)
	if err != nil {
		return nil, err
	}

	// Create the index. The segment holds nothing yet: an index that is there
	// already belongs to a segment of that name that was deleted.
	indexFilename := fmt.Sprintf("%020d.index", firstOffset)
	if err := os.Remove(filepath.Join(dataDir, "index", indexFilename)); err != nil && !os.IsNotExist(err) {
		_ = os.Remove(unpublished)
		return nil, fmt.Errorf("remove index of a deleted segment: %w", err)
	}
	index, err := NewIndex(dataDir, firstOffset)
	if err != nil {
		_ = os.Remove(unpublished)
		return nil, fmt.Errorf("create index: %w", err)
	}

	if err := os.Rename(unpublished, filePath); err != nil {
		_ = index.Close()
		_ = os.Remove(unpublished)
		if _, statErr := os.Lstat(filePath); os.IsNotExist(statErr) {
			return nil, fmt.Errorf("publish segment file: %w", err)
		}
		return nil, publicationError(predecessor, "publish segment file", err)
	}
	if err := SyncDirectory(segmentsDir); err != nil {
		_ = index.Close()
		return nil, publicationError(predecessor, "sync segment directory", err)
	}

	// We intentionally avoid os.O_APPEND; on Windows O_APPEND can cause
	// SetEndOfFile to return ERROR_ACCESS_DENIED when the segment grows, and the
	// code already writes sequentially at the current offset, which begins
	// after the header.
	file, err := os.OpenFile(filePath, os.O_RDWR, 0644)
	if err != nil {
		_ = index.Close()
		return nil, publicationError(predecessor, "open segment file", err)
	}
	stat, err := file.Stat()
	if err == nil {
		_, err = file.Seek(64, io.SeekStart)
	}
	if err != nil {
		_ = index.Close()
		file.Close()
		return nil, publicationError(predecessor, "stat segment file", err)
	}
	dataEnd := int64(64)

	// Mmap the file for zero-copy reads and writes. Encrypted segments use the
	// buffered writer path instead because records are transformed before being
	// persisted, so reads must come from the file, not a stale mmap view.
	var mmapData []byte
	if stat.Size() > 0 && cipher == nil {
		mmapData, _ = mmapFile(file, stat.Size())
		// We ignore mmap errors and fall back to file reading (mmapData will be nil if error)
	}

	segment := &Segment{
		segmentFile:     file,
		reader:          file, // io.ReaderAt doesn't have buffered option
		mmapData:        mmapData,
		mmapWritePos:    dataEnd, // Start appending after existing data / header
		mmapSize:        stat.Size(),
		sizeBytes:       dataEnd,
		firstOffset:     firstOffset,
		nextOffset:      firstOffset,
		createdTS:       createdTS,
		dataDir:         dataDir,
		filename:        filename,
		indexFilename:   indexFilename,
		nextIndexOffset: 0,
		indexEntries:    0,
		index:           index,
		recordBuf:       make([]byte, 0, 4096), // Pre-allocate 4KB
		cipher:          cipher,
		predecessor:     predecessor,
	}
	segment.lastOffset.Store(-1) // no records yet; updated as events are appended
	segment.isActive.Store(isActive)

	return segment, nil
}

// OpenSegment opens an existing segment file, validates its header, scans
// records for metadata, and recovers from a corrupt tail if needed.
func OpenSegment(dataDir string, filename string, cipher *SegmentCipher) (*Segment, error) {
	filePath := filepath.Join(dataDir, "segments", filename)

	// Open the existing segment without os.O_APPEND. O_APPEND can cause
	// SetEndOfFile to fail with ERROR_ACCESS_DENIED on Windows when the file
	// is opened for pre-allocation, and replay/write paths manage the offset
	// explicitly.
	file, err := os.OpenFile(filePath, os.O_RDWR, 0644)
	if err != nil {
		return nil, fmt.Errorf("open segment file: %w", err)
	}

	// Get file info
	stat, err := file.Stat()
	if err != nil {
		file.Close()
		return nil, fmt.Errorf("stat file: %w", err)
	}

	// Parse offset from filename
	var firstOffset int64
	fmt.Sscanf(filename, "%020d.log", &firstOffset)

	// Open or create index
	index, err := NewIndex(dataDir, firstOffset)
	if err != nil {
		file.Close()
		return nil, fmt.Errorf("open index: %w", err)
	}

	// Skip pre-allocation when reopening an existing segment for replay. Only
	// the active segment needs room to grow, and WAL replay opens every segment
	// as read-only. This avoids the noisy Windows SetEndOfFile warning.

	// Try to mmap the file for zero-copy reads. Encrypted segments read from the
	// file because records are transformed on the write path, so the mmap view
	// would not contain the plaintext record layout.
	var mmapData []byte
	mmapSize := stat.Size()
	if stat.Size() > 0 && cipher == nil {
		mmapData, _ = mmapFile(file, stat.Size())
		// Fallback to file reading if mmap fails
	}

	segment := &Segment{
		segmentFile:    file,
		reader:         file,
		mmapData:       mmapData,
		mmapWritePos:   stat.Size(), // Start writing at end of existing data
		mmapSize:       mmapSize,
		firstOffset:    firstOffset,
		createdTS:      time.Now().UnixMilli(),
		sizeBytes:      stat.Size(),
		dataDir:        dataDir,
		filename:       filename,
		indexFilename:  fmt.Sprintf("%020d.index", firstOffset),
		index:          index,
		recordBuf:      make([]byte, 0, 4096),
		cipher:         cipher,
		validAfterTail: -1,
	}
	segment.isActive.Store(true) // Opened segments are active by default

	// Validate header before scanning records.
	if err := segment.readHeader(); err != nil {
		_ = segment.Close()
		return nil, fmt.Errorf("invalid segment header: %w", err)
	}

	// Scan segment to get metadata
	if err := segment.scan(); err != nil {
		_ = segment.Close()
		return nil, fmt.Errorf("scan segment: %w", err)
	}

	// Set nextOffset based on lastOffset found during scan
	segment.nextOffset = segment.lastOffset.Load() + 1
	// Resume sparse-index pacing from where the index left off instead of
	// writing dense per-event index entries until nextIndexOffset catches up.
	if segment.nextOffset > segment.firstOffset {
		segment.nextIndexOffset = segment.nextOffset - segment.firstOffset
		if segment.index != nil {
			if lastIdx := segment.index.lastEntryOffset(); lastIdx >= segment.firstOffset {
				if entry, found := segment.index.FindEntryByOffset(lastIdx); found {
					segment.lastIndexPos = entry.FilePosition
				}
			}
		}
	}

	// Free blocks a filesystem kept past the segment's end. Earlier versions
	// left about twice a segment's size there for every segment they kept,
	// and a restart did not return it; this does, at the next start.
	if err := releaseBeyondEnd(file); err != nil {
		log.Printf("[SEGMENT] Could not free the space reserved past the end of %s: %v", filename, err)
	}

	// Reconcile the mmap write cursor with the real data end discovered by scan.
	// The constructor set mmapWritePos to the on-disk size, which for a segment
	// with a preallocated tail is far past the last real record. If scan trimmed
	// the tail, truncateToPosition already reset this; set it explicitly to cover
	// the no-truncation path and any future scan changes. Without this, the first
	// append after reopen writes at the preallocated EOF, leaving a zero gap that
	// silently truncates all subsequent range reads (data-loss on every restart).
	if segment.mmapData != nil {
		segment.mmapWritePos = segment.sizeBytes
	}

	// Position the file handle at the end of the data so the buffered writer
	// (used for encrypted records) appends instead of overwriting.
	if _, err := file.Seek(segment.sizeBytes, io.SeekStart); err != nil {
		_ = segment.Close()
		return nil, fmt.Errorf("seek to end of data: %w", err)
	}

	return segment, nil
}

// readHeader validates the 64-byte segment header and returns an error if the
// magic number, version, or header CRC is invalid.
func (s *Segment) readHeader() error {
	if s.segmentFile == nil {
		return fmt.Errorf("segment file not open")
	}
	if _, err := s.segmentFile.Seek(0, io.SeekStart); err != nil {
		return fmt.Errorf("seek to header: %w", err)
	}
	header := make([]byte, 64)
	if _, err := io.ReadFull(s.segmentFile, header); err != nil {
		return fmt.Errorf("read header: %w", err)
	}
	if string(header[0:6]) != "CRNOS1" {
		return fmt.Errorf("bad header magic: %q", header[0:7])
	}
	if header[7] != SegmentHeaderVersion {
		return fmt.Errorf("unsupported segment version: %d (this build requires version %d; older WAL data is not migrated)", header[7], SegmentHeaderVersion)
	}
	stored := binary.BigEndian.Uint32(header[60:64])
	computed := crc32.ChecksumIEEE(header[0:60])
	if stored != computed {
		return fmt.Errorf("header CRC mismatch: stored=%08x computed=%08x", stored, computed)
	}
	if string(header[32:36]) == boundaryMagic {
		boundary := &segmentBoundary{
			first: int64(binary.BigEndian.Uint64(header[36:44])),
			last:  int64(binary.BigEndian.Uint64(header[44:52])),
			size:  int64(binary.BigEndian.Uint64(header[52:60])),
		}
		if boundary.first < 0 || boundary.last < boundary.first-1 || boundary.last >= s.firstOffset || boundary.size < 64 {
			return fmt.Errorf("invalid predecessor boundary in segment header")
		}
		s.predecessor = boundary
	}
	return nil
}

func buildSegmentHeaderWithBoundary(firstOffset, createdTS int64, predecessor *segmentBoundary) []byte {
	header := make([]byte, 64)

	// Magic number "CRNOS1" (7 bytes)
	copy(header[0:7], []byte("CRNOS1"))

	// Version (1 byte)
	header[7] = SegmentHeaderVersion

	// First offset (8 bytes)
	binary.BigEndian.PutUint64(header[8:16], uint64(firstOffset))

	// Created timestamp (8 bytes)
	binary.BigEndian.PutUint64(header[24:32], uint64(createdTS))

	if predecessor != nil {
		copy(header[32:36], boundaryMagic)
		binary.BigEndian.PutUint64(header[36:44], uint64(predecessor.first))
		binary.BigEndian.PutUint64(header[44:52], uint64(predecessor.last))
		binary.BigEndian.PutUint64(header[52:60], uint64(predecessor.size))
	}

	// CRC32 of header (4 bytes)
	crc := crc32.ChecksumIEEE(header[0:60])
	binary.BigEndian.PutUint32(header[60:64], crc)

	return header
}

// setPredecessor updates the successor's evidence during an explicit repair.
// Callers exclude checkpoint copies and appends. A torn
// header is rejected by its CRC.
func (s *Segment) setPredecessor(boundary *segmentBoundary) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.flushMu.Lock()
	defer s.flushMu.Unlock()
	header := make([]byte, 64)
	if _, err := s.segmentFile.ReadAt(header, 0); err != nil {
		return err
	}
	clear(header[32:60])
	if boundary != nil {
		copy(header[32:36], boundaryMagic)
		binary.BigEndian.PutUint64(header[36:44], uint64(boundary.first))
		binary.BigEndian.PutUint64(header[44:52], uint64(boundary.last))
		binary.BigEndian.PutUint64(header[52:60], uint64(boundary.size))
	}
	binary.BigEndian.PutUint32(header[60:64], crc32.ChecksumIEEE(header[:60]))
	if _, err := s.segmentFile.WriteAt(header, 0); err != nil {
		return err
	}
	if err := s.segmentFile.Sync(); err != nil {
		return err
	}
	s.predecessor = boundary
	return nil
}

// markBoundaryDamage compares the recovered prefix with a successor's durable
// record of the closed segment. Each successor must carry boundary evidence.
func markBoundaryDamage(segments []*Segment) error {
	for i := 1; i < len(segments); i++ {
		previous, boundary := segments[i-1], segments[i].predecessor
		if boundary == nil {
			return fmt.Errorf("%w: segment %s has no predecessor boundary", ErrLogDamaged, segments[i].GetFilename())
		}
		if boundary.first != previous.firstOffset {
			continue // A segment may have been intentionally removed by retention.
		}
		prevLast := previous.lastOffset.Load()
		if prevLast != boundary.last || previous.sizeBytes != boundary.size {
			previous.boundaryDamage = true
			previous.invalidTail = true
			previous.invalidAt = previous.sizeBytes
			previous.invalidWhy = fmt.Sprintf("a recovered boundary at offset %d and byte %d, but the next segment records offset %d and byte %d", prevLast, previous.sizeBytes, boundary.last, boundary.size)
		}
	}
	return nil
}

// Close closes segment and returns all accumulated close/sync errors.
func (s *Segment) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.flushMu.Lock()
	defer s.flushMu.Unlock()

	return s.closeLocked()
}

// Deactivate releases the write-side resources of a rotated (now inactive)
// segment — it flushes and syncs pending writes and unmaps the mmap — while
// KEEPING the read file handle and sparse index open so historical reads
// (Replay, follower catch-up, cross-region fetch) continue to work.
//
// Previously rotation called Close(), which shut the file handle; every read of
// a rotated segment then failed with os.ErrClosed. Reads use segmentFile.ReadAt
// (never the mmap), so dropping the mmap is safe. The segment remains fully
// readable until retention deletes it via Delete()/Close().
//
// The file is cut to the segment's size: what was preallocated and not used
// would otherwise stay allocated for as long as the segment is kept.
func (s *Segment) Deactivate() error { return s.deactivate(true) }

// deactivate does what Deactivate describes, and cuts the file only if trim is
// set: the caller must know that nothing after the segment's last record was
// ever a record.
func (s *Segment) deactivate(trim bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.flushMu.Lock()
	defer s.flushMu.Unlock()

	if s.closed {
		return nil
	}

	var errs []error

	// Flush any buffered (e.g. encrypted) records still in the writer. The
	// segment takes no more appends, so the buffer goes with them.
	if err := s.flushWriter(); err != nil {
		errs = append(errs, fmt.Errorf("flush writer: %w", err))
	} else {
		s.writer = nil
	}

	// Sync and unmap the mmap; reads do not depend on it.
	if s.mmapData != nil {
		if err := syncMmap(s.mmapData[:s.mmapWritePos]); err != nil {
			errs = append(errs, fmt.Errorf("sync mmap: %w", err))
		}
		if err := munmapFile(s.mmapData); err != nil {
			errs = append(errs, fmt.Errorf("unmap: %w", err))
		}
		s.mmapData = nil
	}

	// Persist the file so a reader opening it fresh sees all data.
	if err := s.segmentFile.Sync(); err != nil {
		errs = append(errs, fmt.Errorf("sync file: %w", err))
	}

	// The segment takes no more writes: free what it preallocated and did not
	// use, and what the filesystem reserved past its end (releaseBeyondEnd).
	// Cutting a file at its length does the latter too. It has to be unmapped
	// for this, which Windows insists on. Failing to only wastes space, and
	// an uncut file is what earlier versions left. After a failed write the
	// file is left as it is.
	if len(errs) == 0 {
		release := releaseBeyondEnd
		if trim {
			release = func(file *os.File) error { return file.Truncate(s.sizeBytes) }
		}
		if err := release(s.segmentFile); err != nil {
			log.Printf("[SEGMENT] Could not free the unused space of %s: %v", s.filename, err)
		}
	}

	// The index takes no more entries either: write out what it buffers and
	// drop the buffer.
	if s.index != nil {
		if err := s.index.releaseWriter(); err != nil {
			errs = append(errs, fmt.Errorf("flush index: %w", err))
		}
	}

	// Drop reusable serialization buffer now that the segment takes no appends.
	s.recordBuf = nil
	s.isActive.Store(false)
	// NOTE: segmentFile and index intentionally stay open for reads.
	return s.failedWriteLocked(errors.Join(errs...))
}

// closeLocked performs the actual close logic. Caller must hold s.mu.
func (s *Segment) closeLocked() error {
	if s.closed {
		return nil
	}
	s.closed = true
	s.recordBuf = nil

	var errs []error

	// Always flush the buffered writer first. Even when mmap is active, the
	// writer may contain data (e.g., encrypted records or headers written
	// before the mmap path was chosen) and must be persisted before unmapping.
	if err := s.flushWriter(); err != nil {
		errs = append(errs, fmt.Errorf("flush writer: %w", err))
	}

	// If using mmap, sync and unmap
	if s.mmapData != nil {
		if err := syncMmap(s.mmapData[:s.mmapWritePos]); err != nil {
			errs = append(errs, fmt.Errorf("sync mmap: %w", err))
		}
		if err := munmapFile(s.mmapData); err != nil {
			errs = append(errs, fmt.Errorf("unmap: %w", err))
		}
		s.mmapData = nil
	}

	if err := s.segmentFile.Sync(); err != nil {
		errs = append(errs, fmt.Errorf("sync file: %w", err))
	}

	if s.index != nil {
		if err := s.index.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close index: %w", err))
		}
	}
	if err := s.segmentFile.Close(); err != nil {
		errs = append(errs, fmt.Errorf("close segment file: %w", err))
	}
	return errors.Join(errs...)
}

// Delete permanently removes the segment and its index files from disk after
// closing open handles.
func (s *Segment) Delete() error {
	s.deleted.Store(true)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.flushMu.Lock()
	defer s.flushMu.Unlock()

	var errs []error

	// Close files first if not already closed.
	if err := s.closeLocked(); err != nil {
		errs = append(errs, fmt.Errorf("close segment before delete: %w", err))
	}

	// Delete segment file
	filePath := filepath.Join(s.dataDir, "segments", s.filename)
	if err := os.Remove(filePath); err != nil && !os.IsNotExist(err) {
		errs = append(errs, fmt.Errorf("delete segment file: %w", err))
	}

	// Delete index file
	indexFilePath := filepath.Join(s.dataDir, "index", s.indexFilename)
	if err := os.Remove(indexFilePath); err != nil && !os.IsNotExist(err) {
		errs = append(errs, fmt.Errorf("delete index file: %w", err))
	}

	return errors.Join(errs...)
}

// IsFull reports whether the segment's logical size is at or above maxSize bytes.
func (s *Segment) IsFull(maxSize int64) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.sizeBytes >= maxSize
}

// GetSize returns the logical segment size in bytes (header plus records).
func (s *Segment) GetSize() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.sizeBytes
}

// GetFilename returns the segment file name (e.g. "00000000000000000012.log").
func (s *Segment) GetFilename() string {
	return s.filename
}

// GetFirstOffset returns the first event offset stored in this segment.
func (s *Segment) GetFirstOffset() int64 {
	return s.firstOffset
}

// GetLastOffset returns the last event offset in this segment, or -1 if empty.
func (s *Segment) GetLastOffset() int64 {
	return s.lastOffset.Load()
}

// timeRange is the least and the greatest schedule timestamp (Unix ms) of a
// set of events.
type timeRange struct {
	min, max int64
	has      bool // false while the set is empty
}

// note widens the range to take in ts.
func (r *timeRange) note(ts int64) {
	if !r.has {
		r.min, r.max, r.has = ts, ts, true
		return
	}
	r.min, r.max = min(r.min, ts), max(r.max, ts)
}

// MayHoldTime reports whether the segment can hold an event scheduled in
// [startTS, endTS]. Events are not in time order in the log, so the first and
// the last event's times say nothing about the ones between them; this compares
// with the least and the greatest. A segment it says no for holds none.
func (s *Segment) MayHoldTime(startTS, endTS int64) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.times.has && s.times.min <= endTS && s.times.max >= startTS
}

// GetFirstTS returns the schedule timestamp of the first event (Unix ms), or 0.
func (s *Segment) GetFirstTS() int64 {
	return s.firstTS.Load()
}

// GetLastTS returns the schedule timestamp of the last event (Unix ms).
func (s *Segment) GetLastTS() int64 {
	return s.lastTS.Load()
}

// IsActive reports whether this segment still accepts appends.
func (s *Segment) IsActive() bool {
	return s.isActive.Load()
}
