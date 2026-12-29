package delivery

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path/filepath"
	"sync"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"github.com/jatin711-debug/cronos_db_golang/pkg/utils"
)

const (
	dlqMagic       = "CRNDLQ1"
	dlqHeaderSize  = 64
	dlqSegmentSize = 64 * 1024 * 1024 // 64MB per segment
	// dlqCompactBufSize is the buffer a compaction writes the kept entries
	// through. Nothing else is buffered: an entry is written and synced as one
	// record, so a buffer between the two would only be memory held.
	dlqCompactBufSize = 1 << 20
)

// DLQSegmentWriter writes DLQ entries to append-only rotating segment files.
// Records are length-prefixed with CRC32; segments rotate at ~64MB.
type DLQSegmentWriter struct {
	mu         sync.Mutex
	dataDir    string
	activeFile *os.File
	size       int64        // current active segment size in bytes
	seqNum     int64        // active segment sequence number
	segments   []dlqSegment // the latest snapshot and subsequent appends
	obsolete   []dlqSegment // superseded files waiting for durable cleanup
	failure    error        // a failed write or sync must not be followed by more appends
}

// NewDLQSegmentWriter creates a writer under dataDir and opens the next segment.
func NewDLQSegmentWriter(dataDir string) (*DLQSegmentWriter, error) {
	if err := os.MkdirAll(dataDir, 0755); err != nil {
		return nil, fmt.Errorf("create dlq dir: %w", err)
	}

	sw := &DLQSegmentWriter{
		dataDir: dataDir,
	}

	if err := sw.discoverSegments(); err != nil {
		return nil, err
	}
	if err := sw.openActiveSegment(); err != nil {
		return nil, err
	}

	return sw, nil
}

// openActiveSegment starts a fresh file after a restart so an incomplete
// last record can't hide subsequent writes. Reuse an empty file on an idle
// partition, where no records have been written since the previous restart.
func (sw *DLQSegmentWriter) openActiveSegment() error {
	if len(sw.segments) > 0 {
		last := sw.segments[len(sw.segments)-1]
		info, err := os.Stat(last.path)
		if err != nil {
			return err
		}
		if info.Size() == dlqHeaderSize {
			// An empty snapshot may have been renamed just before the last
			// process stopped. Make its name durable before retrying cleanup.
			if err := utils.SyncDirectory(sw.dataDir); err != nil {
				return fmt.Errorf("sync dlq directory: %w", err)
			}
			return sw.openForAppend(last.path, dlqHeaderSize)
		}
	}
	return sw.newSegment()
}

func (sw *DLQSegmentWriter) openForAppend(path string, size int64) error {
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		return fmt.Errorf("open dlq segment: %w", err)
	}
	sw.activeFile, sw.size = f, size
	return nil
}

func (sw *DLQSegmentWriter) nextSegment() (dlqSegment, error) {
	if sw.seqNum == math.MaxInt64 {
		return dlqSegment{}, fmt.Errorf("dlq sequence number exhausted")
	}
	seq := sw.seqNum + 1
	path := filepath.Join(sw.dataDir, fmt.Sprintf("%020d.dlq", seq))
	if _, err := os.Lstat(path); err == nil {
		return dlqSegment{}, fmt.Errorf("dlq segment %d already exists", seq)
	} else if !os.IsNotExist(err) {
		return dlqSegment{}, err
	}
	return dlqSegment{path, seq}, nil
}

func (sw *DLQSegmentWriter) newSegment() error {
	seg, err := sw.nextSegment()
	if err != nil {
		return err
	}
	if err := utils.AtomicWriteFile(seg.path, dlqHeader(dlqAppendVersion, 0, 0), 0600); err != nil {
		return fmt.Errorf("create dlq segment: %w", err)
	}
	if err := utils.SyncDirectory(sw.dataDir); err != nil {
		return err
	}
	if err := utils.SyncDirectory(filepath.Dir(sw.dataDir)); err != nil {
		return err
	}
	if err := sw.openForAppend(seg.path, dlqHeaderSize); err != nil {
		return err
	}
	sw.segments = append(sw.segments, seg)
	sw.seqNum = seg.seq
	return nil
}

func (sw *DLQSegmentWriter) writable() error {
	if sw.failure != nil {
		return sw.failure
	}
	if sw.activeFile == nil {
		return os.ErrClosed
	}
	return nil
}

// WriteEntries appends records to the active segment and syncs them together.
// It returns where each of them is.
func (sw *DLQSegmentWriter) WriteEntries(records [][]byte) ([]types.DeadLetterCursor, error) {
	sw.mu.Lock()
	defer sw.mu.Unlock()

	if err := sw.writable(); err != nil {
		return nil, err
	}
	for _, data := range records {
		if len(data) > dlqMaxRecordSize {
			return nil, fmt.Errorf("dlq record too large: %d bytes", len(data))
		}
	}
	// Check rotation
	if sw.size > dlqSegmentSize {
		if err := sw.rotate(); err != nil {
			sw.failure = fmt.Errorf("rotate dlq segment: %w", err)
			return nil, sw.failure
		}
	}

	positions := make([]types.DeadLetterCursor, len(records))
	size := sw.size
	for i, data := range records {
		// Record format: [length:4][crc32:4][data:N]
		length := 4 + len(data) // Bytes after the length field: CRC plus payload.
		record := make([]byte, 4+length)
		binary.BigEndian.PutUint32(record[0:4], uint32(length))
		binary.BigEndian.PutUint32(record[4:8], crc32.ChecksumIEEE(data))
		copy(record[8:], data)
		if _, err := sw.activeFile.Write(record); err != nil {
			sw.failure = fmt.Errorf("write dlq entry: %w", err)
			return nil, sw.failure
		}
		positions[i] = types.DeadLetterCursor{Segment: sw.seqNum, Position: size}
		size += int64(len(record))
	}
	if err := sw.activeFile.Sync(); err != nil {
		sw.failure = fmt.Errorf("sync dlq entry: %w", err)
		return nil, sw.failure
	}
	sw.size = size
	return positions, nil
}

// rotate closes the current segment and opens a new one.
func (sw *DLQSegmentWriter) rotate() error {
	if err := sw.activeFile.Sync(); err != nil {
		return err
	}
	if err := sw.activeFile.Close(); err != nil {
		return err
	}
	sw.activeFile = nil
	return sw.newSegment()
}

// Close syncs and closes the active segment.
func (sw *DLQSegmentWriter) Close() error {
	sw.mu.Lock()
	defer sw.mu.Unlock()

	if sw.activeFile == nil {
		return nil
	}
	f := sw.activeFile
	sw.activeFile = nil
	return errors.Join(f.Sync(), f.Close())
}

// Checkpoint copies only the current journal, even if cleanup of superseded
// files is still pending. Writes wait so the copy holds whole records only.
func (sw *DLQSegmentWriter) Checkpoint(destDir string) error {
	sw.mu.Lock()
	defer sw.mu.Unlock()

	if err := os.MkdirAll(destDir, 0700); err != nil {
		return fmt.Errorf("create dlq checkpoint dir: %w", err)
	}
	for _, seg := range sw.segments {
		name := filepath.Base(seg.path)
		if err := copyDLQSegment(seg.path, filepath.Join(destDir, name)); err != nil {
			return fmt.Errorf("copy dlq segment %s: %w", name, err)
		}
	}
	return utils.SyncDirectory(destDir)
}

func copyDLQSegment(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	_, copyErr := io.Copy(out, in)
	if copyErr == nil {
		copyErr = out.Sync()
	}
	if closeErr := out.Close(); copyErr == nil {
		copyErr = closeErr
	}
	return copyErr
}

// DLQDamage is what a scan of the segment files could not read. The files are
// left as they are: recovery never rewrites them, so the evidence stays.
type DLQDamage struct {
	// CorruptRecords counts records whose checksum did not match. Each is
	// skipped; the records after it are still read.
	CorruptRecords int
	// UnreadableBytes counts the bytes after a record whose length makes no
	// sense, from which the next record cannot be found. At the end of the
	// file a crashed process was writing, that is a torn last record.
	UnreadableBytes int64
	// Files names the segment files with either kind of damage.
	Files []string
}

// Scan returns valid records from the current journal in sequence order.
func (sw *DLQSegmentWriter) Scan() ([][]byte, DLQDamage, error) {
	var results [][]byte
	damage, err := sw.scan(func(_ types.DeadLetterCursor, data []byte) error {
		results = append(results, data)
		return nil
	})
	return results, damage, err
}

func (sw *DLQSegmentWriter) scan(visit func(at types.DeadLetterCursor, data []byte) error) (DLQDamage, error) {
	sw.mu.Lock()
	defer sw.mu.Unlock()
	var damage DLQDamage
	_, _, err := sw.walk(types.DeadLetterCursor{}, &damage, func(at types.DeadLetterCursor, data []byte) (bool, error) {
		return false, visit(at, data)
	})
	return damage, err
}

// GetSegmentCount returns the number of segments in the current journal.
func (sw *DLQSegmentWriter) GetSegmentCount() int {
	sw.mu.Lock()
	defer sw.mu.Unlock()
	return len(sw.segments)
}

// Compact replaces the journal with the records selected by keep (all when
// nil). The snapshot is authoritative even if cleanup subsequently fails.
func (sw *DLQSegmentWriter) Compact(keep func(data []byte) bool) error {
	_, err := sw.compactChecked(func(_, _ types.DeadLetterCursor, data []byte) (bool, error) {
		return keep == nil || keep(data), nil
	})
	return err
}

// compactChecked reports whether the rename committed. Until then the old
// active file stays open and usable. After the rename no write may ever go
// to an older file, even when reopening or syncing the new one fails. keep is
// told where a record is and where it goes if it is kept.
func (sw *DLQSegmentWriter) compactChecked(keep func(from, to types.DeadLetterCursor, data []byte) (bool, error)) (bool, error) {
	sw.mu.Lock()
	defer sw.mu.Unlock()
	if err := sw.writable(); err != nil {
		return false, err
	}
	next, err := sw.nextSegment()
	if err != nil {
		return false, err
	}
	if err := sw.writeSnapshot(next, keep); err != nil {
		return false, err
	}

	sw.obsolete = append(sw.obsolete, sw.segments...)
	sw.segments = []dlqSegment{next}
	sw.seqNum = next.seq
	closeErr := sw.activeFile.Close()
	sw.activeFile = nil
	if err := utils.SyncDirectory(sw.dataDir); err != nil {
		sw.failure = fmt.Errorf("sync dlq snapshot directory: %w", err)
		return true, errors.Join(closeErr, sw.failure)
	}
	if err := sw.openForAppend(next.path, sw.size); err != nil {
		sw.failure = err
		return true, errors.Join(closeErr, err)
	}
	return true, errors.Join(closeErr, sw.cleanupLocked())
}

func (sw *DLQSegmentWriter) writeSnapshot(next dlqSegment, keep func(from, to types.DeadLetterCursor, data []byte) (bool, error)) error {
	tmp := next.path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0600)
	if err != nil {
		return fmt.Errorf("create dlq snapshot: %w", err)
	}
	defer func() {
		if f != nil {
			_ = f.Close()
			_ = os.Remove(tmp)
		}
	}()
	// Fill in the header once the snapshot size is known.
	if _, err := f.Seek(dlqHeaderSize, io.SeekStart); err != nil {
		return err
	}
	size := int64(dlqHeaderSize)
	w := bufio.NewWriterSize(f, dlqCompactBufSize)
	var header [8]byte
	_, _, err = sw.walk(types.DeadLetterCursor{}, nil, func(from types.DeadLetterCursor, data []byte) (bool, error) {
		ok, err := keep(from, types.DeadLetterCursor{Segment: next.seq, Position: size}, data)
		if err != nil || !ok {
			return false, err
		}
		binary.BigEndian.PutUint32(header[:4], uint32(4+len(data)))
		binary.BigEndian.PutUint32(header[4:], crc32.ChecksumIEEE(data))
		if _, err := w.Write(header[:]); err != nil {
			return false, err
		}
		if _, err := w.Write(data); err != nil {
			return false, err
		}
		size += int64(len(header) + len(data))
		return false, nil
	})
	if err != nil {
		return err
	}
	if err := w.Flush(); err != nil {
		return fmt.Errorf("flush dlq snapshot: %w", err)
	}
	if _, err := f.WriteAt(dlqHeader(dlqSnapshotVersion, next.seq, size), 0); err != nil {
		return fmt.Errorf("write dlq snapshot header: %w", err)
	}
	if err := f.Sync(); err != nil {
		return fmt.Errorf("sync dlq snapshot: %w", err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("close dlq snapshot: %w", err)
	}
	if err := os.Rename(tmp, next.path); err != nil {
		return fmt.Errorf("publish dlq snapshot: %w", err)
	}
	f = nil
	sw.size = size
	return nil
}

func (sw *DLQSegmentWriter) hasObsolete() bool {
	sw.mu.Lock()
	defer sw.mu.Unlock()
	return len(sw.obsolete) > 0
}

func (sw *DLQSegmentWriter) retryCleanup() error {
	sw.mu.Lock()
	defer sw.mu.Unlock()
	if err := sw.writable(); err != nil {
		return err
	}
	if len(sw.obsolete) == 0 {
		return nil
	}
	return sw.cleanupLocked()
}

// cleanupLocked can retry a failed unlink without rewriting live records.
// Remove oldest first and stop on error, preserving later tombstones for
// older binaries that don't understand snapshot headers.
func (sw *DLQSegmentWriter) cleanupLocked() error {
	for _, seg := range sw.obsolete {
		if err := os.Remove(seg.path); err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("remove superseded dlq segment %s: %w", filepath.Base(seg.path), err)
		}
	}
	// Keep the retry pending until the removals are durable as well.
	if err := utils.SyncDirectory(sw.dataDir); err != nil {
		return fmt.Errorf("sync dlq cleanup: %w", err)
	}
	clear(sw.obsolete)
	sw.obsolete = nil
	return nil
}
