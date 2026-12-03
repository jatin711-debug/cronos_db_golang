package delivery

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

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
	size       int64 // current active segment size in bytes
	seqNum     int64 // active segment sequence number
}

// NewDLQSegmentWriter creates a writer under dataDir and opens the next segment.
func NewDLQSegmentWriter(dataDir string) (*DLQSegmentWriter, error) {
	if err := os.MkdirAll(dataDir, 0755); err != nil {
		return nil, fmt.Errorf("create dlq dir: %w", err)
	}

	sw := &DLQSegmentWriter{
		dataDir: dataDir,
	}

	if err := sw.openActiveSegment(); err != nil {
		return nil, err
	}

	return sw, nil
}

// openActiveSegment opens or creates the active segment file.
func (sw *DLQSegmentWriter) openActiveSegment() error {
	// Find the highest sequence number
	entries, err := os.ReadDir(sw.dataDir)
	if err != nil {
		return fmt.Errorf("read dlq dir: %w", err)
	}

	var maxSeq int64 = -1
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".dlq") {
			continue
		}
		seqStr := strings.TrimSuffix(entry.Name(), ".dlq")
		if seq, err := strconv.ParseInt(seqStr, 10, 64); err == nil && seq > maxSeq {
			maxSeq = seq
		}
	}

	sw.seqNum = maxSeq + 1
	filename := filepath.Join(sw.dataDir, fmt.Sprintf("%020d.dlq", sw.seqNum))

	file, err := os.OpenFile(filename, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		return fmt.Errorf("open dlq segment: %w", err)
	}

	// Write header if new file
	info, err := file.Stat()
	if err != nil {
		file.Close()
		return fmt.Errorf("stat dlq segment: %w", err)
	}

	if info.Size() == 0 {
		if err := sw.writeHeader(file); err != nil {
			file.Close()
			return fmt.Errorf("write dlq header: %w", err)
		}
	}

	sw.activeFile = file
	sw.size = info.Size()
	if sw.size == 0 {
		sw.size = dlqHeaderSize
	}
	if err := utils.SyncDirectory(sw.dataDir); err != nil {
		file.Close()
		return err
	}
	if err := utils.SyncDirectory(filepath.Dir(sw.dataDir)); err != nil {
		file.Close()
		return err
	}
	return nil
}

// writeHeader writes the 64-byte segment header.
func (sw *DLQSegmentWriter) writeHeader(file *os.File) error {
	header := make([]byte, dlqHeaderSize)
	copy(header[0:7], dlqMagic)
	header[7] = 1 // version
	// Bytes 8-63 reserved, zero-filled
	// CRC32 of header at bytes 60-63 (but we'll skip for simplicity)
	if _, err := file.Write(header); err != nil {
		return err
	}
	return file.Sync()
}

// WriteEntry appends a DLQ entry to the active segment.
func (sw *DLQSegmentWriter) WriteEntry(data []byte) error {
	sw.mu.Lock()
	defer sw.mu.Unlock()

	// Check rotation
	if sw.size > dlqSegmentSize {
		if err := sw.rotate(); err != nil {
			return fmt.Errorf("rotate dlq segment: %w", err)
		}
	}

	// Record format: [length:4][crc32:4][data:N]
	length := 4 + len(data) // Bytes after the length field: CRC plus payload.
	record := make([]byte, 4+length)
	binary.BigEndian.PutUint32(record[0:4], uint32(length))
	binary.BigEndian.PutUint32(record[4:8], crc32.ChecksumIEEE(data))
	copy(record[8:], data)

	if _, err := sw.activeFile.Write(record); err != nil {
		return fmt.Errorf("write dlq entry: %w", err)
	}
	if err := sw.activeFile.Sync(); err != nil {
		return fmt.Errorf("sync dlq entry: %w", err)
	}

	sw.size += int64(len(record))
	return nil
}

// rotate closes the current segment and opens a new one.
func (sw *DLQSegmentWriter) rotate() error {
	if err := sw.activeFile.Sync(); err != nil {
		return err
	}
	if err := sw.activeFile.Close(); err != nil {
		return err
	}
	return sw.openActiveSegment()
}

// Close syncs and closes the active segment.
func (sw *DLQSegmentWriter) Close() error {
	sw.mu.Lock()
	defer sw.mu.Unlock()

	if sw.activeFile != nil {
		if err := sw.activeFile.Sync(); err != nil {
			return err
		}
		return sw.activeFile.Close()
	}
	return nil
}

// Checkpoint copies every segment file into destDir. Writes wait until the
// copy is done, so the copy holds whole records only.
func (sw *DLQSegmentWriter) Checkpoint(destDir string) error {
	sw.mu.Lock()
	defer sw.mu.Unlock()

	if err := os.MkdirAll(destDir, 0700); err != nil {
		return fmt.Errorf("create dlq checkpoint dir: %w", err)
	}
	entries, err := os.ReadDir(sw.dataDir)
	if err != nil {
		return fmt.Errorf("read dlq dir: %w", err)
	}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".dlq") {
			continue
		}
		if err := copyDLQSegment(filepath.Join(sw.dataDir, entry.Name()), filepath.Join(destDir, entry.Name())); err != nil {
			return fmt.Errorf("copy dlq segment %s: %w", entry.Name(), err)
		}
	}
	return nil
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

// Scan reads all valid entries from all segment files in the DLQ directory.
func (sw *DLQSegmentWriter) Scan() ([][]byte, DLQDamage, error) {
	// An entry is in its file when WriteEntry returns, so there is nothing to
	// flush first. The lock keeps a record that is being written out of the scan.
	sw.mu.Lock()
	defer sw.mu.Unlock()

	return scanEntries(sw.dataDir)
}

// scanEntries reads all valid entries from DLQ segment files (lock-free). A
// file that cannot be read at all is an error, not a file to skip: silently
// leaving it out would lose every entry in it.
func scanEntries(dataDir string) ([][]byte, DLQDamage, error) {
	var damage DLQDamage
	entries, err := os.ReadDir(dataDir)
	if err != nil {
		return nil, damage, fmt.Errorf("read dlq dir: %w", err)
	}

	var results [][]byte
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".dlq") {
			continue
		}

		path := filepath.Join(dataDir, entry.Name())
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, damage, fmt.Errorf("read dlq segment %s: %w", entry.Name(), err)
		}

		// Skip header
		if len(data) < dlqHeaderSize {
			continue
		}
		offset := dlqHeaderSize
		damaged := false

		for offset < len(data) {
			length := -1
			if offset+4 <= len(data) {
				length = int(binary.BigEndian.Uint32(data[offset : offset+4]))
			}
			if length < 4 || length > len(data)-offset-4 {
				damage.UnreadableBytes += int64(len(data) - offset)
				damaged = true
				break
			}

			storedCRC := binary.BigEndian.Uint32(data[offset+4 : offset+8])
			entryData := data[offset+8 : offset+4+length]
			// Version 1 writers included four zero padding bytes in length but
			// not in the CRC. Recover those records without accepting bad CRCs.
			if len(entryData) >= 4 && string(entryData[len(entryData)-4:]) == "\x00\x00\x00\x00" && crc32.ChecksumIEEE(entryData[:len(entryData)-4]) == storedCRC {
				entryData = entryData[:len(entryData)-4]
			}
			if crc32.ChecksumIEEE(entryData) == storedCRC {
				results = append(results, entryData)
			} else {
				damage.CorruptRecords++
				damaged = true
			}

			offset += 4 + length
		}
		if damaged {
			damage.Files = append(damage.Files, entry.Name())
		}
	}

	return results, damage, nil
}

// GetSegmentCount returns the number of segment files.
func (sw *DLQSegmentWriter) GetSegmentCount() int {
	entries, err := os.ReadDir(sw.dataDir)
	if err != nil {
		return 0
	}
	count := 0
	for _, entry := range entries {
		if !entry.IsDir() && strings.HasSuffix(entry.Name(), ".dlq") {
			count++
		}
	}
	return count
}

// Compact crash-safely rewrites all segments into a single new segment with a
// strictly higher sequence number, keeping only records for which keep returns
// true (or all records if keep is nil). Old segments are deleted only after the
// compacted segment is synced and renamed into place.
func (sw *DLQSegmentWriter) Compact(keep func(data []byte) bool) error {
	if keep == nil {
		return sw.compactChecked(nil)
	}
	return sw.compactChecked(func(data []byte) (bool, error) {
		return keep(data), nil
	})
}

func (sw *DLQSegmentWriter) compactChecked(keep func(data []byte) (bool, error)) error {
	sw.mu.Lock()
	defer sw.mu.Unlock()

	if sw.activeFile != nil {
		if err := sw.activeFile.Sync(); err != nil {
			return fmt.Errorf("sync active dlq before compact: %w", err)
		}
		if err := sw.activeFile.Close(); err != nil {
			return fmt.Errorf("close active dlq before compact: %w", err)
		}
		sw.activeFile = nil
	}

	// Remember existing segment files so only superseded files are removed
	// after the new compacted segment is durably in place.
	dirEntries, err := os.ReadDir(sw.dataDir)
	if err != nil {
		_ = sw.openActiveSegment()
		return fmt.Errorf("read dlq dir: %w", err)
	}
	var oldFiles []string
	var maxSeq int64 = sw.seqNum
	for _, entry := range dirEntries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".dlq") {
			continue
		}
		oldFiles = append(oldFiles, entry.Name())
		seqStr := strings.TrimSuffix(entry.Name(), ".dlq")
		if seq, parseErr := strconv.ParseInt(seqStr, 10, 64); parseErr == nil && seq > maxSeq {
			maxSeq = seq
		}
	}

	// Read all entries (lock-free — we already hold sw.mu).
	allData, _, err := scanEntries(sw.dataDir)
	if err != nil {
		_ = sw.openActiveSegment()
		return err
	}

	nextSeq := maxSeq + 1
	finalName := fmt.Sprintf("%020d.dlq", nextSeq)
	finalPath := filepath.Join(sw.dataDir, finalName)
	tmpPath := finalPath + ".tmp"

	tmpFile, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0600)
	if err != nil {
		_ = sw.openActiveSegment()
		return fmt.Errorf("create compacted dlq temp file: %w", err)
	}

	cleanupTmp := func(cause error) error {
		_ = tmpFile.Close()
		_ = os.Remove(tmpPath)
		_ = sw.openActiveSegment()
		return cause
	}

	if err := sw.writeHeader(tmpFile); err != nil {
		return cleanupTmp(fmt.Errorf("write compacted dlq header: %w", err))
	}

	newSize := int64(dlqHeaderSize)
	writer := bufio.NewWriterSize(tmpFile, dlqCompactBufSize)
	for _, data := range allData {
		if keep != nil {
			ok, keepErr := keep(data)
			if keepErr != nil {
				return cleanupTmp(keepErr)
			}
			if !ok {
				continue
			}
		}
		length := 4 + len(data)
		record := make([]byte, 4+length)
		binary.BigEndian.PutUint32(record[0:4], uint32(length))
		binary.BigEndian.PutUint32(record[4:8], crc32.ChecksumIEEE(data))
		copy(record[8:], data)
		if _, err := writer.Write(record); err != nil {
			return cleanupTmp(fmt.Errorf("write compacted dlq record: %w", err))
		}
		newSize += int64(len(record))
	}

	if err := writer.Flush(); err != nil {
		return cleanupTmp(fmt.Errorf("flush compacted dlq: %w", err))
	}
	if err := tmpFile.Sync(); err != nil {
		return cleanupTmp(fmt.Errorf("sync compacted dlq: %w", err))
	}
	if err := tmpFile.Close(); err != nil {
		_ = os.Remove(tmpPath)
		_ = sw.openActiveSegment()
		return fmt.Errorf("close compacted dlq temp file: %w", err)
	}

	if err := os.Rename(tmpPath, finalPath); err != nil {
		_ = os.Remove(tmpPath)
		_ = sw.openActiveSegment()
		return fmt.Errorf("rename compacted dlq: %w", err)
	}
	if err := utils.SyncDirectory(sw.dataDir); err != nil {
		_ = sw.openActiveSegment()
		return fmt.Errorf("sync dlq dir after rename: %w", err)
	}

	active, err := os.OpenFile(finalPath, os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		_ = sw.openActiveSegment()
		return fmt.Errorf("reopen compacted dlq: %w", err)
	}
	sw.activeFile = active
	sw.seqNum = nextSeq
	sw.size = newSize

	for _, name := range oldFiles {
		if name == finalName {
			continue
		}
		_ = os.Remove(filepath.Join(sw.dataDir, name))
	}
	_ = utils.SyncDirectory(sw.dataDir)
	return nil
}
