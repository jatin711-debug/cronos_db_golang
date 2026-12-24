package delivery

import (
	"bufio"
	"bytes"
	"cmp"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

type dlqSegment struct {
	path string
	seq  int64
}

// A compacted segment is a complete replacement for everything before it.
// The marker and the records become visible in the same rename. Version 1
// segments have no marker. Both versions use the same record format.
const (
	dlqAppendVersion   = 1
	dlqSnapshotVersion = 2
	dlqMaxRecordSize   = 64 << 20
)

func dlqHeader(version byte, seq, size int64) []byte {
	header := make([]byte, dlqHeaderSize)
	copy(header, dlqMagic)
	header[7] = version
	if version == dlqSnapshotVersion {
		binary.BigEndian.PutUint64(header[8:16], uint64(seq))
		binary.BigEndian.PutUint64(header[16:24], uint64(size))
		binary.BigEndian.PutUint32(header[60:], crc32.ChecksumIEEE(header[:60]))
	}
	return header
}

// discoverSegments reads headers newest first. A superseded file may be
// locked, unreadable, or missing its matching tombstones after a crash.
func (sw *DLQSegmentWriter) discoverSegments() error {
	entries, err := os.ReadDir(sw.dataDir)
	if err != nil {
		return fmt.Errorf("read dlq dir: %w", err)
	}
	for _, entry := range entries {
		name, ok := strings.CutSuffix(entry.Name(), ".dlq")
		if entry.IsDir() || !ok {
			continue
		}
		seq, err := strconv.ParseInt(name, 10, 64)
		if err != nil || seq < 0 {
			return fmt.Errorf("invalid dlq segment name %q", entry.Name())
		}
		sw.segments = append(sw.segments, dlqSegment{filepath.Join(sw.dataDir, entry.Name()), seq})
	}
	slices.SortFunc(sw.segments, func(a, b dlqSegment) int { return cmp.Compare(a.seq, b.seq) })
	sw.seqNum = -1
	if len(sw.segments) != 0 {
		sw.seqNum = sw.segments[len(sw.segments)-1].seq
	}
	for i := len(sw.segments) - 1; i >= 0; i-- {
		seg := sw.segments[i]
		if i > 0 && sw.segments[i-1].seq == seg.seq {
			return fmt.Errorf("duplicate dlq segment number %d", seg.seq)
		}
		base, err := seg.isSnapshot()
		if err != nil {
			return fmt.Errorf("read dlq header %s: %w", filepath.Base(seg.path), err)
		}
		if base {
			sw.obsolete = sw.segments[:i:i]
			sw.segments = sw.segments[i:]
			break
		}
	}
	return nil
}

func (s dlqSegment) isSnapshot() (bool, error) {
	f, err := os.Open(s.path)
	if err != nil {
		return false, err
	}
	defer f.Close()
	var header [dlqHeaderSize]byte
	if _, err := io.ReadFull(f, header[:]); err != nil {
		return false, err
	}
	if string(header[:7]) != dlqMagic {
		return false, fmt.Errorf("invalid magic")
	}
	switch header[7] {
	case dlqAppendVersion:
		// Legacy append headers have no metadata. Do not mistake a
		// snapshot with a damaged version byte for an ordinary segment.
		if !bytes.Equal(header[:], dlqHeader(dlqAppendVersion, 0, 0)) {
			return false, fmt.Errorf("invalid dlq append header")
		}
		return false, nil
	case dlqSnapshotVersion:
		info, err := f.Stat()
		if err != nil {
			return false, err
		}
		// The active file may have grown since compaction, but the snapshot
		// itself was synced in full before publication.
		size := binary.BigEndian.Uint64(header[16:24])
		if crc32.ChecksumIEEE(header[:60]) != binary.BigEndian.Uint32(header[60:]) ||
			binary.BigEndian.Uint64(header[8:16]) != uint64(s.seq) ||
			size < dlqHeaderSize || size > uint64(info.Size()) {
			return false, fmt.Errorf("invalid or truncated dlq snapshot")
		}
		return true, nil
	default:
		return false, fmt.Errorf("unknown dlq segment version %d", header[7])
	}
}

// dlqVisitor is given a record and where it is in the journal.
type dlqVisitor func(at types.DeadLetterCursor, data []byte) (stop bool, err error)

// walk reads one record at a time. Recovery passes a damage report to salvage
// valid records around a bad one. Replication and compaction must fail instead
// of turning a partial read into an authoritative copy. The caller holds sw.mu.
func (sw *DLQSegmentWriter) walk(cursor types.DeadLetterCursor, damage *DLQDamage, visit dlqVisitor) (types.DeadLetterCursor, bool, error) {
	for _, seg := range sw.segments {
		if seg.seq < cursor.Segment {
			continue
		}
		pos := int64(dlqHeaderSize)
		if seg.seq == cursor.Segment {
			pos = max(pos, cursor.Position)
		}
		cursor = types.DeadLetterCursor{Segment: seg.seq, Position: pos}
		stop, err := seg.walk(&cursor.Position, damage, func(data []byte) (bool, error) { return visit(cursor, data) })
		if err != nil {
			return cursor, false, fmt.Errorf("read dlq segment %s at %d: %w", filepath.Base(seg.path), cursor.Position, err)
		}
		if stop {
			return cursor, false, nil
		}
	}
	return cursor, true, nil
}

func (s dlqSegment) walk(pos *int64, damage *DLQDamage, visit func([]byte) (bool, error)) (bool, error) {
	f, err := os.Open(s.path)
	if err != nil {
		return false, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return false, err
	}
	if *pos > info.Size() {
		return false, fmt.Errorf("segment truncated to %d bytes", info.Size())
	}
	if _, err := f.Seek(*pos, io.SeekStart); err != nil {
		return false, err
	}
	reader := bufio.NewReaderSize(f, 64<<10)
	var header [8]byte
	damaged := false
	for *pos < info.Size() {
		remaining := info.Size() - *pos
		n := int64(-1)
		if remaining >= 8 {
			if _, err := io.ReadFull(reader, header[:]); err != nil {
				return false, err
			}
			n = int64(binary.BigEndian.Uint32(header[:4])) - 4
		}
		if n < 0 || n > dlqMaxRecordSize || n > remaining-8 {
			if damage == nil {
				return false, fmt.Errorf("invalid dlq record length")
			}
			damage.UnreadableBytes += remaining
			damaged = true
			break
		}
		data := make([]byte, int(n))
		if _, err := io.ReadFull(reader, data); err != nil {
			return false, err
		}
		stored := binary.BigEndian.Uint32(header[4:])
		// Early writers counted four trailing zeroes in the length but
		// excluded them from the checksum.
		if crc32.ChecksumIEEE(data) != stored {
			if len(data) >= 4 && binary.BigEndian.Uint32(data[len(data)-4:]) == 0 && crc32.ChecksumIEEE(data[:len(data)-4]) == stored {
				data = data[:len(data)-4]
			} else if damage != nil {
				damage.CorruptRecords++
				damaged = true
				*pos += 8 + n
				continue
			} else {
				return false, fmt.Errorf("dlq checksum mismatch")
			}
		}
		stop, err := visit(data)
		if err != nil {
			return false, err
		}
		*pos += 8 + n
		if stop {
			return true, nil
		}
	}
	if damaged {
		damage.Files = append(damage.Files, filepath.Base(s.path))
	}
	return false, nil
}
