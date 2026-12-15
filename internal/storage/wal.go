// Package storage implements durable segmented write-ahead logging (WAL) for
// CronosDB partitions. It provides mmap-backed segment files, sparse indexes,
// optional AES-256-GCM at-rest encryption, incremental backups, and coalesced
// fsync across many partitions.
package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/internal/metrics"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// FsyncMode controls when the WAL performs fsync.
// Using an int enum instead of string comparison eliminates per-write overhead.
type FsyncMode int

const (
	// FsyncPeriodic syncs in the background flush loop (or FsyncCoalescer).
	FsyncPeriodic FsyncMode = iota
	// FsyncEveryEvent syncs after every write (safest, slowest).
	FsyncEveryEvent
	// FsyncBatch syncs after each append request via group-commit coalescing.
	FsyncBatch
)

// ParseFsyncMode converts a config string to FsyncMode.
// Accepted values: "every_event", "batch"; any other value maps to FsyncPeriodic.
func ParseFsyncMode(s string) FsyncMode {
	switch s {
	case "every_event":
		return FsyncEveryEvent
	case "batch":
		return FsyncBatch
	default:
		return FsyncPeriodic
	}
}

// walFlushErrorsTotal tracks flush/sync failures in the WAL background loop.
var walFlushErrorsTotal = promauto.NewCounterVec(
	prometheus.CounterOpts{
		Name: "cronos_wal_flush_errors_total",
		Help: "Total number of WAL background flush/sync errors per partition",
	},
	[]string{"partition"},
)

// walFailed is 1 for a partition whose log failed and takes no more writes.
var walFailed = promauto.NewGaugeVec(
	prometheus.GaugeOpts{
		Name: "cronos_wal_failed",
		Help: "1 when a partition's WAL stopped taking writes after a write to disk failed",
	},
	[]string{"partition"},
)

// walRotationErrorsTotal counts failures to start a new segment.
var walRotationErrorsTotal = promauto.NewCounterVec(
	prometheus.CounterOpts{
		Name: "cronos_wal_rotation_errors_total",
		Help: "Total number of failures to start a new WAL segment; the full segment takes the next append, which tries again",
	},
	[]string{"partition"},
)

// WAL is a segmented write-ahead log for a single partition.
// Offsets are reserved atomically, then written in strict order via an append
// sequencer so concurrent producers never interleave records on disk.
type WAL struct {
	mu             sync.RWMutex
	dataDir        string // root directory for segments/ and index/
	partitionID    int32  // owning partition ID
	partitionLabel string // cached string form of partitionID for metrics
	segments       []*Segment
	activeSegment  *Segment
	nextOffset     atomic.Int64 // next offset to assign; reserved outside w.mu
	highWatermark  int64        // highest durable offset written (inclusive)
	appendSeq      atomic.Int64 // next offset that must be appended (in-order writes)
	appendSeqMu    sync.Mutex
	appendSeqCond  *sync.Cond
	config         *WALConfig
	fsyncMode      FsyncMode   // parsed once at init; avoids per-write string cmp
	dirty          atomic.Bool // set on write, cleared on flush
	flushErrors    atomic.Int64
	quit           chan struct{}
	quitOnce       sync.Once
	wg             sync.WaitGroup
	cipher         *SegmentCipher  // optional at-rest encryption; nil = plaintext
	currentTerm    int64           // Raft term stamped on newly produced records
	coalescer      *FsyncCoalescer // optional global fsync coalescer

	// terms holds, as runs, the term of every entry from termsFrom through
	// termsTo, entries appended since the log was opened (see wal_terms.go).
	// Guarded by mu.
	terms              []termRun
	termsFrom, termsTo int64

	// Group-commit coordinator for FsyncBatch mode: writers that finish
	// appending while a sync is in flight share the next one. See groupCommitSync.
	gcMu      sync.Mutex
	gcCurrent *groupSync // sync in flight, nil when idle
	gcNext    *groupSync // sync that starts when gcCurrent finishes

	// deferred holds, in offset order, the appends whose sync their caller
	// waits for after the append has returned (AppendBatchDeferred), until
	// that sync has succeeded. See DurableThrough. deferMu is taken after mu.
	deferMu  sync.Mutex
	deferred []*deferredAppend

	// checkpointMu is held while Checkpoint copies files, and by everything
	// that deletes segment files or cuts them short. It is taken before mu.
	checkpointMu sync.Mutex
	// afterCheckpointCut, when set by a test, runs once Checkpoint has released
	// the WAL lock and before it copies anything.
	afterCheckpointCut func()

	// failure holds the first write or sync of the log that failed. From then
	// on the log takes no more appends (see fail).
	failure atomic.Pointer[error]
	// rotateErrorLogged is when a failure to start a new segment was last
	// logged. Guarded by mu.
	rotateErrorLogged time.Time
}

// ErrLogFailed is wrapped by the errors of a log that stopped taking appends
// because a write or sync of it failed.
//
// After such a failure what the disk holds is not known: a failed fsync may
// have dropped the pages it did not write, so a later fsync that succeeds says
// nothing about them, and a failed write may have left part of a record. The
// log therefore takes no more appends, and is not trusted again until it is
// reopened, which reads what the disk holds. The server stops when a log fails
// (see LogFailed), so that it is restarted and other replicas take over.
var ErrLogFailed = errors.New("log stopped taking writes after a write to disk failed")

// AppendedError is returned by an append whose events are in the log, at the
// offsets the append gave them, although something after writing them failed.
type AppendedError struct {
	Err error
}

func (e *AppendedError) Error() string { return e.Err.Error() }
func (e *AppendedError) Unwrap() error { return e.Err }

// EventsAppended reports whether err, returned by an append, means that the
// append's events are in the log. Any other append error means they are not,
// or that the log failed and no longer takes appends, so that only reopening it
// can say.
func EventsAppended(err error) bool {
	var appended *AppendedError
	return errors.As(err, &appended)
}

var (
	logFailedOnce sync.Once
	logFailed     = make(chan struct{})
)

// LogFailed returns a channel that is closed once any log in the process has
// failed and stopped taking appends.
func LogFailed() <-chan struct{} { return logFailed }

// fail records err as the failure of the log, unless it has one already, and
// returns the error appends get from now on.
func (w *WAL) fail(err error) error {
	if w.failure.CompareAndSwap(nil, &err) {
		walFailed.WithLabelValues(w.partitionLabel).Set(1)
		log.Printf("[WAL-%d] ERROR: the log takes no more writes, because a write to disk failed: %v", w.partitionID, err)
		logFailedOnce.Do(func() { close(logFailed) })
	}
	return w.Failure()
}

// Fail stops the log taking appends, as a failed write to disk does, and
// returns the error appends get from then on. err says why.
func (w *WAL) Fail(err error) error {
	return w.fail(err)
}

// Failure returns an error wrapping ErrLogFailed once the log has failed, and
// nil before.
func (w *WAL) Failure() error {
	if p := w.failure.Load(); p != nil {
		return fmt.Errorf("partition %d: %w: %v", w.partitionID, ErrLogFailed, *p)
	}
	return nil
}

// groupSync is one flush+fsync shared by a group of writers. The writer that
// created it runs it; the others wait on done and read err.
type groupSync struct {
	seg  *Segment
	done chan struct{}
	err  error
}

// WALConfig configures segment sizing, sparse indexing, and durability mode.
type WALConfig struct {
	// SegmentSizeBytes is the target maximum size of each segment file in bytes.
	// Segments rotate when they reach this size. Zero uses a library default.
	SegmentSizeBytes int64
	// IndexInterval is the sparse-index period in number of events
	// (one index entry every IndexInterval events).
	IndexInterval int64
	// FsyncMode is the raw string durability mode ("periodic", "every_event",
	// "batch"), parsed to FsyncMode at WAL construction.
	FsyncMode string
	// FlushIntervalMS is the background buffer-flush interval in milliseconds.
	// Used by the per-WAL flush loop or the shared FsyncCoalescer. Zero disables
	// periodic flush when no coalescer is provided.
	FlushIntervalMS int32
}

// NewWAL creates a new WAL using a per-WAL background flush loop.
// For production use with many partitions, prefer NewWALWithCoalescer.
func NewWAL(dataDir string, partitionID int32, config *WALConfig, cipher *SegmentCipher) (*WAL, error) {
	return newWAL(dataDir, partitionID, config, cipher, nil)
}

// NewWALWithCoalescer creates a new WAL that relies on the provided global
// FsyncCoalescer for periodic buffer flush and fsync instead of spawning its own
// background goroutine.
func NewWALWithCoalescer(dataDir string, partitionID int32, config *WALConfig, cipher *SegmentCipher, coalescer *FsyncCoalescer) (*WAL, error) {
	return newWAL(dataDir, partitionID, config, cipher, coalescer)
}

func newWAL(dataDir string, partitionID int32, config *WALConfig, cipher *SegmentCipher, coalescer *FsyncCoalescer) (*WAL, error) {
	if err := os.MkdirAll(dataDir, 0755); err != nil {
		return nil, fmt.Errorf("create data dir: %w", err)
	}

	wal := &WAL{
		dataDir:        dataDir,
		partitionID:    partitionID,
		partitionLabel: strconv.FormatInt(int64(partitionID), 10),
		segments:       make([]*Segment, 0),
		highWatermark:  0,
		config:         config,
		fsyncMode:      ParseFsyncMode(config.FsyncMode),
		quit:           make(chan struct{}),
		cipher:         cipher,
		coalescer:      coalescer,
		termsTo:        -1,
	}
	wal.appendSeqCond = sync.NewCond(&wal.appendSeqMu)

	if err := RecoverSnapshot(dataDir); err != nil {
		return nil, fmt.Errorf("recover snapshot install: %w", err)
	}
	// Load existing segments
	if err := wal.loadSegments(); err != nil {
		for _, seg := range wal.segments {
			_ = seg.Close()
		}
		return nil, fmt.Errorf("load segments: %w", err)
	}

	// Open or create active segment
	if err := wal.openActiveSegment(); err != nil {
		return nil, fmt.Errorf("open active segment: %w", err)
	}

	// The append sequencer must start at the same value as the reservation
	// counter so that local appends append segments in strict offset order.
	wal.appendSeq.Store(wal.nextOffset.Load())

	if coalescer != nil {
		coalescer.Register(wal)
	} else if config.FlushIntervalMS > 0 {
		// Start periodic background flush only if no coalescer is provided.
		wal.wg.Add(1)
		go wal.periodicFlushLoop()
	}

	return wal, nil
}

// SetCurrentTerm sets the Raft term used for new records. The replication layer
// calls this whenever a partition becomes leader or appends entries under a
// leader's term.
func (w *WAL) SetCurrentTerm(term int64) {
	atomic.StoreInt64(&w.currentTerm, term)
}

// GetCurrentTerm returns the term used for new records.
func (w *WAL) GetCurrentTerm() int64 {
	return atomic.LoadInt64(&w.currentTerm)
}

// SnapshotCipher encrypts recovery pages alongside this WAL's checkpoint.
func (w *WAL) SnapshotCipher() *SegmentCipher { return w.cipher }

// loadSegments loads existing segments and verifies their integrity on startup.
func (w *WAL) loadSegments() error {
	// The log is read from disk again: whatever was remembered about it may
	// no longer be so.
	w.resetTermsLocked()
	segmentsDir := filepath.Join(w.dataDir, "segments")
	if _, err := os.Stat(segmentsDir); os.IsNotExist(err) {
		// No segments exist, start fresh
		return nil
	}

	entries, err := os.ReadDir(segmentsDir)
	if err != nil {
		return fmt.Errorf("read segments dir: %w", err)
	}

	segmentFiles := make([]string, 0)
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		if filepath.Ext(entry.Name()) == ".log" {
			segmentFiles = append(segmentFiles, entry.Name())
		}
	}

	// Sort by offset
	sort.Strings(segmentFiles)

	// Opening a segment reads every record in it, one at a time, and checks
	// its CRC (Segment.scan); where they stop reading is judged below. They
	// used to be read once more here, the whole segment into memory at once,
	// which took as much memory as the largest segment to start a node.
	for _, filename := range segmentFiles {
		segment, err := OpenSegment(w.dataDir, filename, w.cipher)
		if err != nil {
			return fmt.Errorf("open existing segment %s: %w", filename, err)
		}
		w.segments = append(w.segments, segment)
	}
	if err := markBoundaryDamage(w.segments); err != nil {
		return err
	}
	if err := w.judgeInvalidTails(); err != nil {
		return err
	}
	for i, segment := range w.segments {
		w.nextOffset.Store(segment.GetLastOffset() + 1)
		w.highWatermark = segment.GetLastOffset()
		// Only the final segment can accept appends; deactivate historical
		// segments immediately so reopened/snapshot-installed plaintext logs
		// do not keep MAP_SHARED mmaps and active write state pinned in RSS.
		if i < len(w.segments)-1 {
			if err := segment.Deactivate(); err != nil {
				return fmt.Errorf("deactivate historical segment %s: %w", segment.GetFilename(), err)
			}
		}
	}

	if len(w.segments) > 0 {
		log.Printf("[WAL-%d] Loaded %d segments, nextOffset=%d", w.partitionID, len(w.segments), w.nextOffset.Load())
	}

	return nil
}

// ErrLogDamaged is returned when a log holds bytes that are not valid records
// in a place where an interrupted write cannot have left them.
var ErrLogDamaged = errors.New("log is damaged")

// judgeInvalidTails decides what the bytes that are not valid records mean,
// for every segment that has some after its last valid record.
//
// At the end of the log they are what a crash leaves behind: the last write
// had not finished. The log ends before them, as it did for everyone who was
// told so; with a synced fsync mode nothing that was acknowledged lies there.
// The end of the log is the last segment that holds records. A segment
// created by a rotation just before the crash may follow it, empty, and is
// removed if the log now ends earlier than that segment begins.
//
// Anywhere before that they are damage. Segments are closed complete, so
// valid records were there once, and later segments hold what was written
// after them. Taking such bytes for the end of the segment, as opening a
// segment does, would drop the events behind them without a word and leave
// the log with a hole. The log refuses to open instead.
func (w *WAL) judgeInvalidTails() error {
	end := -1 // index of the last segment that holds records
	for i, segment := range w.segments {
		if segment.GetLastOffset() >= segment.GetFirstOffset() {
			end = i
		}
	}
	for i, segment := range w.segments {
		invalid, position, found := segment.InvalidTail()
		if !invalid {
			continue
		}
		if segment.boundaryDamage {
			return fmt.Errorf("%w: segment %s holds %s at byte %d; the next segment begins at offset %d. Restore from a backup or repair the replica from its leader; 'cronos-admin check-log --repair' discards the segment's remaining records", ErrLogDamaged, segment.GetFilename(), found, position, w.segments[i+1].GetFirstOffset())
		}
		if segment.validAfterTail >= 0 {
			return fmt.Errorf("%w: segment %s holds %s at byte %d, after offset %d; a valid indexed record at offset %d follows. Restore from a backup or repair the replica from its leader; 'cronos-admin check-log --repair' discards the segment's remaining records",
				ErrLogDamaged, segment.GetFilename(), found, position, segment.GetLastOffset(), segment.validAfterTail)
		}
		if i < end {
			next := w.segments[i+1]
			return fmt.Errorf("%w: segment %s holds %s at byte %d, after offset %d, and later segments hold events from offset %d on; "+
				"the events in between cannot be read. A replica of a cluster is repaired by removing this partition's directory while the node is stopped: "+
				"the leader fills it again. A partition without another replica is restored from a backup, or cut at the damage with "+
				"'cronos-admin check-log --repair', which gives up the events that cannot be read",
				ErrLogDamaged, segment.GetFilename(), found, position, segment.GetLastOffset(), next.GetFirstOffset())
		}
		log.Printf("[WAL-%d] WARNING: segment %s holds %s at byte %d. The log ends before it, at offset %d: this is what an interrupted write leaves behind",
			w.partitionID, segment.GetFilename(), found, position, segment.GetLastOffset())
		if err := segment.clearInvalidTail(); err != nil {
			return fmt.Errorf("segment %s: %w", segment.GetFilename(), err)
		}
	}

	// A rotation shortly before a crash can leave an empty segment that begins
	// after the offsets of a write that was lost with the crash.
	for end >= 0 && len(w.segments) > end+1 {
		last := w.segments[len(w.segments)-1]
		if last.GetFirstOffset() == w.segments[end].GetLastOffset()+1 {
			break
		}
		log.Printf("[WAL-%d] Removing empty segment %s: the log ends at offset %d, before the segment begins",
			w.partitionID, last.GetFilename(), w.segments[end].GetLastOffset())
		if err := last.Delete(); err != nil {
			return fmt.Errorf("remove empty segment %s: %w", last.GetFilename(), err)
		}
		w.segments = w.segments[:len(w.segments)-1]
	}
	return nil
}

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
	if err := w.Failure(); err != nil {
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
	if err := w.Failure(); err != nil {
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

// ReadEvent reads a single event by absolute partition offset.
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
	return nil, fmt.Errorf("event at offset %d not found", offset)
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

// backgroundFlushBuffer is invoked by the global FsyncCoalescer. It flushes the
// active segment's bufio buffer under the WAL lock and reports whether the
// segment should also be fsynced (periodic/batch modes). Returns nil when the
// WAL is clean since the last flush.
func (w *WAL) backgroundFlushBuffer() (*Segment, bool, error) {
	if !w.dirty.CompareAndSwap(true, false) {
		return nil, false, nil
	}

	// Only the segment pointer needs the WAL lock. The flush itself is disk
	// I/O for mmap segments and is serialized by the segment's own locks;
	// doing it under w.mu would stall every append for its duration.
	w.mu.RLock()
	seg := w.activeSegment
	w.mu.RUnlock()
	var err error
	if seg != nil {
		err = seg.FlushBuffer()
	}

	needsSync := w.fsyncMode == FsyncPeriodic || w.fsyncMode == FsyncBatch
	return seg, needsSync, err
}

// periodicFlushLoop runs in the background to flush and optionally sync
// the active segment at regular intervals. This eliminates syscall spikes
// from inline syncing and provides predictable latency.
func (w *WAL) periodicFlushLoop() {
	defer w.wg.Done()
	ticker := time.NewTicker(time.Duration(w.config.FlushIntervalMS) * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			// FIX: Skip flush if nothing was written since last flush.
			// This eliminates unnecessary RLock + syscall overhead on idle partitions.
			if !w.dirty.CompareAndSwap(true, false) {
				continue
			}

			// Flush outside the WAL lock: for mmap segments this is disk I/O,
			// and the segment serializes it with appends on its own.
			w.mu.RLock()
			seg := w.activeSegment
			w.mu.RUnlock()
			var flushErr error
			if seg != nil {
				flushErr = seg.FlushBuffer()
			}

			if seg == nil || flushErr != nil {
				if flushErr != nil {
					w.backgroundWriteFailed(fmt.Errorf("background flush: %w", flushErr))
				}
				continue
			}

			// Sync OUTSIDE the lock — fsync doesn't need to block writers
			// Writers can continue appending to the bufio.Writer while we sync.
			if w.fsyncMode == FsyncPeriodic || w.fsyncMode == FsyncBatch {
				if err := seg.Sync(); err != nil {
					w.backgroundWriteFailed(fmt.Errorf("background sync: %w", err))
					continue
				}
			}

			// The index is reconstructable from the segment, so we do not need to
			// sync it on every entry. Flushing it here (outside the WAL lock) moves
			// the index fsync out of the write hot path.
			if seg.index != nil {
				if err := seg.index.Flush(); err != nil {
					w.recordFlushError()
					log.Printf("[WAL-%d] background index flush error: %v", w.partitionID, err)
				}
			}

		case <-w.quit:
			return
		}
	}
}

// recordFlushError increments the local flush error counter and the Prometheus counter.
func (w *WAL) recordFlushError() {
	w.flushErrors.Add(1)
	walFlushErrorsTotal.WithLabelValues(w.partitionLabel).Inc()
}

// backgroundWriteFailed records that a background flush or sync of the active
// segment failed. Appends that will be acknowledged after it were written to
// the same pages, so the log fails: no later sync can be trusted for them.
func (w *WAL) backgroundWriteFailed(err error) {
	w.recordFlushError()
	_ = w.fail(err)
}

// GetFlushErrors returns the number of background flush/sync errors observed.
func (w *WAL) GetFlushErrors() int64 {
	return w.flushErrors.Load()
}

// Flush flushes all pending writes to disk.
// This performs both buffer flush and fsync regardless of mode,
// and is intended for explicit durability checkpoints (e.g. shutdown).
//
// It returns the log's failure once the log has failed, since no flush can
// make its appends durable then.
func (w *WAL) Flush() error {
	if err := w.Failure(); err != nil {
		return err
	}
	w.mu.RLock()
	seg := w.activeSegment
	w.mu.RUnlock()
	if seg == nil {
		return nil
	}
	if err := seg.Flush(); err != nil {
		return w.fail(fmt.Errorf("flush: %w", err))
	}
	return w.Failure()
}

// groupCommitSync makes a completed append durable, sharing the flush and fsync
// between concurrent writers: an append in FsyncBatch mode, and in either
// syncing mode one whose caller waits for the sync itself (PendingSync.Wait).
//
// A writer may only rely on a sync that started after its append finished: a
// sync already in flight captured the segment's write position earlier and
// says nothing about later bytes. So a writer that finds no sync in flight
// runs one itself, and a writer that finds one in flight joins the next sync,
// which starts as soon as the current one ends. Everything appended during one
// fsync is therefore covered by a single following fsync, and no append is
// acknowledged before a sync that includes it has succeeded.
//
// A queued sync covers one segment. A writer whose segment differs (a rotation
// happened in between) flushes that segment directly.
func (w *WAL) groupCommitSync(seg *Segment) error {
	w.gcMu.Lock()
	current := w.gcCurrent
	if current == nil {
		current = &groupSync{seg: seg, done: make(chan struct{})}
		w.gcCurrent = current
		w.gcMu.Unlock()
		return w.runGroupSync(current)
	}
	next := w.gcNext
	if next == nil {
		next = &groupSync{seg: seg, done: make(chan struct{})}
		w.gcNext = next
		w.gcMu.Unlock()
		<-current.done // promoted to gcCurrent by the sync that just ended
		return w.runGroupSync(next)
	}
	w.gcMu.Unlock()
	if next.seg != seg {
		return seg.Flush()
	}
	<-next.done
	return next.err
}

// runGroupSync flushes and syncs the group's segment, then hands the turn to
// the queued sync, if any, before waking the group.
func (w *WAL) runGroupSync(group *groupSync) error {
	group.err = group.seg.Flush()
	w.gcMu.Lock()
	w.gcCurrent, w.gcNext = w.gcNext, nil
	w.gcMu.Unlock()
	close(group.done)
	return group.err
}

// Close stops the background flush loop, flushes and syncs the active segment,
// and closes all underlying files. Safe to call multiple times.
func (w *WAL) Close() error {
	// Signal background loop to stop
	w.quitOnce.Do(func() { close(w.quit) })
	w.wg.Wait()

	// Unregister from the global coalescer so it no longer touches this WAL.
	if w.coalescer != nil {
		w.coalescer.Unregister(w)
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	var errs []error

	if w.activeSegment != nil {
		// Final flush + sync before close
		if err := w.activeSegment.FlushBuffer(); err != nil {
			errs = append(errs, fmt.Errorf("flush active segment: %w", err))
		}
		if err := w.activeSegment.Sync(); err != nil {
			errs = append(errs, fmt.Errorf("sync active segment: %w", err))
		}
		if err := w.activeSegment.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close active segment: %w", err))
		}
	}

	// Close any remaining non-active segments (e.g., after rotation).
	for _, seg := range w.segments {
		if seg == w.activeSegment {
			continue
		}
		if err := seg.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close segment %s: %w", seg.GetFilename(), err))
		}
	}

	return errors.Join(errs...)
}

// GetSegments returns a snapshot copy of all open segments (active and historical).
func (w *WAL) GetSegments() []*Segment {
	w.mu.RLock()
	defer w.mu.RUnlock()

	segments := make([]*Segment, len(w.segments))
	copy(segments, w.segments)
	return segments
}

// CompactByOffset removes all segments whose last offset is less than upToOffset.
// Returns the number of segments deleted.
func (w *WAL) CompactByOffset(upToOffset int64) (int, error) {
	w.checkpointMu.Lock()
	defer w.checkpointMu.Unlock()
	w.mu.Lock()
	defer w.mu.Unlock()

	if len(w.segments) <= 1 {
		return 0, nil // Never delete the active/only segment
	}

	// Build a new slice with only segments to keep - avoids in-place deletion bugs
	kept := make([]*Segment, 0, len(w.segments))
	deletedCount := 0

	for i, segment := range w.segments {
		// Never delete the active segment
		if segment == w.activeSegment {
			kept = append(kept, segment)
			continue
		}

		// Check if segment should be deleted (all offsets before upToOffset)
		if segment.GetLastOffset() < upToOffset && segment.GetLastOffset() > 0 {
			if err := segment.Delete(); err != nil {
				w.segments = append(kept, w.segments[i:]...)
				return deletedCount, fmt.Errorf("failed to delete segment %s: %w", segment.GetFilename(), err)
			}
			deletedCount++
		} else {
			kept = append(kept, segment)
		}
	}

	w.segments = kept
	return deletedCount, nil
}

// TruncateToOffset removes all events at or after `offset`, rewinding the WAL so
// the next appended event lands at `offset`. It is used for follower log
// truncation: when a higher-term leader's replicated log starts before the
// follower's next offset, the follower must discard its divergent tail before it
// can accept the leader's entries.
//
// Segments entirely at/after `offset` are deleted; the segment containing
// `offset` is truncated in place. The active segment is preserved (truncated, not
// deleted). This must only be invoked by an epoch-fenced caller — the replication
// Append handler verifies the leader's term before calling it.
func (w *WAL) TruncateToOffset(offset int64) (int, error) {
	w.checkpointMu.Lock()
	defer w.checkpointMu.Unlock()
	w.mu.Lock()
	defer w.mu.Unlock()

	if offset < 0 {
		offset = 0
	}
	oldNext := w.nextOffset.Load()
	if offset >= oldNext {
		return 0, nil // nothing at/after offset
	}
	// The number of events removed is exactly oldNext - offset (offsets are dense).
	removed := int(oldNext - offset)
	// Entries appended at these offsets from now on may be of other terms.
	w.dropTermsFromLocked(offset)
	// A successor's old boundary remains in place until that successor is
	// deleted. A crash while truncating its predecessor can therefore require
	// replica repair on restart, but cannot silently accept a shortened prefix.

	// Reconcile segments. Segments entirely at/after `offset` are deleted (including
	// the current active segment). The segment straddling `offset` is truncated to
	// keep [.., offset-1] and stays as a read-only (rotated) segment. A brand-new
	// active segment starting at `offset` is then created so subsequent appends
	// land contiguously — this avoids the complexity of re-activating a rotated
	// segment's torn-down write path.
	kept := make([]*Segment, 0, len(w.segments))
	for _, segment := range w.segments {
		first := segment.GetFirstOffset()
		last := segment.GetLastOffset()

		switch {
		case first >= offset:
			// Entire segment is at/after offset — delete it (even if it is active).
			if err := segment.Delete(); err != nil {
				return removed, w.fail(fmt.Errorf("delete segment %s during truncate: %w", segment.GetFilename(), err))
			}
		case last >= offset:
			// Straddles offset — truncate to keep through offset-1, keep read-only.
			if _, err := segment.TruncateAfterOffset(offset - 1); err != nil {
				return removed, w.fail(fmt.Errorf("truncate segment %s to offset %d: %w", segment.GetFilename(), offset, err))
			}
			// Ensure it is not treated as active (its write path may still be live if
			// it was the active segment before truncation).
			if segment == w.activeSegment {
				if err := segment.Deactivate(); err != nil {
					// Deactivating writes out and syncs what the segment keeps.
					_ = w.fail(fmt.Errorf("deactivate segment %s cut at offset %d: %w", segment.GetFilename(), offset, err))
				}
			}
			kept = append(kept, segment)
		default:
			// Entirely before offset — keep as-is.
			kept = append(kept, segment)
		}
	}

	// Create a fresh active segment beginning at `offset`.
	var boundary *segmentBoundary
	if len(kept) > 0 {
		previous := kept[len(kept)-1]
		boundary = &segmentBoundary{first: previous.GetFirstOffset(), last: previous.GetLastOffset(), size: previous.GetSize()}
	}
	newActive, err := newSegmentWithBoundary(w.dataDir, offset, true, w.cipher, w.config.SegmentSizeBytes, boundary)
	if err != nil {
		w.segments = kept
		w.activeSegment = nil
		return removed, w.fail(fmt.Errorf("create new active segment at offset %d: %w", offset, err))
	}
	kept = append(kept, newActive)
	w.segments = kept
	w.activeSegment = newActive

	// Rewind offset counters so the next append lands exactly at `offset`.
	w.nextOffset.Store(offset)
	w.appendSeq.Store(offset)
	w.highWatermark = offset - 1
	w.dirty.Store(true)

	log.Printf("[WAL-%d] Truncated to offset %d, removed %d events", w.partitionID, offset, removed)
	return removed, nil
}

// CompactByTimestamp removes all segments whose last timestamp is less than upToTS.
// Returns the number of segments deleted.
func (w *WAL) CompactByTimestamp(upToTS int64) (int, error) {
	w.checkpointMu.Lock()
	defer w.checkpointMu.Unlock()
	w.mu.Lock()
	defer w.mu.Unlock()

	if len(w.segments) <= 1 {
		return 0, nil // Never delete the active/only segment
	}

	// Build a new slice with only segments to keep - avoids in-place deletion bugs
	kept := make([]*Segment, 0, len(w.segments))
	deletedCount := 0

	for i, segment := range w.segments {
		// Never delete the active segment
		if segment == w.activeSegment {
			kept = append(kept, segment)
			continue
		}

		// Check if segment should be deleted (all timestamps before upToTS)
		if segment.GetLastTS() < upToTS && segment.GetLastTS() > 0 {
			if err := segment.Delete(); err != nil {
				w.segments = append(kept, w.segments[i:]...)
				return deletedCount, fmt.Errorf("failed to delete segment %s: %w", segment.GetFilename(), err)
			}
			deletedCount++
		} else {
			kept = append(kept, segment)
		}
	}

	w.segments = kept
	return deletedCount, nil
}

// GetActiveSegment returns the segment currently accepting appends.
func (w *WAL) GetActiveSegment() *Segment {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.activeSegment
}

// GetNextOffset returns the next offset that will be assigned to a new event.
func (w *WAL) GetNextOffset() int64 {
	return w.nextOffset.Load()
}

// GetFirstOffset returns the offset of the first entry still in the log. For
// a log that holds none it is the offset the next entry will get.
func (w *WAL) GetFirstOffset() int64 {
	w.mu.RLock()
	defer w.mu.RUnlock()
	if len(w.segments) == 0 {
		return w.nextOffset.Load()
	}
	return w.segments[0].GetFirstOffset()
}

// FirstOffsetOfTerm returns the lowest offset whose entry was written in term,
// given that the entry at upTo was. The term never decreases along a log, so
// the start of a term's run is found by bisection.
func (w *WAL) FirstOffsetOfTerm(term, upTo int64) int64 {
	lo, hi := w.GetFirstOffset(), upTo
	for lo < hi {
		mid := lo + (hi-lo)/2
		if got, err := w.GetTermForOffset(mid); err == nil && got >= term {
			hi = mid
		} else {
			lo = mid + 1
		}
	}
	return lo
}

// LastOffsetOfTerm returns the highest offset whose entry was written in term,
// or -1 when the log holds no entry of that term.
func (w *WAL) LastOffsetOfTerm(term int64) int64 {
	lo, hi := w.GetFirstOffset(), w.GetLastOffset()
	if hi < lo {
		return -1
	}
	// Find the last entry whose term is at most term.
	for lo < hi {
		mid := lo + (hi-lo+1)/2
		if got, err := w.GetTermForOffset(mid); err == nil && got <= term {
			lo = mid
		} else {
			hi = mid - 1
		}
	}
	if got, err := w.GetTermForOffset(lo); err != nil || got != term {
		return -1
	}
	return lo
}

// GetTermForOffset returns the Raft term stored for the entry at the given offset.
func (w *WAL) GetTermForOffset(offset int64) (int64, error) {
	if term, ok := w.rememberedTerm(offset); ok {
		return term, nil
	}
	event, err := w.ReadEvent(offset)
	if err != nil {
		return 0, err
	}
	return event.GetTerm(), nil
}

// GetHighWatermark returns the highest durable offset written to the WAL
// (inclusive). Zero-value before any writes is 0; an empty WAL may report
// lastOffset-based values via GetLastOffset instead.
func (w *WAL) GetHighWatermark() int64 {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.highWatermark
}

// GetLastOffset returns the offset of the last event in the log, or -1 if
// nothing has been written to it.
func (w *WAL) GetLastOffset() int64 {
	w.mu.RLock()
	defer w.mu.RUnlock()

	if len(w.segments) == 0 {
		return -1
	}
	return logEndOf(w.segments[len(w.segments)-1])
}

// logEndOf returns the offset of the last event at or before the end of
// segment. A segment holds no events right after the rotation that created
// it, and the log then ends just before the segment's first offset.
func logEndOf(segment *Segment) int64 {
	if last := segment.GetLastOffset(); last >= 0 {
		return last
	}
	return segment.GetFirstOffset() - 1
}

// GetDataDir returns the WAL data directory path.
func (w *WAL) GetDataDir() string {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.dataDir
}

// ReloadSegments reloads segments from disk after bulk file sync (e.g. snapshot
// install). Existing open segment handles are closed first.
func (w *WAL) ReloadSegments() error {
	w.checkpointMu.Lock()
	defer w.checkpointMu.Unlock()
	w.mu.Lock()
	defer w.mu.Unlock()

	// Close existing segments
	var closeErrs []error
	for _, seg := range w.segments {
		if err := seg.Close(); err != nil {
			closeErrs = append(closeErrs, fmt.Errorf("close segment %s: %w", seg.GetFilename(), err))
		}
	}
	w.segments = make([]*Segment, 0)
	w.activeSegment = nil

	// Reload from disk
	if err := w.loadSegments(); err != nil {
		for _, seg := range w.segments {
			_ = seg.Close()
		}
		w.segments = nil
		w.activeSegment = nil
		return w.fail(fmt.Errorf("reload segments: %w", err))
	}

	// Open or create active segment
	if err := w.openActiveSegment(); err != nil {
		return w.fail(fmt.Errorf("reload open active segment: %w", err))
	}
	w.appendSeq.Store(w.nextOffset.Load())

	return errors.Join(closeErrs...)
}

// Compact compacts old segments based on consumer offsets.
// It removes segments whose last offset is less than the minimum
// offset that any consumer has processed.
func (w *WAL) Compact(beforeOffset int64, consumerOffsets map[int64]bool) error {
	w.checkpointMu.Lock()
	defer w.checkpointMu.Unlock()
	w.mu.Lock()
	defer w.mu.Unlock()

	if len(consumerOffsets) == 0 {
		return nil
	}

	// Find minimum offset across all consumers
	minOffset := int64(^uint64(0) >> 1) // Max int64
	for offset := range consumerOffsets {
		if offset < minOffset {
			minOffset = offset
		}
	}

	// Nothing to compact if no progress or all are at beginning
	if minOffset == 0 || minOffset >= w.highWatermark {
		return nil
	}

	// Use CompactByOffset which handles segment deletion properly
	deleted, err := w.compactByOffsetUnsafe(minOffset)
	if err != nil {
		return err
	}

	if deleted > 0 {
		log.Printf("WAL compaction deleted %d segments, minConsumerOffset=%d", deleted, minOffset)
	}

	return nil
}

// compactByOffsetUnsafe compacts without acquiring lock (caller must hold lock)
func (w *WAL) compactByOffsetUnsafe(upToOffset int64) (int, error) {
	if len(w.segments) <= 1 {
		return 0, nil
	}

	kept := make([]*Segment, 0, len(w.segments))
	deletedCount := 0

	for i, segment := range w.segments {
		if segment == w.activeSegment {
			kept = append(kept, segment)
			continue
		}

		if segment.GetLastOffset() < upToOffset && segment.GetLastOffset() > 0 {
			if err := segment.Delete(); err != nil {
				w.segments = append(kept, w.segments[i:]...)
				return deletedCount, fmt.Errorf("failed to delete segment %s: %w", segment.GetFilename(), err)
			}
			deletedCount++
		} else {
			kept = append(kept, segment)
		}
	}

	w.segments = kept
	return deletedCount, nil
}
