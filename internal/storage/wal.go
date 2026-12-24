// Package storage implements durable segmented write-ahead logging (WAL) for
// CronosDB partitions. It provides mmap-backed segment files, sparse indexes,
// optional AES-256-GCM at-rest encryption, incremental backups, and coalesced
// fsync across many partitions.
package storage

import (
	"errors"
	"fmt"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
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
	closed         bool         // set by Close; no append after it
	nextOffset     atomic.Int64 // next offset to assign; reserved outside w.mu
	highWatermark  int64        // highest offset appended (inclusive), synced or not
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

// ErrLogClosed is returned for an append to a log after Close. The events are
// not in the log.
var ErrLogClosed = errors.New("log is closed")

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

	segmentFiles, unpublished, err := listSegmentFiles(segmentsDir)
	if err != nil {
		return err
	}
	// Files that never became segments: a crash came before they got their name.
	for _, filename := range unpublished {
		if err := os.Remove(filepath.Join(segmentsDir, filename)); err != nil {
			log.Printf("[WAL-%d] Could not remove %s, which was to become a segment: %v", w.partitionID, filename, err)
		}
	}

	// Opening a segment reads every record in it, one at a time, and checks
	// its CRC (Segment.scan); where they stop reading is judged below. They
	// used to be read once more here, the whole segment into memory at once,
	// which took as much memory as the largest segment to start a node.
	unfinished := ""
	for i, filename := range segmentFiles {
		if i == len(segmentFiles)-1 {
			is, err := unfinishedSegment(w.dataDir, filename, w.segments)
			if err != nil {
				return err
			}
			if is {
				unfinished = filename
				break
			}
		}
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
	if unfinished != "" {
		if err := w.removeUnfinished(unfinished); err != nil {
			return err
		}
	}
	for i, segment := range w.segments {
		w.nextOffset.Store(segment.GetLastOffset() + 1)
		w.highWatermark = segment.GetLastOffset()
		// Only the final segment can accept appends; deactivate historical
		// segments immediately so reopened/snapshot-installed plaintext logs
		// do not keep MAP_SHARED mmaps and active write state pinned in RSS.
		// Earlier versions left closed segments twice as long as they are.
		// The space is given back where the next segment records this one's
		// end, which was compared above. Without that record nothing says
		// that the zeros at a segment's end were never anything else.
		if i < len(w.segments)-1 {
			next := w.segments[i+1].predecessor
			if err := segment.deactivate(next != nil && next.first == segment.firstOffset); err != nil {
				return fmt.Errorf("deactivate historical segment %s: %w", segment.GetFilename(), err)
			}
		}
	}

	if len(w.segments) > 0 {
		log.Printf("[WAL-%d] Loaded %d segments, nextOffset=%d", w.partitionID, len(w.segments), w.nextOffset.Load())
	}

	return nil
}

// listSegmentFiles returns the names of the segment files in a directory in
// offset order, and those of files that were to become segments and did not
// (see writeUnpublishedSegment).
func listSegmentFiles(segmentsDir string) (segments, unpublished []string, err error) {
	entries, err := os.ReadDir(segmentsDir)
	if err != nil {
		return nil, nil, fmt.Errorf("read segments dir: %w", err)
	}
	for _, entry := range entries {
		switch name := entry.Name(); {
		case entry.IsDir():
		case filepath.Ext(name) == ".log":
			segments = append(segments, name)
		case strings.HasSuffix(name, ".log"+unpublishedSuffix):
			unpublished = append(unpublished, name)
		}
	}
	// Sort by offset
	sort.Strings(segments)
	return segments, unpublished, nil
}

// removeUnfinished removes the last segment file of the log, which an earlier
// version was creating when it stopped (see unfinishedSegment). The log ends
// before it. When it was the only one, the log is empty and still begins at
// the offset the file was made for, as after ResetTo.
func (w *WAL) removeUnfinished(filename string) error {
	firstOffset, err := parseSegmentOffset(filename)
	if err != nil {
		return err
	}
	log.Printf("[WAL-%d] WARNING: removing %s: %s, and the log ends before it, at offset %d. This is what a crash of an earlier version leaves behind",
		w.partitionID, filename, unfinishedSegmentFound, firstOffset-1)
	segmentsDir := filepath.Join(w.dataDir, "segments")
	if err := os.Remove(filepath.Join(segmentsDir, filename)); err != nil {
		return fmt.Errorf("remove unfinished segment: %w", err)
	}
	if err := SyncDirectory(segmentsDir); err != nil {
		return fmt.Errorf("sync segments dir: %w", err)
	}
	if len(w.segments) == 0 {
		w.nextOffset.Store(firstOffset)
		w.highWatermark = firstOffset - 1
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

	// A repair that cut the last segment with records can leave an empty one
	// that begins after the offsets it gave up. The log goes on where the
	// records end. An empty segment that follows one that is gone is another
	// matter: retention removed that one, whose events were finished, and a
	// segment before it waits for its own. Their offsets are not given out
	// again.
	for end >= 0 && len(w.segments) > end+1 {
		last := w.segments[len(w.segments)-1]
		if last.GetFirstOffset() == w.segments[end].GetLastOffset()+1 ||
			last.predecessor.first != w.segments[len(w.segments)-2].GetFirstOffset() {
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

	w.closed = true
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

// GetHighWatermark returns the highest offset appended to the WAL (inclusive).
//
// It moves with the append, before the append is synced, and says nothing about
// what other replicas hold: DurableThrough is how far this log's entries are as
// durable as its fsync mode makes them, and Partition.AcceptedThrough how far
// they were accepted. The event at that offset may have been pruned. A log
// nothing was ever written to reports 0, as one with a single event does;
// GetLastOffset tells them apart.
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
