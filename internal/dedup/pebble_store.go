package dedup

import (
	"encoding/binary"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/vfs"
	"github.com/jatin711-debug/cronos_db_golang/internal/metrics"
	"github.com/jatin711-debug/cronos_db_golang/internal/pebblemem"
)

// PebbleStore is a PebbleDB-backed dedup store with an in-memory pending-write
// buffer. New entries are accumulated in memory and flushed to PebbleDB either
// when the buffer reaches 1k entries or every 1ms. This collapses many small
// writes into larger batches and dramatically reduces L0 pressure under high
// throughput.
type PebbleStore struct {
	db          *pebble.DB
	dataDir     string
	partitionID int32
	ttlHours    int32 // entry TTL applied at flush time
	// openedAt is when this process opened the store (Unix nanoseconds). A
	// claim written before it belongs to a publish that can no longer finish.
	openedAt int64

	pendingMu sync.RWMutex
	pending   map[string]int64 // messageID -> offset (not yet durable)
	claimMu   sync.Mutex       // serializes check-and-buffer and flush
	// writePending puts the buffered entries into Pebble. It is
	// flushPendingMap; tests replace it, under claimMu, to fail a write.
	writePending func(map[string]int64) error

	flushes *flushFailures
	fs      vfs.FS

	quit      chan struct{}
	wg        sync.WaitGroup
	closeOnce sync.Once
	closeErr  error
}

// NewPebbleStore opens (or creates) a per-partition Pebble dedup database under
// dataDir/dedup_<partitionID>. mem sizes its memtables and gives the cache
// shared across partitions; nil gives the defaults and Pebble's own cache.
func NewPebbleStore(dataDir string, partitionID int32, ttlHours int32, mem *pebblemem.Budget) (*PebbleStore, error) {
	return newPebbleStore(dataDir, partitionID, ttlHours, mem, vfs.Default)
}

func newPebbleStore(dataDir string, partitionID int32, ttlHours int32, mem *pebblemem.Budget, fs vfs.FS) (*PebbleStore, error) {
	// Create data directory
	dir := filepath.Join(dataDir, fmt.Sprintf("dedup_%d", partitionID))
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, fmt.Errorf("create dedup dir: %w", err)
	}

	// Open PebbleDB with optimized settings for high throughput. The memtable
	// size follows the node's memory limit: up to 64 MiB, Pebble's default 4.
	flushes := &flushFailures{partitionID: partitionID}
	opts := &pebble.Options{
		FS:                          fs,
		Logger:                      nil,
		EventListener:               &pebble.EventListener{BackgroundError: flushes.failed},
		MemTableStopWritesThreshold: 4,                       // Stay within pebblemem's planned memtable budget
		L0CompactionThreshold:       2,                       // Trigger L0 compaction earlier (reduced from 4)
		L0StopWritesThreshold:       20,                      // Allow more L0 files before stalling (increased from 12)
		MaxConcurrentCompactions:    func() int { return 3 }, // Increase parallel compaction (increased from 2)
		DisableWAL:                  true,                    // Disable PebbleDB WAL (we have our own)
	}
	mem.Apply(pebblemem.Dedup, opts)

	db, err := pebble.Open(dir, opts)
	if err != nil {
		return nil, fmt.Errorf("open pebble db: %w", err)
	}

	store := &PebbleStore{
		db:          db,
		dataDir:     dir,
		partitionID: partitionID,
		ttlHours:    ttlHours,
		openedAt:    time.Now().UnixNano(),
		pending:     make(map[string]int64),
		quit:        make(chan struct{}),
		flushes:     flushes,
		fs:          fs,
	}

	store.writePending = store.flushPendingMap

	store.startFlushLoop()

	return store, nil
}

// CheckAndStore checks if message ID exists, and stores it if not.
// The pending-write buffer is scanned first so duplicates that were recently
// inserted but not yet flushed are detected.
func (p *PebbleStore) CheckAndStore(messageID string, offset int64) (bool, error) {
	p.claimMu.Lock()
	defer p.claimMu.Unlock()

	start := time.Now()
	defer func() {
		metrics.ObserveDedupCheck(strconv.FormatInt(int64(p.partitionID), 10), "pebble_slow", time.Since(start))
	}()

	key := []byte(messageID)

	// 1. Check pending buffer first.
	p.pendingMu.RLock()
	if _, exists := p.pending[messageID]; exists {
		p.pendingMu.RUnlock()
		return true, nil
	}
	p.pendingMu.RUnlock()

	// 2. Check PebbleDB. A claim an earlier run left behind is nobody's: this
	// one takes its place.
	value, closer, err := p.db.Get(key)
	if err == nil {
		abandoned := p.isAbandonedClaim(value)
		closer.Close()
		if !abandoned {
			return true, nil // Already exists
		}
	} else if err != pebble.ErrNotFound {
		return false, fmt.Errorf("check key: %w", err)
	}

	// 3. Buffer the new entry.
	if err := p.bufferWrite(messageID, offset); err != nil {
		return false, err
	}
	return false, nil // Not a duplicate
}

// bufferWrite adds a message ID to the pending buffer and triggers a flush if
// the buffer is full. If that fails the ID is not claimed: the publish that
// claimed it is told so and goes no further, and its retry is not a duplicate.
func (p *PebbleStore) bufferWrite(messageID string, offset int64) error {
	p.pendingMu.Lock()
	p.pending[messageID] = offset
	full := len(p.pending) >= 1000
	p.pendingMu.Unlock()

	if full {
		if err := p.flushPendingLocked(p.writePending); err != nil {
			p.pendingMu.Lock()
			delete(p.pending, messageID)
			p.pendingMu.Unlock()
			return fmt.Errorf("flush pending entry: %w", err)
		}
	}
	return nil
}

// StoreOnly stores a message ID without checking if it exists.
// Used by BloomPebbleStore when bloom filter confirms key is new.
func (p *PebbleStore) StoreOnly(messageID string, offset int64) error {
	p.claimMu.Lock()
	defer p.claimMu.Unlock()
	return p.bufferWrite(messageID, offset)
}

// StoreBatch stores multiple message IDs in a single buffered write.
// indices specifies which elements from messageIDs/offsets to store. As with
// bufferWrite, none of them is claimed when it fails.
func (p *PebbleStore) StoreBatch(messageIDs []string, offsets []int64, indices []int) error {
	p.claimMu.Lock()
	defer p.claimMu.Unlock()

	p.pendingMu.Lock()
	for _, idx := range indices {
		p.pending[messageIDs[idx]] = offsets[idx]
	}
	full := len(p.pending) >= 1000
	p.pendingMu.Unlock()

	if full {
		if err := p.flushPendingLocked(p.writePending); err != nil {
			p.pendingMu.Lock()
			for _, idx := range indices {
				delete(p.pending, messageIDs[idx])
			}
			p.pendingMu.Unlock()
			return fmt.Errorf("flush pending batch: %w", err)
		}
	}
	return nil
}

// RollbackClaim removes previously-claimed message IDs from the store. It undoes
// a dedup claim when the durable write that was supposed to follow it failed, so
// that a client retry of the same message ID is not incorrectly rejected as a
// duplicate. IDs are removed from both the in-memory pending buffer and PebbleDB
// (deleting an absent key is a no-op, so IDs still only in the pending buffer are
// handled correctly). claimMu is held so this cannot interleave with a concurrent
// flush of the pending buffer.
func (p *PebbleStore) RollbackClaim(messageIDs []string) error {
	if len(messageIDs) == 0 {
		return nil
	}
	p.claimMu.Lock()
	defer p.claimMu.Unlock()

	p.pendingMu.Lock()
	for _, id := range messageIDs {
		delete(p.pending, id)
	}
	p.pendingMu.Unlock()

	batch := p.db.NewBatch()
	defer batch.Close()
	for _, id := range messageIDs {
		if err := batch.Delete([]byte(id), nil); err != nil {
			return fmt.Errorf("rollback delete key: %w", err)
		}
	}
	if err := batch.Commit(pebble.NoSync); err != nil {
		return fmt.Errorf("rollback commit: %w", err)
	}
	return nil
}

// DeleteIf removes messageID only while its stored offset is still stored, the
// value the caller read earlier. It reports whether the entry was removed.
func (p *PebbleStore) DeleteIf(messageID string, stored int64) (bool, error) {
	p.claimMu.Lock()
	defer p.claimMu.Unlock()

	key := []byte(messageID)
	p.pendingMu.Lock()
	buffered, isBuffered := p.pending[messageID]
	if isBuffered && buffered == stored {
		delete(p.pending, messageID)
	}
	p.pendingMu.Unlock()
	if isBuffered && buffered != stored {
		return false, nil
	}
	if !isBuffered {
		value, closer, err := p.db.Get(key)
		if err == pebble.ErrNotFound {
			return false, nil
		}
		if err != nil {
			return false, fmt.Errorf("get key: %w", err)
		}
		offset, _, _, err := p.parseValue(value)
		closer.Close()
		if err != nil || offset != stored {
			return false, err
		}
	}
	if err := p.db.Delete(key, pebble.NoSync); err != nil {
		return false, fmt.Errorf("delete key: %w", err)
	}
	return true, nil
}

// isAbandonedClaim reports whether a stored value is a claim left by an
// earlier run of this process: one with no log position, written before the
// store was opened. The publish that made it is gone, so nothing will ever
// complete or release it.
func (p *PebbleStore) isAbandonedClaim(value []byte) bool {
	offset, _, createdTS, err := p.parseValue(value)
	return err == nil && offset == ClaimedOffset && createdTS < p.openedAt
}

// dropAbandoned deletes those of keys that still hold an abandoned claim, and
// returns how many. The keys come from a snapshot: an ID claimed or recorded
// since then is kept.
func (p *PebbleStore) dropAbandoned(keys [][]byte) (int, error) {
	p.claimMu.Lock()
	defer p.claimMu.Unlock()
	batch := p.db.NewBatch()
	defer batch.Close()
	dropped := 0
	for _, key := range keys {
		value, closer, err := p.db.Get(key)
		if err == pebble.ErrNotFound {
			continue
		}
		if err != nil {
			return 0, fmt.Errorf("get key: %w", err)
		}
		abandoned := p.isAbandonedClaim(value)
		closer.Close()
		if !abandoned {
			continue
		}
		if err := batch.Delete(key, nil); err != nil {
			return 0, fmt.Errorf("delete key: %w", err)
		}
		dropped++
	}
	if err := batch.Commit(pebble.NoSync); err != nil {
		return 0, fmt.Errorf("commit deletes: %w", err)
	}
	return dropped, nil
}

// GetOffset returns the stored WAL offset for messageID, checking pending first.
func (p *PebbleStore) GetOffset(messageID string) (int64, bool, error) {
	p.pendingMu.RLock()
	if offset, ok := p.pending[messageID]; ok {
		p.pendingMu.RUnlock()
		return offset, true, nil
	}
	p.pendingMu.RUnlock()

	key := []byte(messageID)
	value, closer, err := p.db.Get(key)
	if err == pebble.ErrNotFound {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("get key: %w", err)
	}
	defer closer.Close()

	offset, _, _, err := p.parseValue(value)
	return offset, true, err
}

// Exists reports whether messageID is in the pending buffer or PebbleDB.
func (p *PebbleStore) Exists(messageID string) (bool, error) {
	p.pendingMu.RLock()
	if _, ok := p.pending[messageID]; ok {
		p.pendingMu.RUnlock()
		return true, nil
	}
	p.pendingMu.RUnlock()

	key := []byte(messageID)
	_, closer, err := p.db.Get(key)
	if err == pebble.ErrNotFound {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("check key: %w", err)
	}
	closer.Close()
	return true, nil
}

// startFlushLoop runs a 1ms ticker that flushes the pending buffer.
func (p *PebbleStore) startFlushLoop() {
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		ticker := time.NewTicker(time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				if err := p.flushPending(); err != nil {
					log.Printf("[DEDUP-%d] pending flush failed: %v", p.partitionID, err)
				}
			case <-p.quit:
				return
			}
		}
	}()
}

// flushPending moves all buffered entries into PebbleDB as one batch.
func (p *PebbleStore) flushPending() error {
	p.claimMu.Lock()
	defer p.claimMu.Unlock()
	return p.flushPendingLocked(p.writePending)
}

// flushPendingLocked requires claimMu. Writers cannot change the pending map
// during the commit, while lookups can still read it. The write must treat the
// map as read-only and publish all entries before returning nil; only then can
// the buffer be cleared. Failed writes leave entries visible for a later retry.
func (p *PebbleStore) flushPendingLocked(write func(map[string]int64) error) error {
	p.pendingMu.RLock()
	if len(p.pending) == 0 {
		p.pendingMu.RUnlock()
		return nil
	}
	toFlush := p.pending
	p.pendingMu.RUnlock()

	if err := write(toFlush); err != nil {
		return err
	}
	p.pendingMu.Lock()
	p.pending = make(map[string]int64)
	p.pendingMu.Unlock()
	return nil
}

// flushPendingMap writes the provided pending map to PebbleDB in a single batch.
func (p *PebbleStore) flushPendingMap(pending map[string]int64) error {
	if len(pending) == 0 {
		return nil
	}

	batch := p.db.NewBatch()
	defer batch.Close()

	expirationTS := time.Now().UnixMilli() + int64(p.ttlHours)*60*60*1000
	nowNano := time.Now().UnixNano()

	for id, offset := range pending {
		value := p.buildValue(offset, expirationTS, nowNano)
		if err := batch.Set([]byte(id), value, nil); err != nil {
			return fmt.Errorf("batch set key: %w", err)
		}
	}

	if err := batch.Commit(pebble.NoSync); err != nil {
		return fmt.Errorf("batch commit: %w", err)
	}
	return nil
}

// pruneBatchSize caps how many keys a single short-lived iterator pass visits
// before closing the iterator and committing its delete batch, so a large dedup
// store never pins a Pebble snapshot across the entire sweep.
const pruneBatchSize = 4096

// PruneExpired flushes pending writes then deletes TTL-expired Pebble keys in
// bounded batches using short-lived iterators.
func (p *PebbleStore) PruneExpired() (int, error) {
	if err := p.flushPending(); err != nil {
		return 0, fmt.Errorf("flush pending before prune: %w", err)
	}
	now := time.Now().UnixMilli()
	pruned := 0
	var resumeAfter []byte

	for {
		var iterOpts *pebble.IterOptions
		if len(resumeAfter) > 0 {
			lower := make([]byte, len(resumeAfter)+1)
			copy(lower, resumeAfter)
			iterOpts = &pebble.IterOptions{LowerBound: lower}
		}
		iter, err := p.db.NewIter(iterOpts)
		if err != nil {
			return pruned, fmt.Errorf("create iterator: %w", err)
		}

		var expired [][]byte
		var lastKey []byte
		visited := 0
		for iter.First(); iter.Valid() && visited < pruneBatchSize; iter.Next() {
			visited++
			key := iter.Key()
			lastKey = append(lastKey[:0], key...)

			_, expirationTS, _, err := p.parseValue(iter.Value())
			if err != nil {
				log.Printf("Failed to parse dedup value: %v", err)
				continue
			}
			if expirationTS <= now {
				expired = append(expired, append([]byte(nil), key...))
			}
		}
		more := iter.Valid()
		iterErr := iter.Close()
		if iterErr != nil {
			return pruned, fmt.Errorf("close prune iterator: %w", iterErr)
		}

		if len(expired) > 0 {
			batch := p.db.NewBatch()
			for _, k := range expired {
				if err := batch.Delete(k, nil); err != nil {
					batch.Close()
					return pruned, fmt.Errorf("batch delete expired key: %w", err)
				}
			}
			if err := batch.Commit(pebble.NoSync); err != nil {
				batch.Close()
				return pruned, fmt.Errorf("commit expired dedup deletes: %w", err)
			}
			batch.Close()
			pruned += len(expired)
		}

		if !more || len(lastKey) == 0 {
			break
		}
		resumeAfter = append(resumeAfter[:0], lastKey...)
	}

	return pruned, nil
}

// GetTimestamp returns the creation time for messageID.
// Pending (not yet flushed) entries report time.Now() as an approximation.
func (p *PebbleStore) GetTimestamp(messageID string) (time.Time, bool, error) {
	p.pendingMu.RLock()
	if _, ok := p.pending[messageID]; ok {
		p.pendingMu.RUnlock()
		return time.Now(), true, nil
	}
	p.pendingMu.RUnlock()

	key := []byte(messageID)
	value, closer, err := p.db.Get(key)
	if err == pebble.ErrNotFound {
		return time.Time{}, false, nil
	}
	if err != nil {
		return time.Time{}, false, fmt.Errorf("get key: %w", err)
	}
	defer closer.Close()

	_, _, createdTS, err := p.parseValue(value)
	if err != nil {
		return time.Time{}, false, fmt.Errorf("parse value: %w", err)
	}
	return time.Unix(0, createdTS), true, nil
}

// Put inserts or overwrites an entry directly with a given created timestamp.
// It bypasses the pending buffer; crash recovery still relies on the WAL.
func (p *PebbleStore) Put(messageID string, offset int64, createdTS int64) error {
	p.claimMu.Lock()
	defer p.claimMu.Unlock()
	expirationTS := time.Now().UnixMilli() + int64(p.ttlHours)*60*60*1000
	value := p.buildValue(offset, expirationTS, createdTS)
	if err := p.db.Set([]byte(messageID), value, pebble.NoSync); err != nil {
		return fmt.Errorf("set key: %w", err)
	}
	p.pendingMu.Lock()
	delete(p.pending, messageID)
	p.pendingMu.Unlock()
	return nil
}

// PutBatch finalizes pending claims with one Pebble commit. Pending entries are
// removed only after the commit succeeds, so a failed commit still blocks a
// duplicate claim until recovery can reconcile the WAL.
func (p *PebbleStore) PutBatch(messageIDs []string, offsets, createdTS []int64) error {
	if len(messageIDs) != len(offsets) || len(messageIDs) != len(createdTS) {
		return fmt.Errorf("dedup completion batch lengths differ")
	}
	if len(messageIDs) == 0 {
		return nil
	}
	p.claimMu.Lock()
	defer p.claimMu.Unlock()

	batch := p.db.NewBatch()
	defer batch.Close()
	expirationTS := time.Now().UnixMilli() + int64(p.ttlHours)*60*60*1000
	for i, id := range messageIDs {
		value := p.buildValue(offsets[i], expirationTS, createdTS[i])
		if err := batch.Set([]byte(id), value, nil); err != nil {
			return fmt.Errorf("set completion key: %w", err)
		}
	}
	if err := batch.Commit(pebble.NoSync); err != nil {
		return fmt.Errorf("commit completion batch: %w", err)
	}
	p.pendingMu.Lock()
	for _, id := range messageIDs {
		delete(p.pending, id)
	}
	p.pendingMu.Unlock()
	return nil
}

// Counters returns the statistics that need no reading of the store.
func (p *PebbleStore) Counters() *DedupStats {
	return &DedupStats{TTLHours: p.ttlHours, LastPruneTS: time.Now().UnixMilli()}
}

// GetStats returns store statistics, with the key count computed exactly by
// reading every key. That is for tests and occasional inspection: metrics and
// health checks use Counters, as a whole-store read on each of them churned
// the shared block cache.
func (p *PebbleStore) GetStats() (*DedupStats, error) {
	// Capture both tiers while flush/claims are paused; counting the pending
	// buffer before a flush and Pebble after it double-counts the same keys.
	p.claimMu.Lock()
	p.pendingMu.RLock()
	pending := make(map[string]struct{}, len(p.pending))
	for id := range p.pending {
		pending[id] = struct{}{}
	}
	p.pendingMu.RUnlock()

	iter, err := p.db.NewIter(nil)
	p.claimMu.Unlock() // The iterator has a stable snapshot; don't block writes while scanning.
	if err != nil {
		return nil, fmt.Errorf("create iterator: %w", err)
	}
	defer iter.Close()

	count := int64(len(pending))
	for iter.First(); iter.Valid(); iter.Next() {
		if _, buffered := pending[string(iter.Key())]; !buffered {
			count++
		}
	}
	if err := iter.Error(); err != nil {
		return nil, fmt.Errorf("iterate keys: %w", err)
	}

	return &DedupStats{
		ApproximateCount: count,
		TTLHours:         p.ttlHours,
		LastPruneTS:      time.Now().UnixMilli(),
	}, nil
}

// Close stops the flush loop, flushes pending writes, and closes PebbleDB.
// Safe to call multiple times; subsequent calls return the first close error.
func (p *PebbleStore) Close() error {
	p.closeOnce.Do(func() {
		close(p.quit)
		p.wg.Wait()
		var errs []error
		if err := p.flushPending(); err != nil {
			errs = append(errs, fmt.Errorf("flush pending before close: %w", err))
		}
		if err := p.flushTables(); err != nil {
			errs = append(errs, fmt.Errorf("flush before close: %w", err))
		}
		if err := p.db.Close(); err != nil {
			errs = append(errs, err)
		}
		p.closeErr = errors.Join(errs...)
	})
	return p.closeErr
}

// Checkpoint creates a PebbleDB checkpoint of the dedup store at destDir.
// Pending writes are flushed before the checkpoint so it is consistent.
func (p *PebbleStore) Checkpoint(destDir string) error {
	if err := p.flushPending(); err != nil {
		return fmt.Errorf("flush pending before checkpoint: %w", err)
	}
	// This store runs without Pebble's own WAL, so a checkpoint holds only
	// what has reached an sstable. Flush the memtable first, or every ID
	// recorded since the last flush would be missing from it.
	if err := p.flushTables(); err != nil {
		return fmt.Errorf("flush memtable before checkpoint: %w", err)
	}
	if err := p.db.Checkpoint(destDir); err != nil {
		return fmt.Errorf("dedup checkpoint: %w", err)
	}
	log.Printf("[DEDUP] Checkpoint created at %s for partition %d", destDir, p.partitionID)
	return nil
}

// buildValue encodes offset, expiration (ms), and created (ns) as 24 big-endian bytes.
func (p *PebbleStore) buildValue(offset int64, expirationTS int64, createdTS int64) []byte {
	value := make([]byte, 24)
	// Offset (8 bytes)
	binary.BigEndian.PutUint64(value[0:8], uint64(offset))
	// Expiration timestamp (8 bytes)
	binary.BigEndian.PutUint64(value[8:16], uint64(expirationTS))
	// Created timestamp (8 bytes)
	binary.BigEndian.PutUint64(value[16:24], uint64(createdTS))
	return value
}

// parseValue decodes a stored value into offset, expirationTS, and createdTS.
// Legacy 16-byte values without createdTS return createdTS=0.
func (p *PebbleStore) parseValue(value []byte) (int64, int64, int64, error) {
	if len(value) < 24 {
		if len(value) >= 16 {
			offset := int64(binary.BigEndian.Uint64(value[0:8]))
			expirationTS := int64(binary.BigEndian.Uint64(value[8:16]))
			return offset, expirationTS, 0, nil
		}
		return 0, 0, 0, fmt.Errorf("invalid value size")
	}
	offset := int64(binary.BigEndian.Uint64(value[0:8]))
	expirationTS := int64(binary.BigEndian.Uint64(value[8:16]))
	createdTS := int64(binary.BigEndian.Uint64(value[16:24]))
	return offset, expirationTS, createdTS, nil
}
