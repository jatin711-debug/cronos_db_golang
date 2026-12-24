package consumer

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/jatin711-debug/cronos_db_golang/internal/pebblemem"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"github.com/jatin711-debug/cronos_db_golang/pkg/utils"
)

type offsetKey struct {
	groupID     string
	partitionID int32
}

const (
	offsetKeyPrefix    = "off:"
	commitIDKeyPrefix  = "cid:"
	groupMetaKeyPrefix = "grp:"
	commitIDCapacity   = 1_000_000
)

// commitIDEntryValue returns an 8-byte big-endian Unix-nano timestamp.
func commitIDEntryValue() []byte {
	v := make([]byte, 8)
	binary.BigEndian.PutUint64(v, uint64(time.Now().UnixNano()))
	return v
}

func parseCommitIDValue(v []byte) int64 {
	if len(v) < 8 {
		return 0
	}
	return int64(binary.BigEndian.Uint64(v))
}

func (s *OffsetStore) commitIDKey(commitID string) []byte {
	return append([]byte(commitIDKeyPrefix), []byte(commitID)...)
}

func (s *OffsetStore) groupMetaKey(groupID string) []byte {
	return append([]byte(groupMetaKeyPrefix), []byte(groupID)...)
}

// PersistGroup saves group metadata to the pending flush queue. The group is
// encoded here, while the caller still holds its lock: the flush loop runs
// later on another goroutine and must not read the live maps.
func (s *OffsetStore) PersistGroup(group *types.ConsumerGroup) error {
	data, err := json.Marshal(group)
	if err != nil {
		return fmt.Errorf("encode group %s: %w", group.GroupID, err)
	}
	s.groupMu.Lock()
	s.groups[group.GroupID] = group
	s.pendingGroups[group.GroupID] = data
	delete(s.pendingGroupDels, group.GroupID)
	s.groupMu.Unlock()
	s.dirty.Store(true)
	return nil
}

// DeletePersistedGroup marks a group for deletion from the store.
func (s *OffsetStore) DeletePersistedGroup(groupID string) error {
	s.groupMu.Lock()
	delete(s.groups, groupID)
	delete(s.pendingGroups, groupID)
	s.pendingGroupDels[groupID] = struct{}{}
	s.groupMu.Unlock()
	s.dirty.Store(true)
	return nil
}

// LoadGroups returns all persisted groups.
func (s *OffsetStore) LoadGroups() map[string]*types.ConsumerGroup {
	s.groupMu.RLock()
	defer s.groupMu.RUnlock()

	result := make(map[string]*types.ConsumerGroup, len(s.groups))
	for id, g := range s.groups {
		result[id] = g
	}
	return result
}

// GetGroup returns a persisted group by ID.
func (s *OffsetStore) GetGroup(groupID string) (*types.ConsumerGroup, bool) {
	s.groupMu.RLock()
	defer s.groupMu.RUnlock()
	g, ok := s.groups[groupID]
	return g, ok
}

// OffsetStore stores consumer group offsets, exactly-once commit IDs, and group
// metadata in Pebble with batched flushes for durability.
type OffsetStore struct {
	db          *pebble.DB
	flushMu     sync.Mutex // serializes periodic flushes, checkpoints and recovery sync
	dataDir     string
	partitionID int32
	dirty       atomic.Bool // Set on write, skip flush when clean
	quit        chan struct{}
	wg          sync.WaitGroup

	// closeMu lets callers that race with Close (an ack or a redelivery scan
	// still in flight at shutdown) fail cleanly; Pebble panics when used after
	// it is closed.
	closeMu sync.RWMutex
	closed  bool
	// closedFlag is set with closed, for readers that only ask.
	closedFlag atomic.Bool

	pendingMu sync.RWMutex
	pending   map[offsetKey]int64 // offset >= 0 is a commit. offset == -2 means deleted.

	// Exactly-once commit dedup: in-memory LRU of recent commit IDs.
	// Protected by commitMu. Capacity ~1M entries per partition.
	commitMu          sync.RWMutex
	recentCommits     map[string]struct{}
	commitQueue       []string            // FIFO for eviction
	pendingCommitIDs  map[string]struct{} // commit IDs waiting to be persisted
	pendingCommitDels map[string]struct{} // commit IDs waiting to be deleted from DB

	groupMu          sync.RWMutex
	groups           map[string]*types.ConsumerGroup
	pendingGroups    map[string][]byte // encoded group records awaiting flush
	pendingGroupDels map[string]struct{}
}

// NewOffsetStore opens (or creates) a Pebble-backed offset store under dataDir
// for the given partitionID. mem sizes its memtables and gives the shared
// cache; it may be nil.
func NewOffsetStore(dataDir string, partitionID int32, mem *pebblemem.Budget) (*OffsetStore, error) {
	// Create data directory
	dir := filepath.Join(dataDir, "consumer_offsets")
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, fmt.Errorf("create offsets dir: %w", err)
	}

	// Open PebbleDB
	opts := &pebble.Options{
		Logger: nil, // Use default logger
	}
	mem.Apply(pebblemem.Offsets, opts)

	db, err := pebble.Open(dir, opts)
	if err != nil {
		return nil, fmt.Errorf("open pebble db: %w", err)
	}

	store := &OffsetStore{
		db:                db,
		dataDir:           dataDir,
		partitionID:       partitionID,
		quit:              make(chan struct{}),
		pending:           make(map[offsetKey]int64),
		recentCommits:     make(map[string]struct{}),
		commitQueue:       make([]string, 0, 1024), // grows with use, up to commitIDCapacity
		pendingCommitIDs:  make(map[string]struct{}),
		pendingCommitDels: make(map[string]struct{}),
		groups:            make(map[string]*types.ConsumerGroup),
		pendingGroups:     make(map[string][]byte),
		pendingGroupDels:  make(map[string]struct{}),
	}

	// Load persisted state so in-memory maps are consistent after restart.
	if err := store.loadPersistedCommitIDs(); err != nil {
		db.Close()
		return nil, fmt.Errorf("load commit ids: %w", err)
	}
	if err := store.loadPersistedGroups(); err != nil {
		db.Close()
		return nil, fmt.Errorf("load groups: %w", err)
	}

	store.startFlushLoop()

	return store, nil
}

func (s *OffsetStore) startFlushLoop() {
	s.wg.Add(1)
	utils.GoSafe("offset-store-flush", func() {
		defer s.wg.Done()
		// 200ms balances durability with throughput: offsets are batched in
		// memory and committed to Pebble without an immediate fsync, then
		// periodically flushed to disk. Consumer offsets are recoverable via
		// replay if the process crashes within this window.
		ticker := time.NewTicker(200 * time.Millisecond)
		defer ticker.Stop()

		for {
			select {
			case <-ticker.C:
				// Only flush if something was written since last flush
				if s.dirty.CompareAndSwap(true, false) {
					if err := s.flushPending(); err != nil {
						fmt.Printf("[OFFSET_STORE] Pending state flush failed: %v\n", err)
					}
				}
			case <-s.quit:
				return
			}
		}
	})
}

func (s *OffsetStore) loadPersistedCommitIDs() error {
	s.commitMu.Lock()
	defer s.commitMu.Unlock()

	iter, err := s.db.NewIter(&pebble.IterOptions{
		LowerBound: []byte(commitIDKeyPrefix),
		UpperBound: prefixEnd(commitIDKeyPrefix),
	})
	if err != nil {
		return err
	}
	defer iter.Close()

	type entry struct {
		id string
		ts int64
	}
	var entries []entry
	for iter.First(); iter.Valid(); iter.Next() {
		key := string(iter.Key())
		id := key[len(commitIDKeyPrefix):]
		if id == "" {
			continue
		}
		ts := parseCommitIDValue(iter.Value())
		entries = append(entries, entry{id: id, ts: ts})
	}
	if err := iter.Error(); err != nil {
		return err
	}

	// Keep only the most recent commitIDCapacity entries by timestamp.
	if len(entries) > commitIDCapacity {
		sort.Slice(entries, func(i, j int) bool { return entries[i].ts < entries[j].ts })
		for _, e := range entries[:len(entries)-commitIDCapacity] {
			s.pendingCommitDels[e.id] = struct{}{}
		}
		entries = entries[len(entries)-commitIDCapacity:]
	}

	for _, e := range entries {
		s.recentCommits[e.id] = struct{}{}
		s.commitQueue = append(s.commitQueue, e.id)
	}
	return nil
}

// loadPersistedGroups reads every stored group record. A record that cannot be
// read or decoded is an error, and the partition does not open: retention
// keeps an event until every group known to take it has finished it, so a
// group that is left out has events removed that it was never given. Such a
// record used to be skipped without a word.
func (s *OffsetStore) loadPersistedGroups() error {
	s.groupMu.Lock()
	defer s.groupMu.Unlock()

	iter, err := s.db.NewIter(&pebble.IterOptions{
		LowerBound: []byte(groupMetaKeyPrefix),
		UpperBound: prefixEnd(groupMetaKeyPrefix),
	})
	if err != nil {
		return err
	}
	defer iter.Close()

	for iter.First(); iter.Valid(); iter.Next() {
		// The key has the name as the client gave it.
		groupID := string(iter.Key()[len(groupMetaKeyPrefix):])
		data, err := iter.ValueAndErr()
		if err != nil {
			return fmt.Errorf("read the record of consumer group %q: %w", groupID, err)
		}
		var group types.ConsumerGroup
		if err := json.Unmarshal(data, &group); err != nil {
			return fmt.Errorf("the record of consumer group %q in %s does not decode; without it, events the group has not taken could be removed: %w", groupID, filepath.Join(s.dataDir, "consumer_offsets"), err)
		}
		group.GroupID = groupID
		// Rebuild map pointers (json leaves nil maps if empty).
		if group.CommittedOffsets == nil {
			group.CommittedOffsets = make(map[int32]int64)
		}
		if group.MemberOffsets == nil {
			group.MemberOffsets = make(map[string]int64)
		}
		if group.Members == nil {
			group.Members = make(map[string]*types.ConsumerMember)
		}
		s.groups[groupID] = &group
	}
	return iter.Error()
}

func (s *OffsetStore) flushPending() error {
	s.flushMu.Lock()
	defer s.flushMu.Unlock()
	return s.flushPendingLocked()
}

func (s *OffsetStore) flushPendingLocked() error {
	s.pendingMu.Lock()
	toFlush := s.pending
	s.pending = make(map[offsetKey]int64)
	s.pendingMu.Unlock()

	s.commitMu.Lock()
	toCommitIDs := s.pendingCommitIDs
	s.pendingCommitIDs = make(map[string]struct{})
	toCommitDels := s.pendingCommitDels
	s.pendingCommitDels = make(map[string]struct{})
	s.commitMu.Unlock()

	s.groupMu.Lock()
	toGroups := s.pendingGroups
	s.pendingGroups = make(map[string][]byte)
	toGroupDels := s.pendingGroupDels
	s.pendingGroupDels = make(map[string]struct{})
	s.groupMu.Unlock()

	if len(toFlush) == 0 && len(toCommitIDs) == 0 && len(toCommitDels) == 0 && len(toGroups) == 0 && len(toGroupDels) == 0 {
		return nil
	}

	batch := s.db.NewBatch()
	defer batch.Close()

	for k, val := range toFlush {
		dbKey := s.buildKey(k.groupID, k.partitionID)
		if val == -2 {
			_ = batch.Delete(dbKey, pebble.NoSync)
		} else {
			dbValue := s.buildValue(val)
			_ = batch.Set(dbKey, dbValue, pebble.NoSync)
		}
	}

	for id := range toCommitIDs {
		_ = batch.Set(s.commitIDKey(id), commitIDEntryValue(), pebble.NoSync)
	}
	for id := range toCommitDels {
		_ = batch.Delete(s.commitIDKey(id), pebble.NoSync)
	}
	for id, data := range toGroups {
		_ = batch.Set(s.groupMetaKey(id), data, pebble.NoSync)
	}
	for id := range toGroupDels {
		_ = batch.Delete(s.groupMetaKey(id), pebble.NoSync)
	}

	// Sync commit writes pending offsets to Pebble's WAL and fsyncs without
	// forcing an L0 SSTable flush/memtable rotation every 200ms. Pebble flushes
	// memtables naturally when they fill, avoiding thousands of tiny L0 files
	// and C-arena churn per hour while preserving the 200ms durability boundary.
	if err := batch.Commit(pebble.Sync); err != nil {
		return fmt.Errorf("commit pending offset state: %w", err)
	}
	return nil
}

func (s *OffsetStore) syncProgress() error {
	return s.withDB(func(db *pebble.DB) error {
		s.flushMu.Lock()
		defer s.flushMu.Unlock()
		if err := s.flushPendingLocked(); err != nil {
			return err
		}
		return db.LogData(nil, pebble.Sync)
	})
}

// CommitOffset commits an offset for a consumer group.
func (s *OffsetStore) CommitOffset(groupID string, partitionID int32, offset int64) error {
	s.pendingMu.Lock()
	s.pending[offsetKey{groupID: groupID, partitionID: partitionID}] = offset
	s.pendingMu.Unlock()
	s.dirty.Store(true)
	return nil
}

// CommitOffsetExactlyOnce commits an offset with a commit ID for exactly-once semantics.
// Returns true if the commit was applied, false if it was a duplicate.
func (s *OffsetStore) CommitOffsetExactlyOnce(groupID string, partitionID int32, offset int64, commitID string) (bool, error) {
	if commitID == "" {
		// Fall back to at-least-once if no commit ID provided
		return true, s.CommitOffset(groupID, partitionID, offset)
	}

	s.commitMu.Lock()
	if _, exists := s.recentCommits[commitID]; exists {
		s.commitMu.Unlock()
		return false, nil // Duplicate commit ID
	}
	// Check persistent store for commit IDs that fell out of the in-memory cache.
	if _, closer, err := s.db.Get(s.commitIDKey(commitID)); err == nil {
		closer.Close()
		s.recentCommits[commitID] = struct{}{}
		s.commitQueue = append(s.commitQueue, commitID)
		s.evictCommitIDsIfNeededLocked()
		s.commitMu.Unlock()
		return false, nil
	}

	// Record commit ID in memory and queue it for persistence.
	s.recentCommits[commitID] = struct{}{}
	s.commitQueue = append(s.commitQueue, commitID)
	s.pendingCommitIDs[commitID] = struct{}{}
	s.evictCommitIDsIfNeededLocked()
	s.commitMu.Unlock()

	// Persist commit ID with offset
	s.pendingMu.Lock()
	s.pending[offsetKey{groupID: groupID, partitionID: partitionID}] = offset
	s.pendingMu.Unlock()
	s.dirty.Store(true)
	return true, nil
}

func (s *OffsetStore) evictCommitIDsIfNeededLocked() {
	if len(s.commitQueue) <= commitIDCapacity {
		return
	}
	oldest := s.commitQueue[0]
	s.commitQueue[0] = ""
	s.commitQueue = s.commitQueue[1:]
	delete(s.recentCommits, oldest)
	// If the evicted ID was queued to be persisted but not flushed yet, drop it
	// from the insert queue; otherwise schedule a deletion from disk.
	if _, pending := s.pendingCommitIDs[oldest]; pending {
		delete(s.pendingCommitIDs, oldest)
	} else {
		s.pendingCommitDels[oldest] = struct{}{}
	}
}

// GetOffset gets committed offset for a consumer group.
func (s *OffsetStore) GetOffset(groupID string, partitionID int32) (int64, error) {
	key := offsetKey{groupID: groupID, partitionID: partitionID}
	s.pendingMu.RLock()
	val, ok := s.pending[key]
	s.pendingMu.RUnlock()

	if ok {
		if val == -2 {
			return -1, nil // Deletion pending
		}
		return val, nil
	}

	offset := int64(-1) // No committed offset
	err := s.withDB(func(db *pebble.DB) error {
		value, closer, err := db.Get(s.buildKey(groupID, partitionID))
		if err == pebble.ErrNotFound {
			return nil
		}
		if err != nil {
			return err
		}
		defer closer.Close()
		offset, err = s.parseValue(value)
		return err
	})
	if err != nil {
		return 0, fmt.Errorf("get offset: %w", err)
	}
	return offset, nil
}

// DeleteOffset removes the committed offset for groupID on partitionID.
func (s *OffsetStore) DeleteOffset(groupID string, partitionID int32) error {
	s.pendingMu.Lock()
	s.pending[offsetKey{groupID: groupID, partitionID: partitionID}] = -2
	s.pendingMu.Unlock()
	s.dirty.Store(true)
	return nil
}

// buildKey builds storage key
func (s *OffsetStore) buildKey(groupID string, partitionID int32) []byte {
	key := make([]byte, 4+len(groupID)+4)
	offset := 0

	// Partition ID (4 bytes) - FIXED to use binary.BigEndian
	binary.BigEndian.PutUint32(key[offset:], uint32(partitionID))
	offset += 4

	// Group ID
	copy(key[offset:], groupID)
	offset += len(groupID)

	// Separator
	key[offset] = 0

	return key
}

// buildValue builds storage value
func (s *OffsetStore) buildValue(offset int64) []byte {
	value := make([]byte, 8)
	binary.BigEndian.PutUint64(value, uint64(offset))
	return value
}

// parseValue parses storage value
func (s *OffsetStore) parseValue(value []byte) (int64, error) {
	if len(value) < 8 {
		return 0, fmt.Errorf("invalid value size")
	}

	offset := int64(binary.BigEndian.Uint64(value[0:8]))
	return offset, nil
}

// Close flushes pending state and closes the underlying Pebble database.
func (s *OffsetStore) Close() error {
	close(s.quit)
	s.wg.Wait()
	s.flushPending()
	s.closeMu.Lock()
	s.closed = true
	s.closedFlag.Store(true)
	s.closeMu.Unlock()
	return s.db.Close()
}

// isClosed reports whether Close has been called, without waiting for calls
// that are inside withDB.
func (s *OffsetStore) isClosed() bool { return s.closedFlag.Load() }

// deleteProgress removes the stored floors and completion blocks of the
// groups and partitions whose completion prefixes are given.
func (s *OffsetStore) deleteProgress(prefixes []string) error {
	if len(prefixes) == 0 {
		return nil
	}
	return s.withDB(func(db *pebble.DB) error {
		batch := db.NewBatch()
		defer batch.Close()
		for _, prefix := range prefixes {
			// Its blocks, and any records of earlier releases.
			if err := batch.DeleteRange([]byte(prefix), []byte(prefix+":"), nil); err != nil {
				return err
			}
			if err := batch.Delete([]byte(floorKeyPrefix+prefix), nil); err != nil {
				return err
			}
		}
		return batch.Commit(pebble.NoSync)
	})
}

var errOffsetStoreClosed = errors.New("consumer offset store is closed")

// withDB runs fn against the open database, or reports that the store has
// been closed. Close waits for calls that are already inside fn.
func (s *OffsetStore) withDB(fn func(db *pebble.DB) error) error {
	s.closeMu.RLock()
	defer s.closeMu.RUnlock()
	if s.closed || s.db == nil {
		return errOffsetStoreClosed
	}
	return fn(s.db)
}

// Checkpoint creates a PebbleDB checkpoint of the offset store at destDir.
// Pending in-memory commits are flushed before the checkpoint so it is
// consistent with the latest committed offsets.
func (s *OffsetStore) Checkpoint(destDir string) error {
	if err := s.flushPending(); err != nil {
		return err
	}
	if err := s.db.Checkpoint(destDir); err != nil {
		return fmt.Errorf("offset checkpoint: %w", err)
	}
	return nil
}
