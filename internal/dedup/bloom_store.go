package dedup

import (
	"errors"
	"fmt"
	"log"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/internal/metrics"
	"github.com/jatin711-debug/cronos_db_golang/internal/pebblemem"
)

// BloomFilter abstracts bloom-filter backends (pure Go or Rust FFI).
type BloomFilter interface {
	// Add inserts key into the filter.
	Add(key string)
	// MayContain reports whether key might be present (false means definitely not).
	MayContain(key string) bool
	// MayContainBatch checks multiple keys; result[i] corresponds to keys[i].
	MayContainBatch(keys []string) []bool
	// Count returns the approximate number of Add operations.
	Count() uint64
	// Reset clears all bits and counters.
	Reset()
	// MemoryUsageBytes returns approximate memory used by the filter.
	MemoryUsageBytes() uint64
	// Close releases any off-heap resources owned by the filter.
	Close()
}

// GoBloomFilter is a lock-free pure-Go bloom filter for fast dedup negative checks.
type GoBloomFilter struct {
	bits    []uint64
	size    uint64 // Number of bits
	numHash uint64 // Number of hash functions
	count   uint64 // Approximate number of items (atomic)
}

// NewBloomFilter creates a bloom filter sized for expectedItems at targetFPR.
// It prefers the Rust-backed implementation when available and falls back to a
// pure-Go implementation on platforms without cgo or if the Rust filter fails.
func NewBloomFilter(expectedItems uint64, targetFPR float64) BloomFilter {
	// A capacity of zero produces an invalid Rust bloom filter (modulo-by-zero
	// on first use). Use a small minimum so tests that don't set BloomCapacity
	// still get a working filter.
	if expectedItems == 0 {
		expectedItems = 1024
	}
	bf := NewRustBloomFilter(expectedItems, targetFPR)
	if bf == nil {
		return NewGoBloomFilter(expectedItems, targetFPR)
	}
	return bf
}

// NewGoBloomFilter creates a pure-Go bloom filter sized for expectedItems at targetFPR.
func NewGoBloomFilter(expectedItems uint64, targetFPR float64) *GoBloomFilter {
	var bitsPerItem uint64
	if targetFPR <= 0.001 {
		bitsPerItem = 15
	} else if targetFPR <= 0.01 {
		bitsPerItem = 10
	} else {
		bitsPerItem = 8
	}

	size := expectedItems * bitsPerItem
	if size < 1024 {
		size = 1024
	}

	numWords := (size + 63) / 64
	size = numWords * 64

	numHash := uint64(float64(bitsPerItem) * 0.7)
	if numHash < 3 {
		numHash = 3
	}
	if numHash > 7 {
		numHash = 7 // Cap at 7 for performance
	}

	return &GoBloomFilter{
		bits:    make([]uint64, numWords),
		size:    size,
		numHash: numHash,
		count:   0,
	}
}

// fnvHash computes two FNV-1a hashes for double-hashing without allocations.
func fnvHash(key string) (h1, h2 uint64) {
	// FNV-1a for h1
	h1 = 14695981039346656037 // FNV offset basis
	for i := 0; i < len(key); i++ {
		h1 ^= uint64(key[i])
		h1 *= 1099511628211 // FNV prime
	}

	// Different seed for h2
	h2 = 14695981039346656037
	h2 ^= 0xABCDEF // Salt
	h2 *= 1099511628211
	for i := 0; i < len(key); i++ {
		h2 ^= uint64(key[i])
		h2 *= 1099511628211
	}
	return h1, h2
}

// Add inserts key into the bloom filter using lock-free atomic bit sets.
func (bf *GoBloomFilter) Add(key string) {
	h1, h2 := fnvHash(key)

	for i := uint64(0); i < bf.numHash; i++ {
		idx := (h1 + i*h2) % bf.size
		wordIdx := idx / 64
		bitIdx := idx % 64
		mask := uint64(1) << bitIdx

		// Atomic OR - lock-free
		for {
			old := atomic.LoadUint64(&bf.bits[wordIdx])
			if old&mask != 0 {
				break // Already set
			}
			if atomic.CompareAndSwapUint64(&bf.bits[wordIdx], old, old|mask) {
				break
			}
		}
	}
	atomic.AddUint64(&bf.count, 1)
}

// MayContain reports whether key might be in the set (lock-free).
// A false result means the key was definitely never added.
func (bf *GoBloomFilter) MayContain(key string) bool {
	h1, h2 := fnvHash(key)

	for i := uint64(0); i < bf.numHash; i++ {
		idx := (h1 + i*h2) % bf.size
		wordIdx := idx / 64
		bitIdx := idx % 64

		if atomic.LoadUint64(&bf.bits[wordIdx])&(1<<bitIdx) == 0 {
			return false
		}
	}
	return true
}

// MayContainBatch checks multiple keys; result[i] corresponds to keys[i].
func (bf *GoBloomFilter) MayContainBatch(keys []string) []bool {
	results := make([]bool, len(keys))
	for i, key := range keys {
		results[i] = bf.MayContain(key)
	}
	return results
}

// Count returns the approximate number of items added.
func (bf *GoBloomFilter) Count() uint64 {
	return atomic.LoadUint64(&bf.count)
}

// Reset clears all bits and the item counter.
func (bf *GoBloomFilter) Reset() {
	for i := range bf.bits {
		atomic.StoreUint64(&bf.bits[i], 0)
	}
	atomic.StoreUint64(&bf.count, 0)
}

// MemoryUsageBytes returns approximate memory usage of the bit array.
func (bf *GoBloomFilter) MemoryUsageBytes() uint64 {
	return uint64(len(bf.bits)) * 8
}

// Close is a no-op for the Go-heap bloom filter.
func (bf *GoBloomFilter) Close() {}

// BloomPebbleStore combines a bloom filter with PebbleDB for fast-path dedup.
// Negative bloom results skip Pebble reads entirely; positives fall through to
// the durable store. On startup the bloom is rebuilt from Pebble before serving
// the fast path so restart does not break idempotency; until then every check
// goes to Pebble.
type BloomPebbleStore struct {
	bloom  BloomFilter
	pebble *PebbleStore

	// Claims are striped so unrelated message IDs can proceed concurrently,
	// while the check-and-store sequence for the same ID remains atomic.
	claimLocks [64]sync.Mutex
	bloomReady atomic.Bool   // true after startup rebuild completes; never while resting
	resting    atomic.Bool   // true while there is no filter (see Rest); changes under bloomMu
	bloomEpoch atomic.Uint64 // bumped on reset so batch paths reclassify
	rebuildWG  sync.WaitGroup
	// rebuildMu lets one rebuild of the filter run at a time. Two at once
	// would each empty what the other had filled, and the first to finish
	// would declare a filter ready that lacks IDs. It is taken before every
	// other lock.
	rebuildMu sync.Mutex

	// bloomMu protects bloom filter reset from concurrent Add operations.
	// Readers (CheckAndStore) take RLock; reset takes Lock.
	bloomMu sync.RWMutex

	// Stats — atomic for lock-free access
	bloomHits     uint64 // Bloom filter said "definitely not exists"
	bloomFalsePos uint64 // Bloom said "maybe exists" but PebbleDB said "no"
	pebbleHits    uint64 // Actually found in PebbleDB

	// Configuration for bloom filter maintenance
	bloomCapacity       uint64  // Max items before considering reset
	falsePositiveThresh float64 // FPR threshold (e.g., 0.05 = 5%) to trigger a rebuild
}

// NewBloomPebbleStore creates a bloom-accelerated Pebble dedup store.
// expectedItems is the expected number of unique message IDs (e.g. 10_000_000).
// falsePositiveRate is the target bloom FPR (e.g. 0.01 for 1%).
// mem sizes the Pebble database and gives the shared cache; it may be nil.
func NewBloomPebbleStore(dataDir string, partitionID int32, ttlHours int32, expectedItems uint64, falsePositiveRate float64, mem *pebblemem.Budget) (*BloomPebbleStore, error) {
	store, err := NewRestingBloomPebbleStore(dataDir, partitionID, ttlHours, expectedItems, falsePositiveRate, mem)
	if err != nil {
		return nil, err
	}
	store.Wake()
	return store, nil
}

// NewRestingBloomPebbleStore is NewBloomPebbleStore for a store that rests until
// Wake is called (see Rest).
func NewRestingBloomPebbleStore(dataDir string, partitionID int32, ttlHours int32, expectedItems uint64, falsePositiveRate float64, mem *pebblemem.Budget) (*BloomPebbleStore, error) {
	// Create underlying PebbleDB store
	pebble, err := NewPebbleStore(dataDir, partitionID, ttlHours, mem)
	if err != nil {
		return nil, err
	}

	// The filter is built when the first ID is claimed; see lazyBloom.
	bloom := newLazyBloom(func() BloomFilter { return NewBloomFilter(expectedItems, falsePositiveRate) })

	store := &BloomPebbleStore{
		bloom:               bloom,
		pebble:              pebble,
		bloomCapacity:       expectedItems,
		falsePositiveThresh: 0.05, // 5% FPR threshold triggers reset
	}
	store.resting.Store(true)
	return store, nil
}

// Rest frees the filter. It is for the store of a partition that this node
// follows: message IDs are recorded there, a great many of them, but no publish
// asks about one before the node leads. A filter takes over a hundred megabytes
// at the default capacity, and a node follows more partitions than it leads.
//
// A resting store answers from Pebble. Neither Rest nor Wake waits for a claim
// or for the disk.
func (s *BloomPebbleStore) Rest() {
	s.bloomMu.Lock()
	rested := s.resting.Swap(true)
	if s.bloomReady.Swap(false) {
		s.resetCounters()
	}
	s.bloomEpoch.Add(1)
	s.bloomMu.Unlock()
	if rested {
		return
	}
	s.rebuildWG.Add(1)
	go func() {
		defer s.rebuildWG.Done()
		s.rebuildMu.Lock() // a rebuild that is running sees that it is not wanted
		defer s.rebuildMu.Unlock()
		// A claim that has begun with the filter ends with it.
		for i := range s.claimLocks {
			s.claimLocks[i].Lock()
			defer s.claimLocks[i].Unlock()
		}
		s.bloomMu.Lock()
		defer s.bloomMu.Unlock()
		if filter, ok := s.bloom.(*lazyBloom); ok && s.resting.Load() {
			filter.Release()
		}
	}()
}

// Wake has the filter built again, in the background. Until it is there every
// check goes to Pebble, as after a restart.
func (s *BloomPebbleStore) Wake() {
	s.bloomMu.Lock()
	rested := s.resting.Swap(false)
	s.bloomMu.Unlock()
	if !rested {
		return
	}
	s.rebuildWG.Add(1)
	go s.rebuildBloom()
}

// resetCounters forgets what is known of a filter that is given up.
func (s *BloomPebbleStore) resetCounters() {
	atomic.StoreUint64(&s.bloomHits, 0)
	atomic.StoreUint64(&s.bloomFalsePos, 0)
	atomic.StoreUint64(&s.pebbleHits, 0)
}

// addToFilter publishes IDs that are in Pebble, or that a claim is about to put
// there. A resting store has no filter to add them to, and its next one is
// filled from Pebble: from a snapshot taken after Wake, and after every claim
// that was under way has ended.
func (s *BloomPebbleStore) addToFilter(ids ...string) {
	s.bloomMu.Lock()
	defer s.bloomMu.Unlock()
	if s.resting.Load() {
		return
	}
	for _, id := range ids {
		s.bloom.Add(id)
	}
}

const bloomClaimStripeCount = 64

func bloomClaimStripe(key string) int {
	h := uint32(2166136261)
	for i := 0; i < len(key); i++ {
		h ^= uint32(key[i])
		h *= 16777619
	}
	return int(h % bloomClaimStripeCount)
}

func (s *BloomPebbleStore) lockClaimStripes(keys []string) []int {
	var used [bloomClaimStripeCount]bool
	for _, key := range keys {
		used[bloomClaimStripe(key)] = true
	}
	stripes := make([]int, 0, bloomClaimStripeCount)
	for i := range bloomClaimStripeCount {
		if used[i] {
			s.claimLocks[i].Lock()
			stripes = append(stripes, i)
		}
	}
	return stripes
}

func (s *BloomPebbleStore) unlockClaimStripes(stripes []int) {
	for i := len(stripes) - 1; i >= 0; i-- {
		s.claimLocks[stripes[i]].Unlock()
	}
}

// rebuildBloom fills the filter of a store that was just opened, so that a
// restart does not treat every existing ID as new.
//
// Claims used to wait for the whole of it. On a store with many IDs that is
// seconds of reading, and the start of the partition, which records IDs too,
// waited as well.
func (s *BloomPebbleStore) rebuildBloom() {
	defer s.rebuildWG.Done()
	s.refreshBloom()
}

// CheckAndStore claims messageID using the bloom filter as a fast negative path,
// falling through to Pebble when the bloom reports a possible hit.
func (s *BloomPebbleStore) CheckAndStore(messageID string, offset int64) (bool, error) {
	stripe := bloomClaimStripe(messageID)
	s.claimLocks[stripe].Lock()
	defer s.claimLocks[stripe].Unlock()

	start := time.Now()
	path := "bloom_fast"
	defer func() {
		metrics.ObserveDedupCheck(strconv.FormatInt(int64(s.pebble.partitionID), 10), path, time.Since(start))
	}()

	// Until a rebuild completes, always consult Pebble. A false bloom result
	// during this window would overwrite an ID that already exists on disk and
	// break idempotency. The ID goes into the filter first: a rebuild running
	// alongside has already taken its snapshot of Pebble and will not see it.
	if !s.bloomReady.Load() {
		path = "pebble_rebuild"
		s.addToFilter(messageID)
		exists, err := s.pebble.CheckAndStore(messageID, offset)
		if exists {
			atomic.AddUint64(&s.pebbleHits, 1)
		}
		return exists, err
	}

	// Fast path: use a shared read lock for the common Bloom lookup, then
	// upgrade and recheck before adding. This keeps unrelated IDs concurrent
	// without allowing a reset to invalidate a negative decision.
	s.bloomMu.RLock()
	mayExist := s.bloom.MayContain(messageID)
	s.bloomMu.RUnlock()
	if !mayExist {
		s.bloomMu.Lock()
		if !s.bloom.MayContain(messageID) {
			s.bloom.Add(messageID)
			s.bloomMu.Unlock()
			atomic.AddUint64(&s.bloomHits, 1)

			// Store in PebbleDB directly (skip check since bloom said it's new)
			if err := s.pebble.StoreOnly(messageID, offset); err != nil {
				return false, err
			}
			return false, nil
		}
		s.bloomMu.Unlock()
	}

	// Slow path: bloom filter says "maybe exists", must check PebbleDB
	path = "pebble_slow"
	exists, err := s.pebble.CheckAndStore(messageID, offset)
	if err != nil {
		return false, err
	}

	if exists {
		atomic.AddUint64(&s.pebbleHits, 1)
	} else {
		atomic.AddUint64(&s.bloomFalsePos, 1)
		// Add to bloom filter since it's new
		s.bloomMu.Lock()
		s.bloom.Add(messageID)
		s.bloomMu.Unlock()
	}

	return exists, nil
}

// CheckAndStoreBatch checks multiple message IDs for duplicates in a single pass.
// Returns a slice of booleans where true means the message is a duplicate.
// This is significantly faster than calling CheckAndStore per-event because:
// 1. Bloom filter checks are batched (better CPU cache utilization)
// 2. PebbleDB writes are batched into a single commit
// 3. Bloom filter adds are batched under a single lock acquisition
//
// When it fails, none of the IDs is claimed by it: the caller cannot tell
// which were, and would publish none of them.
func (s *BloomPebbleStore) CheckAndStoreBatch(messageIDs []string, offsets []int64) ([]bool, error) {
	if len(messageIDs) != len(offsets) {
		return nil, fmt.Errorf("message ID/offset length mismatch: %d != %d", len(messageIDs), len(offsets))
	}
	if len(messageIDs) == 0 {
		return []bool{}, nil
	}

	stripes := s.lockClaimStripes(messageIDs)
	defer s.unlockClaimStripes(stripes)

	results := make([]bool, len(messageIDs))
	uniqueResults := make([]bool, 0, len(messageIDs))
	uniqueIDs := make([]string, 0, len(messageIDs))
	uniqueOffsets := make([]int64, 0, len(messageIDs))
	firstIndex := make([]int, 0, len(messageIDs))
	seen := make(map[string]int, len(messageIDs))
	for i, id := range messageIDs {
		if _, exists := seen[id]; exists {
			// The first occurrence claims the ID; subsequent occurrences in the
			// same request are duplicates even before touching Pebble.
			results[i] = true
			continue
		}
		seen[id] = i
		uniqueIDs = append(uniqueIDs, id)
		uniqueOffsets = append(uniqueOffsets, offsets[i])
		firstIndex = append(firstIndex, i)
	}

	if !s.bloomReady.Load() {
		s.addToFilter(uniqueIDs...)
		var claimed []string
		for i, id := range uniqueIDs {
			exists, err := s.pebble.CheckAndStore(id, uniqueOffsets[i])
			if err != nil {
				return nil, s.releaseClaims(claimed, err)
			}
			uniqueResults = append(uniqueResults, exists)
			if exists {
				atomic.AddUint64(&s.pebbleHits, 1)
			} else {
				claimed = append(claimed, id)
			}
		}
		for i, original := range firstIndex {
			results[original] = uniqueResults[i]
		}
		return results, nil
	}

	// Phase 1: Batch Bloom checks use a shared lock. The epoch check below
	// revalidates the classification if a concurrent maintenance reset occurs.
	s.bloomMu.RLock()
	bloomEpoch := s.bloomEpoch.Load()
	bloomResults := s.bloom.MayContainBatch(uniqueIDs)
	s.bloomMu.RUnlock()

	// Separate into "definitely new" and "maybe exists" buckets
	classify := func(results []bool) (newIndices, maybeIndices []int) {
		for i, mayExist := range results {
			if !mayExist {
				newIndices = append(newIndices, i)
			} else {
				maybeIndices = append(maybeIndices, i)
			}
		}
		return newIndices, maybeIndices
	}
	newIndices, maybeIndices := classify(bloomResults)

	// Batch add all "definitely new" to bloom while holding the exclusive lock.
	s.bloomMu.Lock()
	if s.bloomEpoch.Load() != bloomEpoch {
		newIndices, maybeIndices = classify(s.bloom.MayContainBatch(uniqueIDs))
	}
	for _, idx := range newIndices {
		s.bloom.Add(uniqueIDs[idx])
	}
	atomic.AddUint64(&s.bloomHits, uint64(len(newIndices)))
	s.bloomMu.Unlock()
	uniqueResults = make([]bool, len(uniqueIDs))

	// Phase 2: Check PebbleDB for "maybe exists" items (outside bloom lock)
	var claimed []string
	for _, idx := range maybeIndices {
		exists, err := s.pebble.CheckAndStore(uniqueIDs[idx], uniqueOffsets[idx])
		if err != nil {
			return nil, s.releaseClaims(claimed, err)
		}
		uniqueResults[idx] = exists
		if exists {
			atomic.AddUint64(&s.pebbleHits, 1)
		} else {
			claimed = append(claimed, uniqueIDs[idx])
			atomic.AddUint64(&s.bloomFalsePos, 1)
			// It's new - add to bloom
			s.bloomMu.Lock()
			s.bloom.Add(uniqueIDs[idx])
			s.bloomMu.Unlock()
		}
	}

	// Phase 3: Batch store all "definitely new" items in PebbleDB
	if len(newIndices) > 0 {
		if err := s.pebble.StoreBatch(uniqueIDs, uniqueOffsets, newIndices); err != nil {
			return nil, s.releaseClaims(claimed, err)
		}
	}
	for i, original := range firstIndex {
		results[original] = uniqueResults[i]
	}

	return results, nil
}

// releaseClaims takes back the claims a batch made before cause ended it, and
// returns cause. The caller holds the claim stripes of these IDs, so nobody
// else has claimed them since. IDs it found already recorded are not claims of
// the batch, and stay.
func (s *BloomPebbleStore) releaseClaims(claimed []string, cause error) error {
	if err := s.pebble.RollbackClaim(claimed); err != nil {
		return errors.Join(cause, fmt.Errorf("release %d claims of the failed batch: %w", len(claimed), err))
	}
	return cause
}

// RollbackBatch removes newly-claimed message IDs from the underlying Pebble
// store so that a client retry after a failed durable write is not rejected as a
// duplicate. The bloom filter bits are intentionally left set: bloom removal is
// not possible, but a stale bit is harmless because it only forces the next check
// of that ID down the Pebble slow path, where it will correctly be found absent
// and treated as new. Claim stripes are held in the same order as the check path
// (stripes -> Pebble claim lock) to avoid interleaving with a concurrent claim.
func (s *BloomPebbleStore) RollbackBatch(messageIDs []string) error {
	if len(messageIDs) == 0 {
		return nil
	}
	stripes := s.lockClaimStripes(messageIDs)
	defer s.unlockClaimStripes(stripes)
	return s.pebble.RollbackClaim(messageIDs)
}

// DeleteIf removes messageID only while its stored offset is still stored. As
// with RollbackBatch, the bloom bit stays set and only costs a Pebble lookup.
func (s *BloomPebbleStore) DeleteIf(messageID string, stored int64) (bool, error) {
	stripe := bloomClaimStripe(messageID)
	s.claimLocks[stripe].Lock()
	defer s.claimLocks[stripe].Unlock()
	return s.pebble.DeleteIf(messageID, stored)
}

// GetOffset returns the stored WAL offset for messageID, using the bloom fast path.
func (s *BloomPebbleStore) GetOffset(messageID string) (int64, bool, error) {
	if !s.bloomReady.Load() {
		return s.pebble.GetOffset(messageID)
	}
	// Fast path: bloom filter says "definitely not exists". Readiness is
	// checked again under the lock: a rebuild empties the filter under it.
	s.bloomMu.RLock()
	if s.bloomReady.Load() && !s.bloom.MayContain(messageID) {
		s.bloomMu.RUnlock()
		return 0, false, nil
	}
	s.bloomMu.RUnlock()

	// Check PebbleDB
	return s.pebble.GetOffset(messageID)
}

// Exists reports whether messageID is recorded, using the bloom fast path.
func (s *BloomPebbleStore) Exists(messageID string) (bool, error) {
	if !s.bloomReady.Load() {
		return s.pebble.Exists(messageID)
	}
	// Fast path: bloom filter says "definitely not exists". Readiness is
	// checked again under the lock: a rebuild empties the filter under it.
	s.bloomMu.RLock()
	if s.bloomReady.Load() && !s.bloom.MayContain(messageID) {
		s.bloomMu.RUnlock()
		return false, nil
	}
	s.bloomMu.RUnlock()

	// Check PebbleDB
	return s.pebble.Exists(messageID)
}

// GetTimestamp returns the creation time for messageID, using the bloom fast path.
func (s *BloomPebbleStore) GetTimestamp(messageID string) (time.Time, bool, error) {
	if !s.bloomReady.Load() {
		return s.pebble.GetTimestamp(messageID)
	}
	// Fast path: bloom filter says "definitely not exists". Readiness is
	// checked again under the lock: a rebuild empties the filter under it.
	s.bloomMu.RLock()
	if s.bloomReady.Load() && !s.bloom.MayContain(messageID) {
		s.bloomMu.RUnlock()
		return time.Time{}, false, nil
	}
	s.bloomMu.RUnlock()

	// Check PebbleDB
	return s.pebble.GetTimestamp(messageID)
}

// Put inserts or overwrites an entry in Pebble, then publishes the bloom bit.
func (s *BloomPebbleStore) Put(messageID string, offset int64, createdTS int64) error {
	if err := s.pebble.Put(messageID, offset, createdTS); err != nil {
		return err
	}
	s.addToFilter(messageID)
	return nil
}

// PutBatch persists accepted offsets before publishing their Bloom bits.
func (s *BloomPebbleStore) PutBatch(messageIDs []string, offsets, createdTS []int64) error {
	if len(messageIDs) != len(offsets) || len(messageIDs) != len(createdTS) {
		return fmt.Errorf("dedup completion batch lengths differ")
	}
	if len(messageIDs) == 0 {
		return nil
	}
	stripes := s.lockClaimStripes(messageIDs)
	defer s.unlockClaimStripes(stripes)
	if err := s.pebble.PutBatch(messageIDs, offsets, createdTS); err != nil {
		return err
	}
	s.addToFilter(messageIDs...)
	return nil
}

// PruneExpired removes expired Pebble entries and, when the filter has become
// too full to be useful, rebuilds it from the entries that are left.
func (s *BloomPebbleStore) PruneExpired() (int, error) {
	// Prune expired entries from PebbleDB
	count, err := s.pebble.PruneExpired()
	if err != nil {
		return count, err
	}
	if s.bloomSaturated() {
		s.refreshBloom()
	}
	return count, nil
}

// minFalsePositiveSample is how many checks of absent IDs the filter must have
// answered before its false-positive rate is judged.
const minFalsePositiveSample = 10_000

// bloomSaturated reports whether the filter answers "maybe" for absent IDs
// more often than falsePositiveThresh. Bits are never cleared as IDs expire, so
// a filter fills up with every ID claimed since it was built.
//
// The rate is false positives over all checks of absent IDs: the true
// negatives (bloomHits) and the false positives. It used to be taken over the
// "maybe" answers only. With ordinary traffic, whose IDs are almost all new,
// nearly every "maybe" is false, so that ratio was close to 1 and the filter
// was judged full once about a thousand of them had been seen.
func (s *BloomPebbleStore) bloomSaturated() bool {
	falsePos := atomic.LoadUint64(&s.bloomFalsePos)
	absent := atomic.LoadUint64(&s.bloomHits) + falsePos
	if absent < minFalsePositiveSample {
		return false
	}
	return float64(falsePos)/float64(absent) > s.falsePositiveThresh
}

// CheckAndResetBloom rebuilds the filter if its false-positive rate is too high.
func (s *BloomPebbleStore) CheckAndResetBloom() {
	if s.bloomSaturated() {
		s.refreshBloom()
	}
}

// ResetBloom rebuilds the filter from the IDs the store holds now.
func (s *BloomPebbleStore) ResetBloom() {
	s.refreshBloom()
}

// refreshBloom empties the filter and fills it again from Pebble, which drops
// the bits of expired IDs.
//
// Emptying it is not enough. The fast path takes "not in the filter" for "not
// stored", so an empty filter had every ID still within its TTL claimed again
// as new and the earlier record overwritten: a retried publish was accepted a
// second time. Until the filter holds what Pebble holds, bloomReady is false
// and every check goes to Pebble.
//
// Claims are stopped only while the filter is emptied and a snapshot of Pebble
// is taken, not for the scan. One that finished before has its ID in the
// snapshot or in the pending buffer, which is read with it; one that runs
// after adds its ID to the filter itself (see CheckAndStore).
//
// The scan also drops claims abandoned by an earlier run (see
// PebbleStore.isAbandonedClaim), which is of use when the store was just
// opened. Until it has, claiming such an ID replaces the claim.
func (s *BloomPebbleStore) refreshBloom() {
	s.rebuildMu.Lock()
	defer s.rebuildMu.Unlock()
	for i := 0; i < bloomClaimStripeCount; i++ {
		s.claimLocks[i].Lock()
	}
	unlockClaims := func() {
		s.pebble.claimMu.Unlock()
		for i := bloomClaimStripeCount - 1; i >= 0; i-- {
			s.claimLocks[i].Unlock()
		}
	}
	s.pebble.claimMu.Lock()
	s.bloomMu.Lock()
	if s.resting.Load() {
		s.bloomMu.Unlock()
		unlockClaims()
		return
	}
	if s.bloomReady.Swap(false) {
		// At the start there was no filter, and claims have been counted
		// meanwhile.
		s.resetCounters()
	}
	s.bloom.Reset()
	// IDs that are recorded while the store rests are in no filter. If it has
	// rested since this moment, this one lacks them, even when it is awake
	// again by now: the rebuild that Wake began fills another.
	epoch := s.bloomEpoch.Add(1)
	s.bloomMu.Unlock()
	iter, iterErr := s.pebble.db.NewIter(nil)
	s.pebble.pendingMu.RLock()
	pending := make([]string, 0, len(s.pebble.pending))
	for key := range s.pebble.pending {
		pending = append(pending, key)
	}
	s.pebble.pendingMu.RUnlock()
	unlockClaims()
	if iterErr != nil {
		// Checks keep going to Pebble, which is correct, until a later
		// refresh succeeds.
		log.Printf("[DEDUP-%d] bloom rebuild iterator failed; checking every ID in Pebble: %v", s.pebble.partitionID, iterErr)
		return
	}
	defer iter.Close()

	const addBatch = 4096
	keys := make([]string, 0, addBatch)
	add := func() {
		s.addToFilter(keys...)
		keys = keys[:0]
	}
	var abandoned [][]byte
	for iter.First(); iter.Valid(); iter.Next() {
		if s.pebble.isAbandonedClaim(iter.Value()) {
			abandoned = append(abandoned, append([]byte(nil), iter.Key()...))
			continue
		}
		keys = append(keys, string(iter.Key()))
		if len(keys) == addBatch {
			if s.bloomEpoch.Load() != epoch {
				return
			}
			add()
		}
	}
	keys = append(keys, pending...)
	add()
	if err := iter.Error(); err != nil {
		log.Printf("[DEDUP-%d] bloom rebuild failed; checking every ID in Pebble: %v", s.pebble.partitionID, err)
		return
	}
	if len(abandoned) > 0 {
		dropped, err := s.pebble.dropAbandoned(abandoned)
		if err != nil {
			log.Printf("[DEDUP-%d] dropping %d abandoned claims failed: %v", s.pebble.partitionID, len(abandoned), err)
		} else {
			log.Printf("[DEDUP-%d] dropped %d claims abandoned by an earlier run", s.pebble.partitionID, dropped)
		}
	}
	s.bloomMu.Lock()
	if s.bloomEpoch.Load() == epoch {
		s.bloomReady.Store(true)
	}
	s.bloomMu.Unlock()
}

// GetStats returns Pebble stats merged with bloom hit/false-positive counters.
func (s *BloomPebbleStore) GetStats() (*DedupStats, error) {
	stats, err := s.pebble.GetStats()
	if err != nil {
		return nil, err
	}
	s.addCounters(stats)
	return stats, nil
}

// Counters returns the bloom counters without counting the stored IDs.
func (s *BloomPebbleStore) Counters() *DedupStats {
	stats := s.pebble.Counters()
	s.addCounters(stats)
	return stats
}

func (s *BloomPebbleStore) addCounters(stats *DedupStats) {
	stats.BloomHits = atomic.LoadUint64(&s.bloomHits)
	stats.BloomFalsePositives = atomic.LoadUint64(&s.bloomFalsePos)
	stats.PebbleHits = atomic.LoadUint64(&s.pebbleHits)
	s.bloomMu.RLock()
	defer s.bloomMu.RUnlock()
	stats.BloomMemoryBytes = s.bloom.MemoryUsageBytes()
	stats.BloomCount = s.bloom.Count()
}

// Close waits for bloom rebuild, releases the bloom filter, and closes Pebble.
func (s *BloomPebbleStore) Close() error {
	s.rebuildWG.Wait()
	if s.bloom != nil {
		s.bloom.Close()
	}
	return s.pebble.Close()
}

// Checkpoint creates a PebbleDB checkpoint of the underlying Pebble store at
// destDir. The bloom filter is not captured; it will be rebuilt from the Pebble
// state on the restored node.
func (s *BloomPebbleStore) Checkpoint(destDir string) error {
	return s.pebble.Checkpoint(destDir)
}
