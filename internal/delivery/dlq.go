package delivery

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"github.com/jatin711-debug/cronos_db_golang/pkg/utils"
)

// DLQEntry is a durable record of a delivery that exhausted retries (or a tombstone).
type DLQEntry struct {
	// Event is the failed event payload (nil on tombstone records).
	Event *types.Event `json:"event"`
	// DeliveryID correlates this entry with the original delivery attempt.
	DeliveryID string `json:"delivery_id"`
	// Attempts is how many delivery attempts were made before DLQ.
	Attempts int32 `json:"attempts"`
	// LastError describes the final failure reason.
	LastError string `json:"last_error"`
	// FailedAt is when the entry (or tombstone) was written (Unix ms).
	FailedAt int64 `json:"failed_at"`
	// Subscriber is the subscription ID that failed, if known.
	Subscriber string `json:"subscriber"`
	// PartitionID is the event's partition.
	PartitionID int32 `json:"partition_id"`
	// Tombstone marks a log entry that deletes/retracts a prior DLQ entry with
	// the same DeliveryID. It is used by Remove/Retry so the action survives a
	// restart; load() skips the original entry when a tombstone is present.
	Tombstone bool `json:"tombstone,omitempty"`
}

// EntryCipher encrypts dead-letter entries at rest. storage.SegmentCipher,
// which also encrypts the event log, implements it.
type EntryCipher interface {
	Encrypt(plaintext []byte) ([]byte, error)
	Decrypt(ciphertext []byte) ([]byte, error)
}

// sealedPrefix marks an encrypted entry. An entry without it is plain JSON:
// one written before encryption was switched on, which is still read.
var sealedPrefix = []byte("\x00CRNDLQE1")

// DeadLetterQueue stores failed deliveries in memory and on append-only segments.
// Remove/Retry append tombstones so actions survive restart; a background
// retry worker can re-drive entries via a registered callback.
type DeadLetterQueue struct {
	mu      sync.RWMutex
	entries []*DLQEntry
	dataDir string
	maxSize int // max in-memory entries; oldest are dropped on overflow
	writer  *DLQSegmentWriter
	// cipher encrypts entries when the node encrypts at rest; nil otherwise.
	cipher EntryCipher
	// damage is what could not be read when the queue was opened.
	damage     DLQDamage
	version    atomic.Uint64 // replication reads this without waiting for compaction
	duplicates bool          // duplicate records found on disk during recovery
	seen       map[[32]byte]struct{}
	removed    map[string]bool

	// Background retry worker
	retryQuit chan struct{}
	retryWG   sync.WaitGroup
	retryFn   func(entry *DLQEntry) // callback to re-queue for delivery
}

// NewDeadLetterQueue creates a DLQ under dataDir/dlq, loading existing segments.
// A non-positive maxSize defaults to 10000 in-memory entries.
func NewDeadLetterQueue(dataDir string, maxSize int) (*DeadLetterQueue, error) {
	return NewEncryptedDeadLetterQueue(dataDir, maxSize, nil)
}

// NewEncryptedDeadLetterQueue is NewDeadLetterQueue for a node that encrypts
// at rest. A dead-lettered event is stored whole, payload included, so the
// queue's files are encrypted with the same key as the event log. cipher may
// be nil, which stores entries in the clear.
//
// It fails rather than start empty when existing entries cannot be read: with
// the wrong key, or without one for entries that are encrypted.
func NewEncryptedDeadLetterQueue(dataDir string, maxSize int, cipher EntryCipher) (*DeadLetterQueue, error) {
	dlqDir := filepath.Join(dataDir, "dlq")
	if err := os.MkdirAll(dlqDir, 0755); err != nil {
		return nil, fmt.Errorf("create dlq dir: %w", err)
	}

	if maxSize <= 0 {
		maxSize = 10000 // Default max entries
	}

	writer, err := NewDLQSegmentWriter(dlqDir)
	if err != nil {
		return nil, fmt.Errorf("create dlq segment writer: %w", err)
	}

	dlq := &DeadLetterQueue{
		entries: make([]*DLQEntry, 0),
		dataDir: dlqDir,
		maxSize: maxSize,
		writer:  writer,
		cipher:  cipher,
	}

	// Load existing entries from segments. Starting empty after a failure
	// would hide every dead-lettered event behind a queue that looks healthy.
	if err := dlq.load(); err != nil {
		_ = writer.Close()
		return nil, fmt.Errorf("load dead-letter queue in %s: %w", dlqDir, err)
	}
	if d := dlq.damage; d.CorruptRecords > 0 || d.UnreadableBytes > 0 {
		log.Printf("[DLQ] %s: %d corrupt records skipped and %d bytes unreadable in %v; the files are left as they are",
			dlqDir, d.CorruptRecords, d.UnreadableBytes, d.Files)
	}

	return dlq, nil
}

// seal prepares an entry for the segment file.
func (d *DeadLetterQueue) seal(data []byte) ([]byte, error) {
	if d.cipher == nil {
		return data, nil
	}
	sealed, err := d.cipher.Encrypt(data)
	if err != nil {
		return nil, fmt.Errorf("encrypt dlq entry: %w", err)
	}
	return append(append(make([]byte, 0, len(sealedPrefix)+len(sealed)), sealedPrefix...), sealed...), nil
}

// unseal reverses seal. Entries written in the clear are returned as they are.
func (d *DeadLetterQueue) unseal(record []byte) ([]byte, error) {
	if !bytes.HasPrefix(record, sealedPrefix) {
		return record, nil
	}
	if d.cipher == nil {
		return nil, fmt.Errorf("the queue holds encrypted entries, and no encryption key is configured")
	}
	data, err := d.cipher.Decrypt(record[len(sealedPrefix):])
	if err != nil {
		return nil, fmt.Errorf("decrypt dlq entry (wrong encryption key?): %w", err)
	}
	return data, nil
}

// Add records a failed delivery in memory and appends it to the segment log.
func (d *DeadLetterQueue) Add(event *types.Event, deliveryID string, attempts int32, lastError string, subscriber string) error {
	d.mu.Lock()
	defer d.mu.Unlock()

	entry := &DLQEntry{
		Event:       event,
		DeliveryID:  deliveryID,
		Attempts:    attempts,
		LastError:   lastError,
		FailedAt:    time.Now().UnixMilli(),
		Subscriber:  subscriber,
		PartitionID: event.GetPartitionId(),
	}

	return d.appendEntry(entry)
}

// Get returns a copy of all in-memory DLQ entries.
func (d *DeadLetterQueue) Get() []*DLQEntry {
	d.mu.RLock()
	defer d.mu.RUnlock()

	entries := make([]*DLQEntry, len(d.entries))
	copy(entries, d.entries)
	return entries
}

// GetByPartition returns in-memory DLQ entries for the given partition.
func (d *DeadLetterQueue) GetByPartition(partitionID int32) []*DLQEntry {
	d.mu.RLock()
	defer d.mu.RUnlock()

	var entries []*DLQEntry
	for _, entry := range d.entries {
		if entry.PartitionID == partitionID {
			entries = append(entries, entry)
		}
	}
	return entries
}

// Remove removes an entry from the DLQ by appending a tombstone record.
func (d *DeadLetterQueue) Remove(deliveryID string) error {
	d.mu.Lock()
	defer d.mu.Unlock()

	for _, entry := range d.entries {
		if entry.DeliveryID == deliveryID {
			return d.writeTombstone(entry)
		}
	}
	return fmt.Errorf("entry %s not found", deliveryID)
}

// Retry moves an entry back to the delivery queue and appends a tombstone
// record so the entry is not reloaded after a restart.
func (d *DeadLetterQueue) Retry(deliveryID string) (*DLQEntry, error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	for _, entry := range d.entries {
		if entry.DeliveryID == deliveryID {
			// Remove from DLQ
			if err := d.writeTombstone(entry); err != nil {
				return nil, err
			}
			return entry, nil
		}
	}
	return nil, fmt.Errorf("entry %s not found", deliveryID)
}

// writeTombstone appends a tombstone record for the given delivery ID to the
// segment log. This makes Remove/Retry durable across restarts.
func (d *DeadLetterQueue) writeTombstone(entry *DLQEntry) error {
	tombstone := &DLQEntry{
		DeliveryID:  entry.DeliveryID,
		PartitionID: entry.PartitionID,
		Event:       &types.Event{Offset: entry.Event.GetOffset(), MessageId: entry.Event.GetMessageId(), PartitionId: entry.PartitionID},
		Tombstone:   true,
		FailedAt:    time.Now().UnixMilli(),
	}
	return d.appendEntry(tombstone)
}

// Checkpoint copies the queue's segment files into destDir for a backup. The
// copy includes the tombstones of removed and retried entries, so a queue
// opened on it holds exactly the entries this one does now.
func (d *DeadLetterQueue) Checkpoint(destDir string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.writer == nil {
		return nil
	}
	return d.writer.Checkpoint(destDir)
}

// Count returns the number of in-memory DLQ entries.
func (d *DeadLetterQueue) Count() int {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return len(d.entries)
}

// Clear durably tombstones all entries, including those evicted from memory.
func (d *DeadLetterQueue) Clear() error {
	d.mu.Lock()
	defer d.mu.Unlock()

	// Keep removals in the journal so disconnected replicas also learn them.
	var cursor types.DeadLetterCursor
	for {
		records, next, done, err := d.writer.readPage(cursor)
		if err != nil {
			return err
		}
		for _, raw := range records {
			data, err := d.unseal(raw)
			if err != nil {
				return err
			}
			var e DLQEntry
			if err := json.Unmarshal(data, &e); err != nil {
				return err
			}
			if !e.Tombstone && !d.isRemoved(&e) {
				if err := d.writeTombstone(&e); err != nil {
					return err
				}
			}
		}
		if done {
			return nil
		}
		cursor = next
	}

}

// load reads DLQ from segment files, filtering out entries whose DeliveryID
// has a tombstone record in the log.
func (d *DeadLetterQueue) load() error {
	if d.writer == nil {
		return nil
	}
	// Replay as we read. The payloads of evicted entries need not remain
	// in memory until the whole journal has been read.
	var malformed int
	damage, err := d.writer.scan(func(record []byte) error {
		data, err := d.unseal(record)
		if err != nil {
			return err
		}
		entry := new(DLQEntry)
		if err := json.Unmarshal(data, entry); err != nil {
			malformed++
			return nil
		}
		canon, err := json.Marshal(entry)
		if err != nil {
			return err
		}
		d.remember(entry, sha256.Sum256(canon))
		return nil
	})
	if err != nil {
		return fmt.Errorf("scan dlq segments: %w", err)
	}
	damage.CorruptRecords += malformed
	d.damage = damage
	return nil
}

// DLQStats summarizes dead-letter queue occupancy and entry ages.
type DLQStats struct {
	// TotalEntries is the number of in-memory DLQ entries.
	TotalEntries int `json:"total_entries"`
	// OldestEntryAge is now minus the oldest entry's FailedAt, in milliseconds.
	OldestEntryAge int64 `json:"oldest_entry_age_ms"`
	// NewestEntryAge is now minus the newest entry's FailedAt, in milliseconds.
	NewestEntryAge int64 `json:"newest_entry_age_ms"`
	// CorruptRecords and UnreadableBytes describe what could not be read from
	// the queue's files when it was opened. Both are zero for a healthy queue.
	CorruptRecords  int   `json:"corrupt_records"`
	UnreadableBytes int64 `json:"unreadable_bytes"`
}

// SetRetryCallback registers a function that will be called for each DLQ entry
// during background retry. The function should attempt to re-deliver the event.
func (d *DeadLetterQueue) SetRetryCallback(fn func(entry *DLQEntry)) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.retryFn = fn
}

// StartRetryWorker starts a background goroutine that retries DLQ entries
// at the given interval. Call StopRetryWorker to shut it down.
func (d *DeadLetterQueue) StartRetryWorker(interval time.Duration) {
	if interval <= 0 {
		return
	}
	d.mu.Lock()
	if d.retryQuit != nil {
		d.mu.Unlock()
		return // Already running
	}
	quit := make(chan struct{})
	d.retryQuit = quit
	d.retryWG.Add(1)
	d.mu.Unlock()

	utils.GoSafe("dlq-retry-worker", func() {
		defer d.retryWG.Done()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		for {
			select {
			case <-ticker.C:
				d.retryAll()
			case <-quit:
				return
			}
		}
	})
}

// StopRetryWorker stops the background retry worker and waits for it to exit.
func (d *DeadLetterQueue) StopRetryWorker() {
	d.mu.Lock()
	if d.retryQuit != nil {
		close(d.retryQuit)
		d.retryQuit = nil
	}
	d.mu.Unlock()
	d.retryWG.Wait()
}

func (d *DeadLetterQueue) retryAll() {
	d.mu.RLock()
	entries := make([]*DLQEntry, len(d.entries))
	copy(entries, d.entries)
	retryFn := d.retryFn
	d.mu.RUnlock()

	if retryFn == nil {
		return
	}

	for _, entry := range entries {
		retryFn(entry)
	}
}

// NeedsCompaction reports reclaimable records or unfinished file cleanup.
// Neither evictions from the bounded cache nor rotation makes records garbage.
// A damaged journal is left untouched so its evidence stays on disk, so only
// pending cleanup of already-superseded files remains actionable.
func (d *DeadLetterQueue) NeedsCompaction() bool {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.writer == nil {
		return false
	}
	if d.damage.CorruptRecords != 0 || d.damage.UnreadableBytes != 0 {
		return len(d.removed) == 0 && !d.duplicates && d.writer.hasObsolete()
	}
	return len(d.removed) != 0 || d.duplicates || d.writer.hasObsolete()
}

// Compact reclaims tombstones and duplicate records. Replicated partitions
// use CompactIfCurrent with the version acknowledged by their followers.
func (d *DeadLetterQueue) Compact() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.compactLocked()
}

// CompactIfCurrent skips the pass if records arrived after the replication
// check. In particular a new tombstone must survive until it too is durable
// on every follower.
func (d *DeadLetterQueue) CompactIfCurrent(version uint64) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.Version() != version {
		return nil
	}
	return d.compactLocked()
}

// RetryCleanup unlinks superseded segment files left behind by an earlier
// committed compaction without rewriting live records or dropping tombstones.
func (d *DeadLetterQueue) RetryCleanup() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.writer == nil || !d.writer.hasObsolete() {
		return nil
	}
	return d.writer.retryCleanup()
}

func (d *DeadLetterQueue) compactLocked() error {
	if d.writer == nil {
		return nil
	}
	if len(d.removed) == 0 && !d.duplicates {
		return d.writer.retryCleanup()
	}
	if d.damage.CorruptRecords != 0 || d.damage.UnreadableBytes != 0 {
		return fmt.Errorf("refusing to compact damaged dlq journal in %s", d.dataDir)
	}

	keptSeen := make(map[[32]byte]struct{}, len(d.entries))
	committed, err := d.writer.compactChecked(func(raw []byte) (bool, error) {
		data, err := d.unseal(raw)
		if err != nil {
			return false, err
		}
		var e DLQEntry
		if err := json.Unmarshal(data, &e); err != nil {
			return false, err
		}
		if e.Tombstone || d.isRemoved(&e) {
			return false, nil
		}
		canon, err := json.Marshal(&e)
		if err != nil {
			return false, err
		}
		key := sha256.Sum256(canon)
		if _, dup := keptSeen[key]; dup {
			return false, nil
		}
		keptSeen[key] = struct{}{}
		return true, nil
	})
	// A failed unlink must be reported, but a successful rename already
	// replaced the journal. Match the state recovery will see.
	if committed {
		d.seen = keptSeen
		d.removed = make(map[string]bool)
		d.duplicates = false
	}
	return err
}

// Close closes the DLQ and releases file handles.
func (d *DeadLetterQueue) Close() error {
	d.StopRetryWorker()
	if d.writer != nil {
		return d.writer.Close()
	}
	return nil
}

// GetStats returns occupancy and age statistics for in-memory DLQ entries.
func (d *DeadLetterQueue) GetStats() *DLQStats {
	d.mu.RLock()
	defer d.mu.RUnlock()

	stats := &DLQStats{
		TotalEntries:    len(d.entries),
		CorruptRecords:  d.damage.CorruptRecords,
		UnreadableBytes: d.damage.UnreadableBytes,
	}

	now := time.Now().UnixMilli()
	if len(d.entries) > 0 {
		stats.OldestEntryAge = now - d.entries[0].FailedAt
		stats.NewestEntryAge = now - d.entries[len(d.entries)-1].FailedAt
	}

	return stats
}
