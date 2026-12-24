package delivery

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

// DLQEntry is a durable record of a delivery that exhausted retries (or a tombstone).
type DLQEntry struct {
	// Event is the failed event. A tombstone has only its offset, message ID and
	// partition.
	Event *types.Event `json:"event"`
	// DeliveryID correlates this entry with the original delivery attempt. It
	// is made of the subscription and the offset, so it can come again.
	DeliveryID string `json:"delivery_id"`
	// Attempts is how many delivery attempts were made before DLQ.
	Attempts int32 `json:"attempts"`
	// LastError describes the final failure reason.
	LastError string `json:"last_error"`
	// FailedAt is when the entry (or tombstone) was written (Unix ms).
	FailedAt int64 `json:"failed_at"`
	// Subscriber is the subscription ID that failed, if known.
	Subscriber string `json:"subscriber"`
	// ConsumerGroup is the group that failed to process the event. Builds up to
	// v1.0.0-rc.1 did not record it.
	ConsumerGroup string `json:"consumer_group,omitempty"`
	// PartitionID is the event's partition.
	PartitionID int32 `json:"partition_id"`
	// Tombstone marks a record that removes an earlier one, so that the removal
	// survives a restart and reaches the replicas.
	Tombstone bool `json:"tombstone,omitempty"`
	// Removes is, on a tombstone, FailedAt of the entry it removes. The
	// tombstones of builds up to v1.0.0-rc.1 lack it, and remove whatever the
	// delivery left behind up to their own FailedAt.
	Removes int64 `json:"removes,omitempty"`
}

// deadLetterID names a dead letter. It is the same on every replica, and does
// not depend on what a build may not have recorded.
type deadLetterID [16]byte

func makeDeadLetterID(e *DLQEntry, failedAt int64) deadLetterID {
	sum := sha256.Sum256(fmt.Appendf(nil, "%s\x00%d\x00%s\x00%d", e.DeliveryID, e.Event.GetOffset(), e.Event.GetMessageId(), failedAt))
	return deadLetterID(sum[:16])
}

// id names the entry, or the one that a tombstone removes.
func (e *DLQEntry) id() deadLetterID {
	if e.Tombstone {
		return makeDeadLetterID(e, e.Removes)
	}
	return makeDeadLetterID(e, e.FailedAt)
}

// ID names the entry for an operator.
func (e *DLQEntry) ID() string {
	id := e.id()
	return hex.EncodeToString(id[:])
}

// Group returns the consumer group that failed to process the event. Entries of
// builds up to v1.0.0-rc.1 have it only in the subscription's ID, which is
// <group>:<partition>:<name>.
func (e *DLQEntry) Group() string {
	if e.ConsumerGroup != "" {
		return e.ConsumerGroup
	}
	group, _, _ := strings.Cut(e.Subscriber, fmt.Sprintf(":%d:", e.PartitionID))
	return group
}

// legacyKeys are the names under which an old tombstone removes the entry: that
// of the event within the delivery, since the events of a batch share its ID,
// and that of the whole delivery.
func (e *DLQEntry) legacyKeys() (event, delivery string) {
	return fmt.Sprintf("%s\x00%d\x00%s", e.DeliveryID, e.Event.GetOffset(), e.Event.GetMessageId()), e.DeliveryID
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

// DeadLetterQueue keeps the deliveries of a partition that failed for good, in
// append-only segments. In memory it has only where each of them is: an event
// can be megabytes, and nobody may look after the queue for a long time.
type DeadLetterQueue struct {
	mu      sync.RWMutex
	dataDir string
	writer  *DLQSegmentWriter
	// cipher encrypts entries when the node encrypts at rest; nil otherwise.
	cipher EntryCipher
	// damage is what could not be read when the queue was opened.
	damage     DLQDamage
	version    atomic.Uint64 // replication reads this without waiting for compaction
	duplicates bool          // duplicate records found on disk during recovery

	// live is where the entries are that were not removed.
	live map[deadLetterID]types.DeadLetterCursor
	// removed names the entries that tombstones removed, until a compaction
	// drops both. removedBefore is the same for the tombstones of builds up to
	// v1.0.0-rc.1: see DLQEntry.legacyKeys, and the time up to which they remove.
	removed       map[deadLetterID]struct{}
	removedBefore map[string]int64
}

// NewDeadLetterQueue opens the queue under dataDir/dlq, or creates it.
func NewDeadLetterQueue(dataDir string) (*DeadLetterQueue, error) {
	return NewEncryptedDeadLetterQueue(dataDir, nil)
}

// NewEncryptedDeadLetterQueue is NewDeadLetterQueue for a node that encrypts
// at rest. A dead-lettered event is stored whole, payload included, so the
// queue's files are encrypted with the same key as the event log. cipher may
// be nil, which stores entries in the clear.
//
// It fails rather than start empty when existing entries cannot be read: with
// the wrong key, or without one for entries that are encrypted.
func NewEncryptedDeadLetterQueue(dataDir string, cipher EntryCipher) (*DeadLetterQueue, error) {
	dlqDir := filepath.Join(dataDir, "dlq")
	if err := os.MkdirAll(dlqDir, 0755); err != nil {
		return nil, fmt.Errorf("create dlq dir: %w", err)
	}

	writer, err := NewDLQSegmentWriter(dlqDir)
	if err != nil {
		return nil, fmt.Errorf("create dlq segment writer: %w", err)
	}

	dlq := &DeadLetterQueue{
		dataDir:       dlqDir,
		writer:        writer,
		cipher:        cipher,
		live:          make(map[deadLetterID]types.DeadLetterCursor),
		removed:       make(map[deadLetterID]struct{}),
		removedBefore: make(map[string]int64),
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

// decode reads a record of the journal.
func (d *DeadLetterQueue) decode(record []byte) (*DLQEntry, error) {
	data, err := d.unseal(record)
	if err != nil {
		return nil, err
	}
	entry := new(DLQEntry)
	if err := json.Unmarshal(data, entry); err != nil {
		return nil, fmt.Errorf("%w: %w", errMalformedEntry, err)
	}
	return entry, nil
}

var errMalformedEntry = errors.New("malformed dead-letter record")

// Add records an event whose delivery failed for good.
func (d *DeadLetterQueue) Add(event *types.Event, deliveryID string, attempts int32, lastError string, subscriber string) error {
	return d.AddDelivery(DLQEntry{DeliveryID: deliveryID, Attempts: attempts, LastError: lastError, Subscriber: subscriber}, []*types.Event{event})
}

// AddDelivery records the events of a delivery that failed for good, as delivery
// describes it, in one synced write.
func (d *DeadLetterQueue) AddDelivery(delivery DLQEntry, events []*types.Event) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	entries := make([]*DLQEntry, len(events))
	now := time.Now().UnixMilli()
	for i, event := range events {
		entry := delivery
		entry.Event, entry.PartitionID, entry.FailedAt = event, event.GetPartitionId(), now
		for d.known(&entry) {
			entry.FailedAt++ // it failed again within the millisecond, or the clock went back
		}
		entries[i] = &entry
	}
	return d.write(entries)
}

// Remove removes the oldest entry of a delivery.
func (d *DeadLetterQueue) Remove(deliveryID string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	var found *DLQEntry
	_, _, err := d.walkLive(types.DeadLetterCursor{}, func(e *DLQEntry) (bool, error) {
		if e.DeliveryID == deliveryID {
			found = e
		}
		return found != nil, nil
	})
	if err != nil {
		return err
	}
	if found == nil {
		return fmt.Errorf("delivery %s: %w", deliveryID, ErrDeadLetterNotFound)
	}
	return d.write([]*DLQEntry{tombstoneOf(found)})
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

// Count returns how many dead letters there are.
func (d *DeadLetterQueue) Count() int {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return len(d.live)
}

// load reads the journal and notes where the entries are.
func (d *DeadLetterQueue) load() error {
	var malformed int
	damage, err := d.writer.scan(func(at types.DeadLetterCursor, record []byte) error {
		entry, err := d.decode(record)
		if errors.Is(err, errMalformedEntry) {
			malformed++
			return nil
		}
		if err != nil {
			return err
		}
		d.remember(entry, at)
		return nil
	})
	if err != nil {
		return fmt.Errorf("scan dlq segments: %w", err)
	}
	damage.CorruptRecords += malformed
	d.damage = damage
	return d.applyOldTombstones()
}

// DLQStats summarizes a dead-letter queue.
type DLQStats struct {
	// TotalEntries is how many dead letters there are.
	TotalEntries int `json:"total_entries"`
	// CorruptRecords and UnreadableBytes describe what could not be read from
	// the queue's files when it was opened. Both are zero for a healthy queue.
	CorruptRecords  int   `json:"corrupt_records"`
	UnreadableBytes int64 `json:"unreadable_bytes"`
}

// NeedsCompaction reports reclaimable records or unfinished file cleanup.
// A damaged journal is left untouched so its evidence stays on disk, so only
// pending cleanup of already-superseded files remains actionable.
func (d *DeadLetterQueue) NeedsCompaction() bool {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.writer == nil {
		return false
	}
	if d.damage.CorruptRecords != 0 || d.damage.UnreadableBytes != 0 {
		return !d.hasGarbage() && d.writer.hasObsolete()
	}
	return d.hasGarbage() || d.writer.hasObsolete()
}

func (d *DeadLetterQueue) hasGarbage() bool {
	return len(d.removed) != 0 || len(d.removedBefore) != 0 || d.duplicates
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
	if !d.hasGarbage() {
		return d.writer.retryCleanup()
	}
	if d.damage.CorruptRecords != 0 || d.damage.UnreadableBytes != 0 {
		return fmt.Errorf("refusing to compact damaged dlq journal in %s", d.dataDir)
	}

	live := make(map[deadLetterID]types.DeadLetterCursor, len(d.live))
	committed, err := d.writer.compactChecked(func(from, to types.DeadLetterCursor, raw []byte) (bool, error) {
		e, err := d.decode(raw)
		if err != nil {
			return false, err
		}
		if !d.isLive(e, from) {
			return false, nil
		}
		live[e.id()] = to
		return true, nil
	})
	// A failed unlink must be reported, but a successful rename already
	// replaced the journal. Match the state recovery will see.
	if committed {
		d.live = live
		d.removed = make(map[deadLetterID]struct{})
		d.removedBefore = make(map[string]int64)
		d.duplicates = false
	}
	return err
}

// Close closes the DLQ and releases file handles.
func (d *DeadLetterQueue) Close() error {
	if d.writer != nil {
		return d.writer.Close()
	}
	return nil
}

// GetStats returns the number of dead letters and what of the journal could not
// be read.
func (d *DeadLetterQueue) GetStats() *DLQStats {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return &DLQStats{
		TotalEntries:    len(d.live),
		CorruptRecords:  d.damage.CorruptRecords,
		UnreadableBytes: d.damage.UnreadableBytes,
	}
}
