package delivery

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

// Version changes only after a journal record is durable. It is local to this
// queue instance; leaders reset follower cursors when they start or reconnect.
func (d *DeadLetterQueue) Version() uint64 { return d.version.Load() }

// ExportPage walks the durable journal, including live entries evicted from
// the cache and all tombstones. A page may be empty before done is true.
func (d *DeadLetterQueue) ExportPage(cursor types.DeadLetterCursor) ([]*types.DeadLetterRecord, types.DeadLetterCursor, bool, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	records, next, done, err := d.writer.readPage(cursor)
	if err != nil {
		return nil, cursor, false, err
	}
	out := make([]*types.DeadLetterRecord, 0, len(records))
	for _, raw := range records {
		data, err := d.unseal(raw)
		if err != nil {
			return nil, cursor, false, err
		}
		var e DLQEntry
		if err := json.Unmarshal(data, &e); err != nil {
			return nil, cursor, false, err
		}
		// A replica may already have compacted both records. Replaying the
		// original payload before a later page with its tombstone would
		// resurrect it if the transfer stopped between the two pages.
		if !e.Tombstone && d.isRemoved(&e) {
			continue
		}
		out = append(out, &types.DeadLetterRecord{Event: e.Event, DeliveryId: e.DeliveryID, Attempts: e.Attempts, LastError: e.LastError, FailedAt: e.FailedAt, Subscriber: e.Subscriber, PartitionId: e.PartitionID, Tombstone: e.Tombstone})
	}
	return out, next, done, nil
}

// ApplyReplica fsyncs before acknowledging, and is idempotent across retries
// and restarts. Each node encrypts its own copy with its own configured key.
func (d *DeadLetterQueue) ApplyReplica(partition int32, records []*types.DeadLetterRecord) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, r := range records {
		if r == nil || r.DeliveryId == "" || (!r.Tombstone && (r.Event == nil || r.PartitionId != partition || r.Event.PartitionId != partition)) {
			return fmt.Errorf("invalid dead-letter record")
		}
		e := &DLQEntry{Event: r.Event, DeliveryID: r.DeliveryId, Attempts: r.Attempts, LastError: r.LastError, FailedAt: r.FailedAt, Subscriber: r.Subscriber, PartitionID: r.PartitionId, Tombstone: r.Tombstone}
		if err := d.appendEntry(e); err != nil {
			return err
		}
	}
	return nil
}

// appendEntry is called with mu held. Visibility always follows durable write.
func (d *DeadLetterQueue) appendEntry(e *DLQEntry) error {
	data, err := json.Marshal(e)
	if err != nil {
		return err
	}
	key := sha256.Sum256(data)
	if _, ok := d.seen[key]; ok {
		return nil
	}
	sealed, err := d.seal(data)
	if err != nil {
		return err
	}
	if err := d.writer.WriteEntry(sealed); err != nil {
		return err
	}
	d.remember(e, key)
	return nil
}

func (d *DeadLetterQueue) remember(e *DLQEntry, key [32]byte) {
	if d.seen == nil {
		d.seen = make(map[[32]byte]struct{})
		d.removed = make(map[string]bool)
	}
	if _, ok := d.seen[key]; ok {
		// Only replay can encounter two copies on disk. A retried append
		// is filtered before the write and needs no cleanup.
		d.duplicates = true
		return
	}
	d.seen[key] = struct{}{}
	d.version.Add(1)
	if e.Tombstone {
		key := e.DeliveryID
		if e.Event != nil {
			key = deadLetterIdentity(e)
		}
		d.removed[key] = true
		kept := d.entries[:0]
		for _, old := range d.entries {
			if old.DeliveryID != e.DeliveryID || (e.Event != nil && deadLetterIdentity(old) != deadLetterIdentity(e)) {
				kept = append(kept, old)
			}
		}
		clear(d.entries[len(kept):])
		d.entries = kept
	} else if !d.isRemoved(e) {
		if len(d.entries) >= d.maxSize {
			d.entries[0] = nil
			d.entries = d.entries[1:]
		}
		d.entries = append(d.entries, e)
	}
}

func (sw *DLQSegmentWriter) readPage(cursor types.DeadLetterCursor) ([][]byte, types.DeadLetterCursor, bool, error) {
	sw.mu.Lock()
	defer sw.mu.Unlock()
	var records [][]byte
	size := 0
	next, done, err := sw.walk(cursor, nil, func(data []byte) (bool, error) {
		records = append(records, data)
		size += len(data)
		return size >= 512<<10 || len(records) >= 256, nil
	})
	if err != nil {
		return nil, cursor, false, err
	}
	return records, next, done, nil
}

func (d *DeadLetterQueue) isRemoved(e *DLQEntry) bool {
	return len(d.removed) != 0 && (d.removed[e.DeliveryID] || d.removed[deadLetterIdentity(e)])
}

// A batched delivery has several events sharing one delivery ID. New tombstones
// remove one event; legacy tombstones without an event retain their old scope.
func deadLetterIdentity(e *DLQEntry) string {
	return fmt.Sprintf("%s\x00%d\x00%s", e.DeliveryID, e.Event.GetOffset(), e.Event.GetMessageId())
}
