package delivery

import (
	"encoding/json"
	"fmt"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

// Version changes only after a journal record is durable. It is local to this
// queue instance; leaders reset follower cursors when they start or reconnect.
func (d *DeadLetterQueue) Version() uint64 { return d.version.Load() }

// ExportPage walks the durable journal: the entries that were not removed, and
// all tombstones. A page may be empty before done is true.
func (d *DeadLetterQueue) ExportPage(cursor types.DeadLetterCursor) ([]*types.DeadLetterRecord, types.DeadLetterCursor, bool, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	var out []*types.DeadLetterRecord
	records, size := 0, 0
	next, done, err := d.writer.walkFrom(cursor, nil, func(at types.DeadLetterCursor, raw []byte) (bool, error) {
		records++
		size += len(raw)
		e, err := d.decode(raw)
		if err != nil {
			return false, err
		}
		// A replica may already have compacted both records. Replaying the
		// original payload before a later page with its tombstone would
		// resurrect it if the transfer stopped between the two pages.
		if e.Tombstone || d.isLive(e, at) {
			out = append(out, &types.DeadLetterRecord{Event: e.Event, DeliveryId: e.DeliveryID, Attempts: e.Attempts, LastError: e.LastError, FailedAt: e.FailedAt, Subscriber: e.Subscriber, ConsumerGroup: e.ConsumerGroup, PartitionId: e.PartitionID, Tombstone: e.Tombstone, Removes: e.Removes})
		}
		return size >= 512<<10 || records >= 256, nil
	})
	if err != nil {
		return nil, cursor, false, err
	}
	return out, next, done, nil
}

// ApplyReplica fsyncs before acknowledging, and is idempotent across retries
// and restarts. Each node encrypts its own copy with its own configured key.
func (d *DeadLetterQueue) ApplyReplica(partition int32, records []*types.DeadLetterRecord) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	entries := make([]*DLQEntry, 0, len(records))
	old := false
	for _, r := range records {
		if r == nil || r.DeliveryId == "" || (!r.Tombstone && (r.Event == nil || r.PartitionId != partition || r.Event.PartitionId != partition)) {
			return fmt.Errorf("invalid dead-letter record")
		}
		entries = append(entries, &DLQEntry{Event: r.Event, DeliveryID: r.DeliveryId, Attempts: r.Attempts, LastError: r.LastError, FailedAt: r.FailedAt, Subscriber: r.Subscriber, ConsumerGroup: r.ConsumerGroup, PartitionID: r.PartitionId, Tombstone: r.Tombstone, Removes: r.Removes})
		old = old || r.Tombstone && r.Removes == 0
	}
	if err := d.write(entries); err != nil {
		return err
	}
	if old {
		return d.applyOldTombstones()
	}
	return nil
}

// write appends records to the journal, in one synced write, except those it
// holds already. It is called with mu held. Visibility always follows the
// durable write.
func (d *DeadLetterQueue) write(entries []*DLQEntry) error {
	news := make([]*DLQEntry, 0, len(entries))
	sealed := make([][]byte, 0, len(entries))
	for _, e := range entries {
		if d.known(e) {
			continue
		}
		data, err := json.Marshal(e)
		if err != nil {
			return err
		}
		record, err := d.seal(data)
		if err != nil {
			return err
		}
		news, sealed = append(news, e), append(sealed, record)
	}
	if len(news) == 0 {
		return nil
	}
	positions, err := d.writer.WriteEntries(sealed)
	if err != nil {
		return err
	}
	for i, e := range news {
		d.remember(e, positions[i])
	}
	return nil
}

// known reports whether the journal has the record, or had it and dropped it
// with its tombstone.
func (d *DeadLetterQueue) known(e *DLQEntry) bool {
	switch {
	case !e.Tombstone:
		_, live := d.live[e.id()]
		return live || d.isRemoved(e)
	case e.Removes != 0:
		_, removed := d.removed[e.id()]
		return removed
	default:
		before, removed := d.removedBefore[e.oldTombstoneKey()]
		return removed && before >= e.FailedAt
	}
}

// remember notes a record that is in the journal.
func (d *DeadLetterQueue) remember(e *DLQEntry, at types.DeadLetterCursor) {
	id := e.id()
	switch {
	case !e.Tombstone:
		if _, live := d.live[id]; live {
			d.duplicates = true // to be dropped by a compaction
			return
		}
		if !d.isRemoved(e) {
			d.live[id] = at
		}
	case e.Removes != 0:
		delete(d.live, id)
		d.removed[id] = struct{}{}
	default:
		key := e.oldTombstoneKey()
		d.removedBefore[key] = max(d.removedBefore[key], e.FailedAt)
	}
	d.version.Add(1)
}

// isLive reports whether e, read at a position, is an entry that was neither
// removed nor is a second copy.
func (d *DeadLetterQueue) isLive(e *DLQEntry, at types.DeadLetterCursor) bool {
	if e.Tombstone {
		return false
	}
	position, live := d.live[e.id()]
	return live && position == at
}

func (d *DeadLetterQueue) isRemoved(e *DLQEntry) bool {
	if _, removed := d.removed[e.id()]; removed {
		return true
	}
	if len(d.removedBefore) == 0 {
		return false
	}
	event, delivery := e.legacyKeys()
	for _, key := range []string{event, delivery} {
		if before, removed := d.removedBefore[key]; removed && before >= e.FailedAt {
			return true
		}
	}
	return false
}

// oldTombstoneKey is the one of legacyKeys that a tombstone without Removes is
// about.
func (e *DLQEntry) oldTombstoneKey() string {
	event, delivery := e.legacyKeys()
	if e.Event == nil {
		return delivery
	}
	return event
}

// applyOldTombstones removes the entries that tombstones without Removes are
// about. Those do not name them, so the journal is read.
func (d *DeadLetterQueue) applyOldTombstones() error {
	if len(d.removedBefore) == 0 {
		return nil
	}
	_, _, err := d.walkLive(types.DeadLetterCursor{}, func(e *DLQEntry) (bool, error) {
		if d.isRemoved(e) {
			delete(d.live, e.id())
		}
		return false, nil
	})
	return err
}
