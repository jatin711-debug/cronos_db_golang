package delivery

import (
	"cmp"
	"encoding/hex"
	"errors"
	"slices"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

// ErrDeadLetterNotFound is returned for a dead letter that is not in the queue.
var ErrDeadLetterNotFound = errors.New("dead letter not found")

// How much of the journal is read, and how many entries are removed, before the
// queue's lock is released.
const (
	dlqReadBytes   = 4 << 20
	dlqRemoveBatch = 256
)

func parseDeadLetterID(s string) (id deadLetterID, ok bool) {
	raw, err := hex.DecodeString(s)
	if err != nil || len(raw) != len(id) {
		return id, false
	}
	return deadLetterID(raw), true
}

// tombstoneOf returns the record that removes an entry.
func tombstoneOf(e *DLQEntry) *DLQEntry {
	return &DLQEntry{
		DeliveryID:    e.DeliveryID,
		PartitionID:   e.PartitionID,
		Event:         &types.Event{Offset: e.Event.GetOffset(), MessageId: e.Event.GetMessageId(), PartitionId: e.PartitionID},
		ConsumerGroup: e.ConsumerGroup,
		Tombstone:     true,
		Removes:       e.FailedAt,
		// Builds up to v1.0.0-rc.1 compare the time.
		FailedAt: max(time.Now().UnixMilli(), e.FailedAt),
	}
}

// walkFrom is walk for a caller that does not hold sw.mu.
func (sw *DLQSegmentWriter) walkFrom(cursor types.DeadLetterCursor, damage *DLQDamage, visit dlqVisitor) (types.DeadLetterCursor, bool, error) {
	sw.mu.Lock()
	defer sw.mu.Unlock()
	return sw.walk(cursor, damage, visit)
}

// walkLive visits the entries from a position on, oldest first, passing over
// damaged records. The caller holds mu.
func (d *DeadLetterQueue) walkLive(cursor types.DeadLetterCursor, visit func(*DLQEntry) (stop bool, err error)) (next types.DeadLetterCursor, done bool, err error) {
	return d.walkRecords(cursor, func(at types.DeadLetterCursor, e *DLQEntry, _ int) (bool, error) {
		if !d.isLive(e, at) {
			return false, nil
		}
		return visit(e)
	})
}

func (d *DeadLetterQueue) walkRecords(cursor types.DeadLetterCursor, visit func(at types.DeadLetterCursor, e *DLQEntry, size int) (stop bool, err error)) (next types.DeadLetterCursor, done bool, err error) {
	return d.writer.walkFrom(cursor, &DLQDamage{}, func(at types.DeadLetterCursor, raw []byte) (bool, error) {
		e, err := d.decode(raw)
		if errors.Is(err, errMalformedEntry) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		return visit(at, e, len(raw))
	})
}

// List visits entries from a position on, oldest first, until visit has taken
// limit of them, the end is reached, or a few megabytes have been read. next is
// where to go on; done is set at the end.
func (d *DeadLetterQueue) List(cursor types.DeadLetterCursor, limit int, visit func(*DLQEntry) (taken bool)) (next types.DeadLetterCursor, done bool, err error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	taken, read := 0, 0
	return d.walkRecords(cursor, func(at types.DeadLetterCursor, e *DLQEntry, size int) (bool, error) {
		read += size
		if d.isLive(e, at) && visit(e) {
			taken++
		}
		return taken >= limit || read >= dlqReadBytes, nil
	})
}

// Get returns every entry. The queue can be large: List reads it in parts.
func (d *DeadLetterQueue) Get() []*DLQEntry {
	d.mu.RLock()
	defer d.mu.RUnlock()
	entries := make([]*DLQEntry, 0, len(d.live))
	_, _, _ = d.walkLive(types.DeadLetterCursor{}, func(e *DLQEntry) (bool, error) {
		entries = append(entries, e)
		return false, nil
	})
	return entries
}

// Find returns an entry by its ID.
func (d *DeadLetterQueue) Find(id string) (*DLQEntry, error) {
	parsed, ok := parseDeadLetterID(id)
	if !ok {
		return nil, ErrDeadLetterNotFound
	}
	return d.find(parsed)
}

func (d *DeadLetterQueue) find(id deadLetterID) (*DLQEntry, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.findLocked(id)
}

func (d *DeadLetterQueue) findLocked(id deadLetterID) (*DLQEntry, error) {
	at, live := d.live[id]
	if !live {
		return nil, ErrDeadLetterNotFound
	}
	var found *DLQEntry
	_, _, err := d.walkLive(at, func(e *DLQEntry) (bool, error) {
		found = e
		return true, nil
	})
	if err == nil && (found == nil || found.id() != id) {
		err = errMalformedEntry // it could be read when the queue was opened
	}
	return found, err
}

// Delete removes entries by their IDs, durably, and returns how many. Those
// that are not there are passed over: they may have been removed meanwhile.
func (d *DeadLetterQueue) Delete(ids []string) (int, error) {
	deleted := 0
	for batch := range slices.Chunk(ids, dlqRemoveBatch) {
		n, err := d.deleteBatch(batch)
		deleted += n
		if err != nil {
			return deleted, err
		}
	}
	return deleted, nil
}

func (d *DeadLetterQueue) deleteBatch(ids []string) (int, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	var tombstones []*DLQEntry
	for _, id := range ids {
		parsed, ok := parseDeadLetterID(id)
		if !ok {
			continue
		}
		e, err := d.findLocked(parsed)
		if errors.Is(err, ErrDeadLetterNotFound) {
			continue
		}
		if err != nil {
			return 0, err
		}
		tombstones = append(tombstones, tombstoneOf(e))
	}
	// The same ID given twice is one entry.
	slices.SortFunc(tombstones, func(a, b *DLQEntry) int { return cmp.Compare(a.ID(), b.ID()) })
	tombstones = slices.CompactFunc(tombstones, func(a, b *DLQEntry) bool { return a.id() == b.id() })
	return len(tombstones), d.write(tombstones)
}

// DeleteAll removes, durably, the entries there are of a consumer group, or all
// of them if group is empty, and returns how many. What is added meanwhile
// stays.
func (d *DeadLetterQueue) DeleteAll(group string) (int, error) {
	deleted, started := 0, time.Now().UnixMilli()
	for cursor, done := (types.DeadLetterCursor{}), false; !done; {
		var ids []string
		var err error
		cursor, done, err = d.List(cursor, dlqRemoveBatch, func(e *DLQEntry) bool {
			matches := e.FailedAt <= started && (group == "" || e.Group() == group)
			if matches {
				ids = append(ids, e.ID())
			}
			return matches
		})
		if err != nil {
			return deleted, err
		}
		n, err := d.Delete(ids)
		deleted += n
		if err != nil {
			return deleted, err
		}
	}
	return deleted, nil
}
