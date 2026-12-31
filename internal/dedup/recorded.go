package dedup

import (
	"fmt"
	"time"

	"github.com/cockroachdb/pebble"
)

// RecordedID is the ID of an accepted publish as the store holds it.
type RecordedID struct {
	Key    string // see Key
	Offset int64
	// CreatedTS and ExpiresTS are what the store keeps with it.
	CreatedTS int64
	ExpiresTS int64 // Unix milliseconds
}

const (
	// recordedPageKeys and recordedPageBytes bound one page of Recorded.
	recordedPageKeys  = 4096
	recordedPageBytes = 1 << 20
)

// recordedStore is implemented by a store that can list the IDs it holds.
type recordedStore interface {
	Recorded(after string, from, next int64) (ids []RecordedID, last string, err error)
	PutRecorded(ids []RecordedID) error
}

// Recorded returns a page of the unexpired IDs of accepted publishes whose
// events were stored from the offset from to before next, in the order of their
// keys and beginning after the key after ("" for the first page). last is where
// the next page begins, "" when there is none; a page can be empty before that.
func (m *Manager) Recorded(after string, from, next int64) (ids []RecordedID, last string, err error) {
	if store, ok := m.store.(recordedStore); ok {
		return store.Recorded(after, from, next)
	}
	return nil, "", nil
}

// PutRecorded stores IDs that another replica has listed, with their times. One
// that this store holds as accepted already stays as it is. One that it holds
// otherwise is replaced, also for a later offset: that can be the attempt of a
// leader whose log was cut, and the ID is taken either way.
func (m *Manager) PutRecorded(ids []RecordedID) error {
	store, ok := m.store.(recordedStore)
	if !ok {
		return nil
	}
	wanted := make([]RecordedID, 0, len(ids))
	for _, id := range ids {
		outcome, _, found, err := m.Outcome(id.Key)
		if err != nil {
			return err
		}
		if !found || outcome != Accepted {
			wanted = append(wanted, id)
		}
	}
	return store.PutRecorded(wanted)
}

// Recorded implements Manager.Recorded. Each page has an iterator of its own,
// so that a slow reader does not keep Pebble from removing old tables.
func (p *PebbleStore) Recorded(after string, from, next int64) (ids []RecordedID, last string, err error) {
	var opts *pebble.IterOptions
	if after != "" {
		opts = &pebble.IterOptions{LowerBound: append([]byte(after), 0)}
	}
	iter, err := p.db.NewIter(opts)
	if err != nil {
		return nil, "", fmt.Errorf("create iterator: %w", err)
	}
	now := time.Now().UnixMilli()
	visited, size := 0, 0
	for iter.First(); iter.Valid() && visited < recordedPageKeys && size < recordedPageBytes; iter.Next() {
		visited++
		last = string(iter.Key())
		stored, expires, created, err := p.parseValue(iter.Value())
		if err != nil {
			continue // as PruneExpired does
		}
		outcome, offset := DecodeOffset(stored)
		if outcome != Accepted || offset < from || offset >= next || expires <= now {
			continue
		}
		ids = append(ids, RecordedID{Key: last, Offset: offset, CreatedTS: created, ExpiresTS: expires})
		size += len(last)
	}
	if !iter.Valid() {
		last = ""
	}
	if err := iter.Close(); err != nil {
		return nil, "", fmt.Errorf("list recorded IDs: %w", err)
	}
	return ids, last, nil
}

// PutRecorded stores IDs with their times.
func (p *PebbleStore) PutRecorded(ids []RecordedID) error {
	if len(ids) == 0 {
		return nil
	}
	p.claimMu.Lock()
	defer p.claimMu.Unlock()
	batch := p.db.NewBatch()
	defer batch.Close()
	for _, id := range ids {
		if err := batch.Set([]byte(id.Key), p.buildValue(id.Offset, id.ExpiresTS, id.CreatedTS), nil); err != nil {
			return fmt.Errorf("set recorded key: %w", err)
		}
	}
	if err := batch.Commit(pebble.NoSync); err != nil {
		return fmt.Errorf("commit recorded batch: %w", err)
	}
	p.pendingMu.Lock()
	for _, id := range ids {
		delete(p.pending, id.Key)
	}
	p.pendingMu.Unlock()
	return nil
}

// Recorded implements Manager.Recorded.
func (s *BloomPebbleStore) Recorded(after string, from, next int64) ([]RecordedID, string, error) {
	return s.pebble.Recorded(after, from, next)
}

// PutRecorded stores IDs before publishing their Bloom bits.
func (s *BloomPebbleStore) PutRecorded(ids []RecordedID) error {
	if len(ids) == 0 {
		return nil
	}
	keys := make([]string, len(ids))
	for i, id := range ids {
		keys[i] = id.Key
	}
	stripes := s.lockClaimStripes(keys)
	defer s.unlockClaimStripes(stripes)
	if err := s.pebble.PutRecorded(ids); err != nil {
		return err
	}
	s.addToFilter(keys...)
	return nil
}
