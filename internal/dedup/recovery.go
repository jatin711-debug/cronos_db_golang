package dedup

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"

	"github.com/jatin711-debug/cronos_db_golang/pkg/utils"
)

// RecoveryPoint identifies a log entry whose preceding IDs have been flushed
// to stable dedup storage. Term and ID prevent reuse after log replacement.
type RecoveryPoint struct {
	Offset    int64  `json:"offset"`
	Term      int64  `json:"term"`
	MessageID string `json:"message_id"`
	// SettledNext is the offset before which the IDs are stored as those of
	// accepted publishes, but for the missing ones. Between it and Offset they
	// may be stored as appended only. Builds up to v1.0.0-rc.2 do not write it
	// and the next two: nothing is known to be settled then.
	SettledNext int64 `json:"settled_next,omitempty"`
	// MissingFrom and MissingNext name entries that were removed from the log
	// before this replica had recorded their IDs, from the one to before the
	// other; both 0 for none.
	MissingFrom int64 `json:"missing_from,omitempty"`
	MissingNext int64 `json:"missing_next,omitempty"`
}

type recoveryStore interface {
	LoadRecoveryPoint() (*RecoveryPoint, error)
	SaveRecoveryPoint(RecoveryPoint) error
	DropRecoveryPoint() error
}

func (m *Manager) LoadRecoveryPoint() (*RecoveryPoint, error) {
	if store, ok := m.store.(recoveryStore); ok {
		return store.LoadRecoveryPoint()
	}
	return nil, nil
}

func (m *Manager) SaveRecoveryPoint(point RecoveryPoint) error {
	if store, ok := m.store.(recoveryStore); ok {
		return store.SaveRecoveryPoint(point)
	}
	return nil // memory-only stores must replay the whole retained log
}

// DropRecoveryPoint removes the durable point, which takes no room on the disk.
// Without one nothing counts as recorded.
func (m *Manager) DropRecoveryPoint() error {
	if store, ok := m.store.(recoveryStore); ok {
		return store.DropRecoveryPoint()
	}
	return nil
}

func (p *PebbleStore) DropRecoveryPoint() error {
	if err := os.Remove(filepath.Join(p.dataDir, "recovery.json")); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return utils.SyncDirectory(p.dataDir)
}

func (p *PebbleStore) LoadRecoveryPoint() (*RecoveryPoint, error) {
	data, err := os.ReadFile(filepath.Join(p.dataDir, "recovery.json"))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var point RecoveryPoint
	if err := json.Unmarshal(data, &point); err != nil {
		return nil, err
	}
	return &point, nil
}

func (p *PebbleStore) SaveRecoveryPoint(point RecoveryPoint) error {
	if err := p.flushPending(); err != nil {
		return err
	}
	// With DisableWAL, an atomic frontier file alone is insufficient: every
	// preceding ID must first be in an sstable referenced by the manifest.
	if err := p.flushTables(); err != nil {
		return err
	}
	data, err := json.Marshal(point)
	if err != nil {
		return err
	}
	if err := utils.AtomicWriteFile(filepath.Join(p.dataDir, "recovery.json"), data, 0600); err != nil {
		return err
	}
	return utils.SyncDirectory(p.dataDir)
}

func (s *BloomPebbleStore) LoadRecoveryPoint() (*RecoveryPoint, error) {
	return s.pebble.LoadRecoveryPoint()
}

func (s *BloomPebbleStore) SaveRecoveryPoint(point RecoveryPoint) error {
	return s.pebble.SaveRecoveryPoint(point)
}

func (s *BloomPebbleStore) DropRecoveryPoint() error { return s.pebble.DropRecoveryPoint() }
