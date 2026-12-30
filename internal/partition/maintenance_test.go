package partition

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/internal/compliance"
	"github.com/jatin711-debug/cronos_db_golang/internal/delivery"
	"github.com/jatin711-debug/cronos_db_golang/internal/storage"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

type compactionCipher struct {
	delivery.EntryCipher
	check func()
}

func (c compactionCipher) Decrypt(data []byte) ([]byte, error) {
	c.check()
	return c.EntryCipher.Decrypt(data)
}

func TestDLQCompactionReleasesPartitionLocks(t *testing.T) {
	pm, p := lifecyclePartition(t, lifecycleConfig(t))
	defer pm.Close()
	setReplicated(p, true)
	p.leader.Store(true)
	if err := p.DLQ.Close(); err != nil {
		t.Fatal(err)
	}
	cipher, err := storage.NewSegmentCipher(make([]byte, 32), p.ID)
	if err != nil {
		t.Fatal(err)
	}
	checked := false
	probe := compactionCipher{cipher, func() {
		checked = true
		for name, lock := range map[string]interface {
			TryLock() bool
			Unlock()
		}{
			"append": &p.ReplicateMu, "retention": &p.pruneMu, "lifecycle": &p.lifecycleMu, "manager": &pm.mu,
		} {
			if !lock.TryLock() {
				t.Errorf("%s lock held during DLQ rewrite", name)
			} else {
				lock.Unlock()
			}
		}
	}}
	p.DLQ, err = delivery.NewEncryptedDeadLetterQueue(t.TempDir(), probe)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.DLQ.Add(&types.Event{MessageId: "event"}, "d", 3, "error", "s"); err != nil {
		t.Fatal(err)
	}
	if err := p.DLQ.Remove("d"); err != nil {
		t.Fatal(err)
	}
	if _, err := pm.RemoveRetainedSegment(t.Context(), filepath.Join(p.DataDir, "segments", "closed.wal")); err != nil {
		t.Fatal(err)
	}
	if !checked || p.DLQ.NeedsCompaction() {
		t.Fatal("retention did not finish the DLQ rewrite")
	}
}

func TestWALRetentionSucceedsWhenDLQHasDamage(t *testing.T) {
	pm := maintenanceManager(t, false)
	p, _ := pm.GetInternalPartition(0)
	if err := p.ConsumerGroup.CreateGroup("g", "a", []int32{0}); err != nil {
		t.Fatal(err)
	}
	done := appendMaintenanceEvent(t, p, "done", "a", time.Now().Add(-time.Hour), 2048)
	appendMaintenanceEvent(t, p, "tail", "a", time.Now().Add(time.Hour), 32)
	if err := p.ConsumerGroup.CommitDelivery("g", 0, []*types.Event{done}); err != nil {
		t.Fatal(err)
	}

	// Corrupt the partition's DLQ file and reopen so damage is recorded alongside a removal.
	if err := p.DLQ.Add(done, "damaged", 3, "boom", "sub"); err != nil {
		t.Fatal(err)
	}
	if err := p.DLQ.Add(done, "removed", 3, "boom", "sub"); err != nil {
		t.Fatal(err)
	}
	if err := p.DLQ.Remove("removed"); err != nil {
		t.Fatal(err)
	}
	if err := p.DLQ.Close(); err != nil {
		t.Fatal(err)
	}
	dlqDir := filepath.Join(p.DataDir, "dlq")
	entries, err := os.ReadDir(dlqDir)
	if err != nil {
		t.Fatal(err)
	}
	var segPath string
	for _, entry := range entries {
		if !entry.IsDir() && filepath.Ext(entry.Name()) == ".dlq" {
			segPath = filepath.Join(dlqDir, entry.Name())
			break
		}
	}
	if segPath == "" {
		t.Fatal("no dlq segment found")
	}
	raw, err := os.ReadFile(segPath)
	if err != nil {
		t.Fatal(err)
	}
	raw[64+8] ^= 1
	if err := os.WriteFile(segPath, raw, 0600); err != nil {
		t.Fatal(err)
	}
	p.DLQ, err = delivery.NewDeadLetterQueue(p.DataDir)
	if err != nil {
		t.Fatal(err)
	}

	enforcer := compliance.NewManagedEnforcer(pm.config.DataDir, compliance.RetentionPolicy{MaxSizeBytes: 1}, pm.RemoveRetainedSegment)
	stats, err := enforcer.RunWithStats(context.Background())
	if err != nil {
		t.Fatalf("WAL retention aborted due to damaged DLQ: %v", err)
	}
	if stats.SegmentsDeleted != 1 {
		t.Fatalf("deleted %d segments, want 1", stats.SegmentsDeleted)
	}
}

func maintenanceManager(t *testing.T, encrypted bool) *PartitionManager {
	t.Helper()
	cfg := &types.Config{DataDir: t.TempDir(), PartitionCount: 2, TickMS: 10, WheelSize: 100, SegmentSizeBytes: 1024, IndexInterval: 1, FsyncMode: "batch", FlushIntervalMS: 10, DedupTTLHours: 24, BloomCapacity: 1000}
	if encrypted {
		cfg.EncryptionEnabled = true
		cfg.EncryptionKeyFile = filepath.Join(t.TempDir(), "key")
		if err := os.WriteFile(cfg.EncryptionKeyFile, make([]byte, 32), 0600); err != nil {
			t.Fatal(err)
		}
	}
	pm := NewPartitionManager("maintenance", cfg)
	t.Cleanup(func() {
		if err := pm.Close(); err != nil {
			t.Error(err)
		}
	})
	for id := int32(0); id < 2; id++ {
		if err := pm.CreatePartition(id, "a"); err != nil {
			t.Fatal(err)
		}
		p, err := pm.GetInternalPartition(id)
		if err != nil {
			t.Fatal(err)
		}
		knowIDs(t, pm, p)
	}
	return pm
}

func appendMaintenanceEvent(t *testing.T, p *Partition, id, topic string, at time.Time, size int) *types.Event {
	t.Helper()
	e := &types.Event{MessageId: id, Topic: topic, Payload: make([]byte, size), ScheduleTs: at.UnixMilli()}
	if err := p.Wal.AppendEvent(e); err != nil {
		t.Fatal(err)
	}
	return e
}

func TestMaintenanceBackupsRestoreEveryPartitionAndActiveTail(t *testing.T) {
	for _, encrypted := range []bool{false, true} {
		t.Run(fmt.Sprint("encrypted=", encrypted), func(t *testing.T) {
			pm := maintenanceManager(t, encrypted)
			backups := []string{t.TempDir(), t.TempDir()}
			for generation, dest := range backups {
				for _, p := range pm.ListPartitions() {
					appendMaintenanceEvent(t, p, fmt.Sprintf("closed-%d-%d", p.ID, generation), "a", time.Now(), 2048)
					appendMaintenanceEvent(t, p, fmt.Sprintf("tail-%d-%d", p.ID, generation), "a", time.Now().Add(time.Hour), 32)
				}
				if err := pm.Backup(dest); err != nil {
					t.Fatal(err)
				}
				if _, err := os.Stat(filepath.Join(dest, "backup.json")); err != nil {
					t.Fatal(err)
				}
			}
			// Restore both generations AFTER subsequent source writes. Each must be
			// independent, including offset zero, rotated segments, and the active tail.
			for generation, backup := range backups {
				for id := int32(0); id < 2; id++ {
					dest := t.TempDir()
					if err := storage.RestoreWAL(filepath.Join(backup, "partitions", fmt.Sprint(id)), dest); err != nil {
						t.Fatal(err)
					}
					var cipher *storage.SegmentCipher
					if encrypted {
						var err error
						cipher, err = storage.NewSegmentCipher(make([]byte, 32), id)
						if err != nil {
							t.Fatal(err)
						}
					}
					w, err := storage.NewWAL(dest, id, &storage.WALConfig{SegmentSizeBytes: 1024, IndexInterval: 1, FsyncMode: "batch", FlushIntervalMS: 10}, cipher)
					if err != nil {
						t.Fatal(err)
					}
					events, readErr := w.ReadEvents(0, int64(2*(generation+1)-1))
					closeErr := w.Close()
					if readErr != nil || closeErr != nil {
						t.Fatalf("restore: read=%v close=%v", readErr, closeErr)
					}
					if len(events) != 2*(generation+1) {
						t.Fatalf("generation %d partition %d: got %d events", generation, id, len(events))
					}
					for index, event := range events {
						kind := "closed"
						if index%2 == 1 {
							kind = "tail"
						}
						want := fmt.Sprintf("%s-%d-%d", kind, id, index/2)
						if event.MessageId != want {
							t.Fatalf("got %s, want %s", event.MessageId, want)
						}
					}
				}
			}
		})
	}
}

func TestMaintenanceRetentionProtectsPendingUnownedAndFutureEvents(t *testing.T) {
	pm := maintenanceManager(t, false)
	p, _ := pm.GetInternalPartition(0)
	for _, group := range []string{"g1", "g2"} {
		if err := p.ConsumerGroup.CreateGroup(group, "a", []int32{0}); err != nil {
			t.Fatal(err)
		}
	}
	future := appendMaintenanceEvent(t, p, "future", "a", time.Now().Add(time.Hour), 2048)
	done := appendMaintenanceEvent(t, p, "done", "a", time.Now().Add(-time.Hour), 2048)
	unowned := appendMaintenanceEvent(t, p, "unowned", "b", time.Now().Add(-time.Hour), 2048)
	pending := appendMaintenanceEvent(t, p, "pending", "a", time.Now().Add(-time.Hour), 2048)
	for _, group := range []string{"g1", "g2"} {
		if err := p.ConsumerGroup.CommitDelivery(group, 0, []*types.Event{done, future}); err != nil {
			t.Fatal(err)
		}
	}
	if err := p.ConsumerGroup.CommitDelivery("g1", 0, []*types.Event{pending}); err != nil {
		t.Fatal(err)
	}
	// A cursor override must never substitute for the missing per-event ACK.
	if err := p.ConsumerGroup.CommitOffset("g2", 0, 100); err != nil {
		t.Fatal(err)
	}
	enforcer := compliance.NewManagedEnforcer(pm.config.DataDir, compliance.RetentionPolicy{MaxSizeBytes: 1}, pm.RemoveRetainedSegment)
	stats, err := enforcer.RunWithStats(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if stats.SegmentsDeleted != 1 {
		t.Fatalf("deleted %d segments, want only the completed historical event", stats.SegmentsDeleted)
	}
	for _, event := range []*types.Event{future, unowned, pending} {
		got, err := p.Wal.ReadEvents(event.Offset, event.Offset)
		if err != nil || len(got) != 1 || got[0].MessageId != event.MessageId {
			t.Fatalf("protected event %s lost: %v %v", event.MessageId, got, err)
		}
	}
	if err := p.ConsumerGroup.CommitDelivery("g2", 0, []*types.Event{pending}); err != nil {
		t.Fatal(err)
	}
	n, err := p.PruneWAL(context.Background(), storage.PruneOptions{AllCompleted: true})
	if err != nil || n != 1 {
		t.Fatalf("completed segment not released: deleted=%d err=%v", n, err)
	}
}

// A replica that does not lead removes nothing from a replicated log by its
// own decision, however complete its records say the entries are: its copy of
// the consumer progress trails the leader's. It follows the leader's log
// start instead (see the replication tests).
func TestMaintenanceReplicaLeavesPruningToItsLeader(t *testing.T) {
	pm := maintenanceManager(t, false)
	p, _ := pm.GetInternalPartition(0)
	setReplicated(p, true)
	if err := p.ConsumerGroup.CreateGroup("g", "a", []int32{0}); err != nil {
		t.Fatal(err)
	}
	done := appendMaintenanceEvent(t, p, "done", "a", time.Now().Add(-time.Minute), 2048)
	if err := p.ConsumerGroup.CommitDelivery("g", 0, []*types.Event{done}); err != nil {
		t.Fatal(err)
	}
	if n, err := p.PruneWAL(context.Background(), storage.PruneOptions{AllCompleted: true}); err == nil || n != 0 {
		t.Fatalf("a replica that does not lead pruned its log: %d segments, err %v", n, err)
	}
	if removed, err := pm.RemoveRetainedSegment(context.Background(), filepath.Join(p.DataDir, "segments", p.Wal.GetSegments()[0].GetFilename())); err != nil || removed {
		t.Fatalf("the retention policy removed a segment on a replica that does not lead: %v %v", removed, err)
	}
	if first := p.Wal.GetFirstOffset(); first != 0 {
		t.Fatalf("log starts at offset %d, want 0", first)
	}
}

// The leader of a replicated partition removes finished segments from the
// start of the log only, so that the log stays one unbroken range. A finished
// segment behind an unfinished one waits for it.
func TestMaintenanceReplicatedLogIsPrunedFromItsStart(t *testing.T) {
	pm := maintenanceManager(t, false)
	p, _ := pm.GetInternalPartition(0)
	setReplicated(p, true)
	p.leader.Store(true)
	if err := p.ConsumerGroup.CreateGroup("g", "a", []int32{0}); err != nil {
		t.Fatal(err)
	}
	past := time.Now().Add(-time.Minute)
	first := appendMaintenanceEvent(t, p, "first", "a", past, 2048)
	pending := appendMaintenanceEvent(t, p, "pending", "a", past, 2048)
	later := appendMaintenanceEvent(t, p, "later", "a", past, 2048)
	appendMaintenanceEvent(t, p, "tail", "a", past, 32)
	if err := p.ConsumerGroup.CommitDelivery("g", 0, []*types.Event{first, later}); err != nil {
		t.Fatal(err)
	}
	prune := func() int {
		t.Helper()
		n, err := p.PruneWAL(context.Background(), storage.PruneOptions{AllCompleted: true})
		if err != nil {
			t.Fatal(err)
		}
		return n
	}

	if n := prune(); n != 1 {
		t.Fatalf("removed %d segments, want only the one before the unfinished entry", n)
	}
	if start := p.Wal.GetFirstOffset(); start != pending.Offset {
		t.Fatalf("log starts at offset %d, want %d", start, pending.Offset)
	}
	if got, err := p.Wal.ReadEvents(later.Offset, later.Offset); err != nil || len(got) != 1 {
		t.Fatalf("a finished entry behind an unfinished one was removed: %v %v", got, err)
	}
	// Nothing has changed, so nothing goes, and the entry in the way is known.
	if n := prune(); n != 0 || p.pruneWaitsAt != pending.Offset {
		t.Fatalf("second pass removed %d segments and waits at offset %d, want 0 and %d", n, p.pruneWaitsAt, pending.Offset)
	}

	if err := p.ConsumerGroup.CommitDelivery("g", 0, []*types.Event{pending}); err != nil {
		t.Fatal(err)
	}
	if n := prune(); n != 2 {
		t.Fatalf("removed %d segments after the entry in the way was finished, want 2", n)
	}
	if start := p.Wal.GetFirstOffset(); start != later.Offset+1 {
		t.Fatalf("log starts at offset %d, want %d", start, later.Offset+1)
	}
	// Consumer progress follows the log: nothing below its start is left to do.
	if _, groups := p.ConsumerGroup.ExportProgress(0); len(groups) != 1 || groups[0].GetCommittedOffset() != later.Offset+1 {
		t.Fatalf("consumer progress after pruning: %+v, want a floor of %d", groups, later.Offset+1)
	}
}

func TestMaintenanceRetentionUsesOwningPartitionIdentity(t *testing.T) {
	pm := maintenanceManager(t, false)
	p, _ := pm.GetInternalPartition(1)
	if err := p.ConsumerGroup.CreateGroup("g", "a", []int32{1}); err != nil {
		t.Fatal(err)
	}
	e := appendMaintenanceEvent(t, p, "partition-one", "a", time.Now().Add(-time.Minute), 2048)
	if err := p.ConsumerGroup.CommitDelivery("g", 1, []*types.Event{e}); err != nil {
		t.Fatal(err)
	}
	n, err := p.PruneWAL(context.Background(), storage.PruneOptions{AllCompleted: true})
	if err != nil || n != 1 {
		t.Fatalf("partition 1 completion ignored: %d %v", n, err)
	}
}

func TestMaintenanceCheckpointDuringAppendsRestoresContiguousPrefix(t *testing.T) {
	pm := maintenanceManager(t, false)
	p, _ := pm.GetInternalPartition(0)
	errors := make(chan error, 1)
	go func() {
		for i := 0; i < 40; i++ {
			if err := p.Wal.AppendEvent(&types.Event{MessageId: fmt.Sprint(i), Topic: "a", ScheduleTs: 1, Payload: make([]byte, 256)}); err != nil {
				errors <- err
				return
			}
		}
		errors <- nil
	}()
	dest := t.TempDir()
	backupErr := pm.Backup(dest)
	if err := <-errors; err != nil {
		t.Fatal(err)
	}
	if backupErr != nil {
		t.Fatal(backupErr)
	}
	restore := t.TempDir()
	if err := storage.RestoreWAL(filepath.Join(dest, "partitions", "0"), restore); err != nil {
		t.Fatal(err)
	}
	w, err := storage.NewWAL(restore, 0, &storage.WALConfig{SegmentSizeBytes: 1024, IndexInterval: 1, FsyncMode: "batch", FlushIntervalMS: 10}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if w.GetNextOffset() > 40 {
		t.Fatalf("invalid restored end: %d", w.GetNextOffset())
	}
	if w.GetNextOffset() > 0 {
		events, err := w.ReadEvents(0, w.GetNextOffset()-1)
		if err != nil || int64(len(events)) != w.GetNextOffset() {
			t.Fatalf("checkpoint lost records: %d %v", len(events), err)
		}
		for i, event := range events {
			if event.MessageId != fmt.Sprint(i) || event.Offset != int64(i) {
				t.Fatalf("noncontiguous checkpoint: %+v", event)
			}
		}
	}
}

// A standalone partition whose last segments were removed because their events
// were finished goes on after those offsets when it is started again, also
// when lifecycle records are switched on for that start.
func TestMaintenanceRestartAfterTheLastEventsWerePruned(t *testing.T) {
	cfg := &types.Config{DataDir: t.TempDir(), PartitionCount: 1, ReplicationFactor: 1, TickMS: 10, WheelSize: 100, SegmentSizeBytes: 1024, IndexInterval: 1, FsyncMode: "batch", DedupTTLHours: 24, BloomCapacity: 1000}
	start := func() (*PartitionManager, *Partition) {
		t.Helper()
		pm := NewPartitionManager("maintenance", cfg)
		t.Cleanup(func() { _ = pm.Close() })
		if err := pm.CreatePartition(0, "a"); err != nil {
			t.Fatal(err)
		}
		if err := pm.StartPartition(0); err != nil {
			t.Fatal(err)
		}
		p, err := pm.GetInternalPartition(0)
		if err != nil {
			t.Fatal(err)
		}
		return pm, p
	}
	pm, p := start()
	if err := p.ConsumerGroup.CreateGroup("g", "a", []int32{0}); err != nil {
		t.Fatal(err)
	}
	appendMaintenanceEvent(t, p, "waiting", "a", time.Now().Add(time.Hour), 2048)
	done := appendMaintenanceEvent(t, p, "done", "a", time.Now().Add(-time.Hour), 2048)
	if err := p.ConsumerGroup.CommitDelivery("g", 0, []*types.Event{done}); err != nil {
		t.Fatal(err)
	}
	if n, err := p.PruneWAL(context.Background(), storage.PruneOptions{AllCompleted: true}); err != nil || n != 1 {
		t.Fatalf("pruned %d segments, want 1: %v", n, err)
	}
	for _, lifecycle := range []bool{false, true} {
		if err := pm.Close(); err != nil {
			t.Fatal(err)
		}
		cfg.EventLifecycle = lifecycle
		pm, p = start()
		if next := p.Wal.GetNextOffset(); next != done.Offset+1 {
			t.Fatalf("lifecycle=%v: the log continues at offset %d, want %d", lifecycle, next, done.Offset+1)
		}
		if !p.ConsumerGroup.IsCompleted("g", 0, done.Offset) {
			t.Fatalf("lifecycle=%v: the finished event is no longer finished", lifecycle)
		}
	}
	if event := appendMaintenanceEvent(t, p, "new", "a", time.Now(), 32); event.Offset != done.Offset+1 {
		t.Fatalf("a new event got offset %d, want %d", event.Offset, done.Offset+1)
	}
}
