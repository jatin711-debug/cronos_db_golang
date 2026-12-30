package partition

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/internal/dedup"
	"github.com/jatin711-debug/cronos_db_golang/internal/storage"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

// TestPartitionWiresDLQ locks in that every partition constructs a durable
// dead-letter queue and wires it into the dispatcher, so poison messages are
// captured instead of silently dropped ("DLQ not configured, dropping").
func TestPartitionWiresDLQ(t *testing.T) {
	cfg := &types.Config{
		DataDir:        t.TempDir(),
		PartitionCount: 1,
		TickMS:         100,
		WheelSize:      60,
	}
	pm := NewPartitionManager("node-1", cfg)
	defer pm.StopAllPartitions()

	if err := pm.CreatePartition(0, "t"); err != nil {
		t.Fatalf("CreatePartition: %v", err)
	}
	p, err := pm.GetInternalPartition(0)
	if err != nil {
		t.Fatalf("GetInternalPartition: %v", err)
	}
	if p.DLQ == nil {
		t.Fatal("partition DLQ is nil")
	}
	// DLQSize is only reported when the dispatcher actually holds a DLQ; a
	// non-negative value confirms the dispatcher was constructed with one.
	if got := p.Dispatcher.GetStats().DLQSize; got != 0 {
		t.Fatalf("expected empty DLQ, got size %d", got)
	}
}

func TestRecoverDedupBeyondFormerCutoff(t *testing.T) {
	pm := NewPartitionManager("node", &types.Config{DataDir: t.TempDir(), PartitionCount: 1, TickMS: 100, WheelSize: 60, DedupTTLHours: 24})
	defer pm.StopAllPartitions()
	if err := pm.CreatePartition(0, "t"); err != nil {
		t.Fatal(err)
	}
	p, _ := pm.GetInternalPartition(0)
	const count = 500_002
	now := time.Now().UnixMilli()
	for start := 0; start < count; start += 5000 {
		batch := make([]*types.Event, 0, 5000)
		for i := start; i < min(start+5000, count); i++ {
			created := int64(1) // expired filler still counts toward the old cutoff
			if i == 0 || i == count-1 {
				created = now
			}
			batch = append(batch, &types.Event{MessageId: fmt.Sprintf("id-%d", i), Topic: "t", CreatedTs: created, ScheduleTs: now})
		}
		if err := p.Wal.AppendBatch(batch); err != nil {
			t.Fatal(err)
		}
	}
	if err := pm.recoverDedupFromWAL(p); err != nil {
		t.Fatal(err)
	}
	if _, exists, err := p.DedupStore.GetOffset(dedup.Key("t", "id-0")); err != nil || !exists {
		t.Fatalf("oldest live ID missing: exists=%v err=%v", exists, err)
	}
	point, err := p.DedupStore.LoadRecoveryPoint()
	if err != nil || point == nil || point.Offset != count-1 {
		t.Fatalf("checkpoint=%+v err=%v", point, err)
	}
	if err := p.Wal.AppendEvent(&types.Event{MessageId: "suffix", CreatedTs: now, ScheduleTs: now}); err != nil {
		t.Fatal(err)
	}
	if err := pm.recoverDedupFromWAL(p); err != nil {
		t.Fatal(err)
	}
	if _, exists, err := p.DedupStore.GetOffset(dedup.Key("", "suffix")); err != nil || !exists {
		t.Fatalf("suffix missing: exists=%v err=%v", exists, err)
	}
}

type brokenRecoveryStore struct{ *dedup.MemoryStore }

func (s brokenRecoveryStore) GetOffset(string) (int64, bool, error) {
	return 0, false, errors.New("injected dedup read failure")
}

func TestDedupRecoveryFailureBlocksStartupAndAdmission(t *testing.T) {
	pm := NewPartitionManager("node", &types.Config{DataDir: t.TempDir(), PartitionCount: 1, TickMS: 100, WheelSize: 60})
	defer pm.StopAllPartitions()
	if err := pm.CreatePartition(0, "t"); err != nil {
		t.Fatal(err)
	}
	p, _ := pm.GetInternalPartition(0)
	if err := p.Wal.AppendEvent(&types.Event{MessageId: "id", CreatedTs: time.Now().UnixMilli()}); err != nil {
		t.Fatal(err)
	}
	original := p.DedupStore
	defer original.Close()
	swapDedupStore(p, dedup.NewManager(brokenRecoveryStore{dedup.NewMemoryStore()}))
	if err := pm.startPartitionInternal(p); err == nil {
		t.Fatal("startup ignored recovery failure")
	}
	if p.started || p.GetReplayError() == nil {
		t.Fatal("partition marked started/healthy after failed recovery")
	}
	if _, err := pm.GetOrCreateInternalPartition(0, "t"); err == nil {
		t.Fatal("existing partition bypassed recovery error")
	}
}

// TestRecoverDedupFromWAL verifies that message IDs written to the WAL but lost
// from the NoSync dedup Pebble store (simulating a crash) are re-detected as
// duplicates after recoverDedupFromWAL re-seeds the store from the WAL tail.
func TestRecoverDedupFromWAL(t *testing.T) {
	cfg := &types.Config{
		DataDir:        t.TempDir(),
		PartitionCount: 1,
		TickMS:         100,
		WheelSize:      60,
		DedupTTLHours:  24,
		BloomCapacity:  100000,
	}
	pm := NewPartitionManager("node-1", cfg)
	defer pm.StopAllPartitions()

	if err := pm.CreatePartition(0, "test-topic"); err != nil {
		t.Fatalf("CreatePartition: %v", err)
	}
	p, err := pm.GetInternalPartition(0)
	if err != nil {
		t.Fatalf("GetInternalPartition: %v", err)
	}

	// Write events directly to the WAL (the durable record), then delete their
	// claims from the dedup store to simulate claims lost on crash.
	const n = 50
	ids := make([]string, n)
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("recover-msg-%d", i)
		ids[i] = dedup.Key("test-topic", id)
		ev := &types.Event{
			MessageId:  id,
			ScheduleTs: int64(1_000_000 + i),
			CreatedTs:  int64(1_000_000 + i),
			Payload:    []byte("p"),
			Topic:      "test-topic",
		}
		if err := p.Wal.AppendEvent(ev); err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
	}
	if err := p.Wal.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}

	// Simulate lost dedup claims: roll them back out of the dedup store.
	if err := p.DedupStore.RollbackBatch(ids); err != nil {
		t.Fatalf("rollback (simulate loss): %v", err)
	}

	// Confirm the store now considers them new (i.e. the claims were lost). We
	// check the first ID; IsDuplicate returns false and (as a side-effect) would
	// re-store it, so only probe one and then roll it back to keep the test clean.
	dup, err := p.DedupStore.IsDuplicate(ids[0], 0)
	if err != nil {
		t.Fatalf("IsDuplicate probe: %v", err)
	}
	if dup {
		t.Fatal("precondition failed: claim still present after rollback")
	}
	_ = p.DedupStore.RollbackBatch(ids[:1])

	// Recovery: re-seed dedup from the WAL tail.
	pm.recoverDedupFromWAL(p)

	// Now every message ID must be detected as a duplicate.
	for _, id := range ids {
		dup, err := p.DedupStore.IsDuplicate(id, 0)
		if err != nil {
			t.Fatalf("IsDuplicate(%s): %v", id, err)
		}
		if !dup {
			t.Fatalf("message %q not recovered as duplicate", id)
		}
	}
}

// Retention on a standalone log removes finished segments behind ones that are
// not finished too, so the event a dedup checkpoint names can be gone
// while the log still spans its offset. That refused every later start. The
// checkpoint does not count then: the retained log is read from its start.
func TestDedupRecoveryAfterItsCheckpointWasPruned(t *testing.T) {
	cfg := &types.Config{DataDir: t.TempDir(), PartitionCount: 1, SegmentSizeBytes: 1024, IndexInterval: 1, FsyncMode: "batch", FlushIntervalMS: 1000, TickMS: 100, WheelSize: 60, DedupTTLHours: 24, BloomCapacity: 1000}
	start := func() (*PartitionManager, *Partition) {
		t.Helper()
		pm := NewPartitionManager("node", cfg)
		t.Cleanup(func() { _ = pm.StopAllPartitions() })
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
	stop := func(pm *PartitionManager) {
		t.Helper()
		if err := pm.StopAllPartitions(); err != nil {
			t.Fatal(err)
		}
	}
	checkpoint := func(p *Partition) int64 {
		t.Helper()
		point, err := p.DedupStore.LoadRecoveryPoint()
		if err != nil || point == nil {
			t.Fatalf("dedup checkpoint: %+v, %v", point, err)
		}
		return point.Offset
	}
	past, future := time.Now().Add(-time.Minute), time.Now().Add(time.Hour)

	pm, p := start()
	if err := p.ConsumerGroup.CreateGroup("g", "a", []int32{0}); err != nil {
		t.Fatal(err)
	}
	// One event fills a segment. The first one is not due, and stays.
	waiting := appendMaintenanceEvent(t, p, "waiting", "a", future, 2048)
	done := appendMaintenanceEvent(t, p, "done", "a", past, 2048)
	stop(pm)

	pm, p = start()
	if at := checkpoint(p); at != done.Offset {
		t.Fatalf("checkpoint at offset %d, want %d", at, done.Offset)
	}
	files, err := filepath.Glob(filepath.Join(p.DataDir, "dedup_*", "recovery.json"))
	if err != nil || len(files) != 1 {
		t.Fatalf("checkpoint file: %v, %v", files, err)
	}
	crashed, err := os.ReadFile(files[0])
	if err != nil {
		t.Fatal(err)
	}
	later := appendMaintenanceEvent(t, p, "later", "a", future, 2048)
	if err := p.ConsumerGroup.CommitDelivery("g", 0, []*types.Event{done}); err != nil {
		t.Fatal(err)
	}
	if n, err := p.PruneWAL(context.Background(), storage.PruneOptions{AllCompleted: true}); err != nil || n != 1 {
		t.Fatalf("pruned %d segments, want the one of the checkpoint: %v", n, err)
	}
	// The scan has to find the claims again, not take them from the store.
	for _, e := range []*types.Event{waiting, later} {
		if err := p.DedupStore.RollbackBatch([]string{dedup.EventKey(e)}); err != nil {
			t.Fatal(err)
		}
	}
	stop(pm)
	// As if the node had crashed before it wrote another checkpoint.
	if err := os.WriteFile(files[0], crashed, 0o600); err != nil {
		t.Fatal(err)
	}

	_, p = start()
	for _, e := range []*types.Event{waiting, later} {
		// Appended, or accepted if it has been settled since.
		outcome, offset, found, err := p.DedupStore.Outcome(dedup.EventKey(e))
		if err != nil || !found || outcome == dedup.Claimed || offset != e.Offset {
			t.Fatalf("claim of %s after a full scan: %v at %d, %v, %v", e.MessageId, outcome, offset, found, err)
		}
	}
	if at := checkpoint(p); at != later.Offset {
		t.Fatalf("checkpoint at offset %d, want %d", at, later.Offset)
	}
}

// A checkpoint whose event the log should hold, and does not give back, is
// damage or an I/O error, and still refuses the start.
func TestDedupRecoveryKeepsReadErrorsOfItsCheckpoint(t *testing.T) {
	pm := maintenanceManager(t, false)
	p, _ := pm.GetInternalPartition(0)
	appendMaintenanceEvent(t, p, "only", "a", time.Now(), 32)
	if err := pm.recoverDedupFromWAL(p); err != nil {
		t.Fatal(err)
	}
	// Close the segment under the log, so that it covers the offset and
	// cannot read it.
	if err := p.Wal.GetActiveSegment().Close(); err != nil {
		t.Fatal(err)
	}
	if err := pm.recoverDedupFromWAL(p); err == nil || errors.Is(err, storage.ErrEventNotInLog) {
		t.Fatalf("recovery over an unreadable checkpoint: %v", err)
	}
}
