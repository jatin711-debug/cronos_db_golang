package partition

import (
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/internal/dedup"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

// flakyRecoveryStore fails as many lookups as it is told to.
type flakyRecoveryStore struct {
	*dedup.MemoryStore
	failures *atomic.Int32
}

func (s flakyRecoveryStore) GetOffset(id string) (int64, bool, error) {
	if s.failures.Add(-1) >= 0 {
		return 0, false, errors.New("injected dedup read failure")
	}
	return s.MemoryStore.GetOffset(id)
}

// partitionWithFlakyRecovery has one event in its log that is due in an hour,
// and a dedup store that fails the next lookups.
func partitionWithFlakyRecovery(t *testing.T, cfg *types.Config, failures int32) (*PartitionManager, *Partition) {
	t.Helper()
	pm := NewPartitionManager("node-1", cfg)
	t.Cleanup(func() { pm.StopAllPartitions() })
	if err := pm.CreatePartition(0, "orders"); err != nil {
		t.Fatal(err)
	}
	p, err := pm.GetInternalPartition(0)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	if err := p.Wal.AppendEvent(&types.Event{MessageId: "id", Topic: "orders", CreatedTs: now.UnixMilli(), ScheduleTs: now.Add(time.Hour).UnixMilli()}); err != nil {
		t.Fatal(err)
	}
	original := p.DedupStore
	t.Cleanup(func() { original.Close() })
	store := flakyRecoveryStore{dedup.NewMemoryStore(), &atomic.Int32{}}
	store.failures.Store(failures)
	p.DedupStore = dedup.NewManager(store)
	return pm, p
}

func wantOpens(t *testing.T, pm *PartitionManager, within time.Duration) {
	t.Helper()
	var err error
	for deadline := time.Now().Add(within); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if _, err = pm.GetOrCreateInternalPartition(0, "orders"); err == nil {
			return
		}
	}
	t.Fatalf("the partition did not recover within %v: %v", within, err)
}

// One read that failed at the start kept a partition shut until the node was
// started again. It is closed for as long as the recovery fails, and no longer.
func TestPartitionOpensOnceItsRecoverySucceeds(t *testing.T) {
	pm, p := partitionWithFlakyRecovery(t, &types.Config{DataDir: t.TempDir(), PartitionCount: 1, TickMS: 100, WheelSize: 60, DedupTTLHours: 1}, 2)
	if err := pm.StartPartition(0); err == nil {
		t.Fatal("started although its recovery failed")
	}
	// The next attempt fails as well.
	for start := time.Now(); time.Since(start) < 1500*time.Millisecond; time.Sleep(20 * time.Millisecond) {
		if _, err := pm.GetOrCreateInternalPartition(0, "orders"); err == nil {
			t.Fatal("opened before its recovery had succeeded")
		}
	}
	wantOpens(t, pm, 10*time.Second)
	if timers := p.Scheduler.GetStats().ActiveTimers; timers != 1 {
		t.Fatalf("%d timers scheduled after the recovery, want 1", timers)
	}
	if err := pm.StartPartition(0); err != nil {
		t.Fatal(err)
	}
	if _, exists, err := p.DedupStore.GetOffset(dedup.Key("orders", "id")); err != nil || !exists {
		t.Fatalf("the message ID was not recovered: exists=%v err=%v", exists, err)
	}
}

// A replica whose promotion failed that way was closed to every later leader
// too, and could not be promoted again.
func TestReplicaFollowsAndLeadsAfterAFailedPromotion(t *testing.T) {
	pm, p := partitionWithFlakyRecovery(t, replicatedTestConfig(t), 0)
	if err := pm.StartPartition(0); err != nil {
		t.Fatal(err)
	}
	// The start has recovered what is in the log, so there is a new entry.
	if err := p.Wal.AppendEvent(&types.Event{MessageId: "id-2", Topic: "orders", CreatedTs: time.Now().UnixMilli(), ScheduleTs: time.Now().Add(time.Hour).UnixMilli()}); err != nil {
		t.Fatal(err)
	}
	flaky := flakyRecoveryStore{dedup.NewMemoryStore(), &atomic.Int32{}}
	flaky.failures.Store(1)
	p.DedupStore = dedup.NewManager(flaky)
	if err := pm.PromoteToLeader(0, 5); err == nil {
		t.Fatal("promoted although its recovery failed")
	}
	if p.IsLeader() {
		t.Fatal("leads after a failed promotion")
	}
	if _, err := pm.GetOrCreateInternalPartition(0, "orders"); err == nil {
		t.Fatal("open right after its recovery failed")
	}
	wantOpens(t, pm, 10*time.Second)
	if timers := p.Scheduler.GetStats().ActiveTimers; timers != 0 {
		t.Fatalf("a replica that does not lead has %d timers from the failed promotion", timers)
	}
	if err := pm.PromoteToLeader(0, 6); err != nil {
		t.Fatalf("promotion after the recovery: %v", err)
	}
	if timers := p.Scheduler.GetStats().ActiveTimers; timers != 2 {
		t.Fatalf("%d timers scheduled on the leader, want 2", timers)
	}
}

// An error that has failed the log itself is not something another attempt
// can mend: the partition stays closed until the node is started again.
func TestPartitionWithAFailedLogIsNotRecoveredAgain(t *testing.T) {
	pm, p := partitionWithFlakyRecovery(t, &types.Config{DataDir: t.TempDir(), PartitionCount: 1, TickMS: 100, WheelSize: 60, DedupTTLHours: 1}, 1)
	failed := errors.New("the log cannot be trusted")
	p.setReplayError(failed)
	if err := pm.StartPartition(0); err == nil {
		t.Fatal("started although its recovery failed")
	}
	time.Sleep(recoveryRetryFirst + 500*time.Millisecond)
	if _, err := pm.GetOrCreateInternalPartition(0, "orders"); !errors.Is(err, failed) {
		t.Fatalf("open returned %v, want %v", err, failed)
	}
	if p.recovering.Load() {
		t.Fatal("still trying to recover")
	}
}
