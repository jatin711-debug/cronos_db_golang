package partition

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/internal/dedup"
	"github.com/jatin711-debug/cronos_db_golang/internal/storage"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

// segmentEvents are entries that are due and fill a segment each.
func segmentEvents(from, n int, term int64) []*types.Event {
	events := followedEvents(from, n, term)
	for _, e := range events {
		e.Payload, e.ScheduleTs = make([]byte, 2048), time.Now().Add(-time.Minute).UnixMilli()
	}
	return events
}

func durablePoint(t *testing.T, p *Partition) (path string, point dedup.RecoveryPoint) {
	t.Helper()
	path = filepath.Join(p.DataDir, fmt.Sprintf("dedup_%d", p.ID), "recovery.json")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, &point); err != nil {
		t.Fatal(err)
	}
	return path, point
}

// The leader has removed finished entries, and this replica has them still. It
// keeps them until it knows that they are committed and has recorded their IDs.
func TestFollowerRecordsMessageIDsBeforeItDropsTheEntries(t *testing.T) {
	cfg := replicatedTestConfig(t)
	cfg.SegmentSizeBytes = 1024
	pm := NewPartitionManager("node-1", cfg)
	defer pm.Close()
	p, err := pm.GetOrCreateInternalPartition(0, "orders")
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range segmentEvents(0, 6, 1) {
		if err := p.Wal.AppendReplicatedBatch([]*types.Event{e}); err != nil {
			t.Fatal(err)
		}
	}
	follow := func(start int64) {
		t.Helper()
		p.ReplicateMu.Lock()
		defer p.ReplicateMu.Unlock()
		if err := p.FollowLogStart(start); err != nil {
			t.Fatal(err)
		}
	}
	follow(4)
	follow(4)
	time.Sleep(2 * dedupFollowInterval)
	if first := p.Wal.GetFirstOffset(); first != 0 {
		t.Fatalf("entries before offset %d are gone, and their IDs are not recorded", first)
	}
	p.NoteCommitted(4, 5)
	waitUntil(t, "the replica to drop the entries", func() bool { return p.Wal.GetFirstOffset() == 4 })
	for i := range 6 {
		wantOutcome(t, p, fmt.Sprintf("t1-%d", i), dedup.Accepted, i < 4)
	}
	if p.idsMissing.Load() != 0 {
		t.Fatal("the replica asks for IDs that it has")
	}
}

// Retention leaves an entry whose publish has not recorded the ID yet, and one
// whose ID is not on disk.
func TestRetentionWaitsForTheMessageIDs(t *testing.T) {
	pm := maintenanceManager(t, false)
	p, err := pm.GetInternalPartition(0)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.ConsumerGroup.CreateGroup("g", "a", []int32{0}); err != nil {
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
	publishing := p.BeginPublish()
	done := appendMaintenanceEvent(t, p, "done", "a", time.Now().Add(-time.Hour), 2048)
	if err := p.ConsumerGroup.CommitDelivery("g", 0, []*types.Event{done}); err != nil {
		p.EndPublish(publishing)
		t.Fatal(err)
	}
	n, waits := prune(), gauge(t, "cronos_retention_blocking_offset", map[string]string{"partition": "0", "reason": "message_ids"})
	putErr := p.DedupStore.Put(dedup.EventKey(done), done.Offset, done.CreatedTs)
	p.EndPublish(publishing)
	if n != 0 || waits != float64(done.Offset) || putErr != nil {
		t.Fatalf("removed %d segments, and waits at offset %v for an ID, want 0 and %d (%v)", n, waits, done.Offset, putErr)
	}
	if n := prune(); n != 1 {
		t.Fatalf("removed %d segments once the ID was recorded, want 1", n)
	}
	if _, point := durablePoint(t, p); point.SettledNext != done.Offset+1 {
		t.Fatalf("the entry is gone, and on disk are the IDs before offset %d", point.SettledNext)
	}
}

// Up to v1.0.0-rc.2 the point on disk did not say which IDs may be those of
// publishes that nobody accepted, and which are missing. An ID whose event was
// removed after an upgrade was accepted again.
func TestMessageIDsAfterAnUpgradeFromAPointWithoutSettledIDs(t *testing.T) {
	cfg := replicatedTestConfig(t)
	cfg.SegmentSizeBytes = 1024
	open := func() (*PartitionManager, *Partition) {
		t.Helper()
		pm := NewPartitionManager("node-1", cfg)
		t.Cleanup(func() { pm.Close() })
		p, err := pm.GetOrCreateInternalPartition(0, "orders")
		if err != nil {
			t.Fatal(err)
		}
		return pm, p
	}
	pm, p := open()
	events := segmentEvents(0, 8, 1)
	for _, e := range events {
		if err := p.Wal.AppendReplicatedBatch([]*types.Event{e}); err != nil {
			t.Fatal(err)
		}
	}
	if err := pm.recoverDedupFromWAL(p); err != nil { // as a promotion that was not completed
		t.Fatal(err)
	}
	if err := p.saveDedupPoint(); err != nil {
		t.Fatal(err)
	}
	path, point := durablePoint(t, p)
	if dropped, err := p.Wal.DropBelow(2); err != nil || dropped != 2 {
		t.Fatal(err)
	}
	pm.Close()
	old, err := json.Marshal(map[string]any{"offset": point.Offset, "term": point.Term, "message_id": point.MessageID})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, old, 0o600); err != nil {
		t.Fatal(err)
	}

	_, p = open()
	waitUntil(t, "the replica to look at its log", func() bool { return p.dedupNext.Load() == 8 })
	if settled := p.dedupSettled.Load(); settled != 2 {
		t.Fatalf("the IDs before offset %d count as settled, want 2, where the log begins", settled)
	}
	p.dedupProgress.mu.Lock()
	missing := p.dedupProgress.missing
	p.dedupProgress.mu.Unlock()
	if missing == nil || *missing != (offsetRange{0, 1}) {
		t.Fatalf("entries whose IDs are missing: %+v, want 0-1", missing)
	}
	p.NoteCommitted(6, 7)
	waitUntil(t, "the replica to settle the committed IDs", func() bool { return p.dedupSettled.Load() == 6 })
	wantOutcome(t, p, "t1-2", dedup.Accepted, true)
	wantOutcome(t, p, "t1-5", dedup.Accepted, true)
	wantOutcome(t, p, "t1-6", dedup.Appended, true)
	if err := p.saveDedupPoint(); err != nil {
		t.Fatal(err)
	}
	if _, point = durablePoint(t, p); point.Offset != 7 || point.SettledNext != 6 || point.MissingFrom != 0 || point.MissingNext != 2 {
		t.Fatalf("on disk: %+v", point)
	}
}

// The events that a split copies have not been published to the new partition.
// Their IDs are read from its log.
func TestSplitRecordsTheMessageIDsOfTheNewPartition(t *testing.T) {
	pm := maintenanceManager(t, false)
	p, _ := pm.GetInternalPartition(0)
	for i := range 5 {
		appendMaintenanceEvent(t, p, fmt.Sprint("event-", i), "a", time.Now().Add(time.Hour), 32)
	}
	if err := NewSplitManager(pm).SplitPartition(0, 2, 0, ""); err != nil {
		t.Fatal(err)
	}
	split, err := pm.GetInternalPartition(2)
	if err != nil {
		t.Fatal(err)
	}
	last := split.Wal.GetLastOffset()
	if last < 0 {
		t.Fatal("the split moved nothing")
	}
	moved, err := split.Wal.ReadEvents(0, last)
	if err != nil || len(moved) == 0 {
		t.Fatalf("the new partition's log: %v, %v", moved, err)
	}
	waitUntil(t, "the IDs to be recorded", func() bool {
		for _, e := range moved {
			if _, _, found, err := split.DedupStore.Outcome(dedup.EventKey(e)); err != nil || !found {
				return false
			}
		}
		return true
	})
}

// diskFullStore is a dedup store that cannot write to the disk.
type diskFullStore struct {
	countingStore
	point *dedup.RecoveryPoint
}

func (s diskFullStore) LoadRecoveryPoint() (*dedup.RecoveryPoint, error) { return s.point, nil }

func (s diskFullStore) SaveRecoveryPoint(dedup.RecoveryPoint) error { return syscall.ENOSPC }

func (s diskFullStore) DropRecoveryPoint() error {
	if s.point != nil {
		*s.point = dedup.RecoveryPoint{}
	}
	return nil
}

// On a full disk the IDs cannot be written, and removing events is what makes
// room.
func TestRetentionMakesRoomOnAFullDisk(t *testing.T) {
	pm := maintenanceManager(t, false)
	p, err := pm.GetInternalPartition(0)
	if err != nil {
		t.Fatal(err)
	}
	original := p.DedupStore
	defer original.Close()
	swapDedupStore(p, dedup.NewManager(diskFullStore{countingStore: countingStore{dedup.NewMemoryStore(), &atomic.Int64{}}}))
	knowIDs(t, pm, p)
	if err := p.ConsumerGroup.CreateGroup("g", "a", []int32{0}); err != nil {
		t.Fatal(err)
	}
	done := appendMaintenanceEvent(t, p, "done", "a", time.Now().Add(-time.Hour), 2048)
	if err := p.ConsumerGroup.CommitDelivery("g", 0, []*types.Event{done}); err != nil {
		t.Fatal(err)
	}
	if n, err := p.PruneWAL(context.Background(), storage.PruneOptions{AllCompleted: true}); err != nil || n != 1 {
		t.Fatalf("removed %d segments, want 1: %v", n, err)
	}
}

// With min-insync-replicas 1 a follower brings back its note of how far the IDs are
// recorded before it empties its log. On a full disk it cannot write that, and
// emptying the log is what makes room.
func TestAFollowerRestartsItsLogOnAFullDisk(t *testing.T) {
	cfg := replicatedTestConfig(t)
	cfg.SegmentSizeBytes, cfg.MinInSyncReplicas = 1024, 1
	pm := NewPartitionManager("node-1", cfg)
	defer pm.Close()
	p, err := pm.GetOrCreateInternalPartition(0, "orders")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pm.FenceLocalReplica(0, 1); err != nil {
		t.Fatal(err)
	}
	if err := p.Wal.AppendReplicatedBatch(segmentEvents(0, 10, 1)); err != nil {
		t.Fatal(err)
	}
	p.ReplicateMu.Lock()
	defer p.ReplicateMu.Unlock()
	p.NoteAgreed(10, 9)
	waitUntil(t, "the IDs to be recorded", func() bool { return p.dedupSettled.Load() == 10 })
	if err := p.saveDedupPoint(); err != nil {
		t.Fatal(err)
	}
	// Another leader, which has not shown yet that it has these events.
	if err := p.PersistEpoch(2); err != nil {
		t.Fatal(err)
	}
	point, err := p.DedupStore.LoadRecoveryPoint()
	if err != nil || point.SettledNext != 10 {
		t.Fatalf("the durable point is %+v, %v", point, err)
	}
	original := p.DedupStore
	defer original.Close()
	swapDedupStore(p, dedup.NewManager(diskFullStore{countingStore: countingStore{dedup.NewMemoryStore(), &atomic.Int64{}}, point: point}))
	if err := p.FollowLogStart(20); err != nil {
		t.Fatalf("the log stays: %v", err)
	}
	if first := p.Wal.GetFirstOffset(); first != 20 || point.SettledNext != 0 {
		t.Fatalf("the log starts at %d, want 20, and the durable point is %+v, want none", first, point)
	}
	p.dedupProgress.mu.Lock()
	defer p.dedupProgress.mu.Unlock()
	if missing := p.dedupProgress.missing; missing == nil || *missing != (offsetRange{0, 19}) {
		t.Fatalf("the replica asks for the IDs of %v, want 0-19", missing)
	}
}
