package partition

import (
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/internal/dedup"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

// countingStore counts the message IDs that are looked up, which a recovery
// from the log does for each event it reads.
type countingStore struct {
	*dedup.MemoryStore
	lookups *atomic.Int64
}

func (s countingStore) GetOffset(id string) (int64, bool, error) {
	s.lookups.Add(1)
	return s.MemoryStore.GetOffset(id)
}

func (s countingStore) PutBatch(ids []string, offsets, created []int64) error {
	for i, id := range ids {
		if err := s.Put(id, offsets[i], created[i]); err != nil {
			return err
		}
	}
	return nil
}

// swapDedupStore gives the partition a store of the test's, of which nothing is
// known yet. The partition already works on its own one in the background.
func swapDedupStore(p *Partition, store *dedup.Manager) {
	p.dedupProgress.mu.Lock()
	defer p.dedupProgress.mu.Unlock()
	p.DedupStore = store
	p.dedupReached(nil)
}

// setReplicated makes an open partition one of a replicated log, or not. Only
// tests change that, and the partition reads it in the background.
func setReplicated(p *Partition, replicated bool) {
	p.dedupProgress.mu.Lock()
	defer p.dedupProgress.mu.Unlock()
	p.replicated = replicated
}

func followedEvents(from, n int, term int64) []*types.Event {
	events := make([]*types.Event, n)
	for i := range events {
		events[i] = &types.Event{MessageId: fmt.Sprintf("t%d-%d", term, from+i), Topic: "orders", Payload: []byte("p"),
			Offset: int64(from + i), Term: term, CreatedTs: time.Now().UnixMilli(), ScheduleTs: time.Now().Add(time.Hour).UnixMilli()}
	}
	return events
}

func wantOutcome(t *testing.T, p *Partition, id string, want dedup.Outcome, wantFound bool) {
	t.Helper()
	outcome, _, found, err := p.DedupStore.Outcome(dedup.Key("orders", id))
	if err != nil || found != wantFound || (found && outcome != want) {
		t.Fatalf("%s: outcome %v found=%v err=%v, want %v found=%v", id, outcome, found, err, want, wantFound)
	}
}

// A node that has followed a partition for a long time read all of its log for
// the message IDs when it was made leader, and took no publish meanwhile. It
// reads the part now that was not known to be committed.
func TestPromotionReadsOnlyWhatItDidNotRecordAsAFollower(t *testing.T) {
	pm := NewPartitionManager("node-1", replicatedTestConfig(t))
	defer pm.Close()
	p, err := pm.GetOrCreateInternalPartition(0, "orders")
	if err != nil {
		t.Fatal(err)
	}
	original := p.DedupStore
	defer original.Close()
	store := countingStore{dedup.NewMemoryStore(), &atomic.Int64{}}
	swapDedupStore(p, dedup.NewManager(store))

	const committed, tail = 25_000, 7 // more than one piece of the log
	if err := p.Wal.AppendReplicatedBatch(followedEvents(0, committed+tail, 3)); err != nil {
		t.Fatal(err)
	}
	p.NoteCommitted(committed, committed+tail-1)
	waitUntil(t, "the committed IDs to be recorded", func() bool {
		p.dedupProgress.mu.Lock()
		defer p.dedupProgress.mu.Unlock()
		return p.dedupProgress.reached != nil && p.dedupProgress.reached.Offset == committed-1
	})
	// A committed entry is an accepted publish. The rest may never be.
	wantOutcome(t, p, "t3-0", dedup.Accepted, true)
	wantOutcome(t, p, fmt.Sprintf("t3-%d", committed-1), dedup.Accepted, true)
	wantOutcome(t, p, fmt.Sprintf("t3-%d", committed), dedup.Accepted, false)

	store.lookups.Store(0)
	if err := pm.PromoteToLeader(0, 4); err != nil {
		t.Fatal(err)
	}
	if got := store.lookups.Load(); got != tail {
		t.Fatalf("the promotion looked at %d events, want the last %d", got, tail)
	}
	wantOutcome(t, p, fmt.Sprintf("t3-%d", committed), dedup.Appended, true)
	wantOutcome(t, p, "t3-1", dedup.Accepted, true)
}

// What only a former leader wrote leaves the log, and its message ID is free
// for the retry of a publish that nobody accepted.
func TestFollowerRecordsNothingThatCanLeaveTheLog(t *testing.T) {
	pm := NewPartitionManager("node-1", replicatedTestConfig(t))
	defer pm.Close()
	p, err := pm.GetOrCreateInternalPartition(0, "orders")
	if err != nil {
		t.Fatal(err)
	}
	record := func() {
		t.Helper()
		if err := pm.recordCommittedIDs(p); err != nil {
			t.Fatal(err)
		}
	}
	if err := p.Wal.AppendReplicatedBatch(followedEvents(0, 20, 1)); err != nil {
		t.Fatal(err)
	}
	record()
	wantOutcome(t, p, "t1-0", dedup.Accepted, false) // a leader that does not say what is committed

	p.NoteCommitted(100, 9) // as far as the logs are known to agree
	p.NoteCommitted(5, 19)  // an old request that comes late
	record()
	wantOutcome(t, p, "t1-9", dedup.Accepted, true)
	wantOutcome(t, p, "t1-10", dedup.Accepted, false)

	// The next leader has something else from offset 12 on.
	if _, err := p.CutLog(12); err != nil {
		t.Fatal(err)
	}
	if err := p.Wal.AppendReplicatedBatch(followedEvents(12, 8, 2)); err != nil {
		t.Fatal(err)
	}
	p.NoteCommitted(16, 19)
	record()
	wantOutcome(t, p, "t1-11", dedup.Accepted, true)
	wantOutcome(t, p, "t1-12", dedup.Accepted, false)
	wantOutcome(t, p, "t2-15", dedup.Accepted, true)
	wantOutcome(t, p, "t2-16", dedup.Accepted, false)
}

// A start and a promotion record the IDs up to the end of the log. If the end
// goes then, the follower continues from the cut, not from the log's start.
func TestFollowerContinuesFromACut(t *testing.T) {
	pm := NewPartitionManager("node-1", replicatedTestConfig(t))
	defer pm.Close()
	p, err := pm.GetOrCreateInternalPartition(0, "orders")
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Wal.AppendReplicatedBatch(followedEvents(0, 20, 1)); err != nil {
		t.Fatal(err)
	}
	if err := pm.recoverDedupFromWAL(p); err != nil {
		t.Fatal(err)
	}
	start := func() int64 {
		t.Helper()
		p.dedupProgress.mu.Lock()
		defer p.dedupProgress.mu.Unlock()
		from, err := p.dedupStart()
		if err != nil {
			t.Fatal(err)
		}
		return from
	}
	if got := start(); got != 20 {
		t.Fatalf("continues at %d after a recovery, want 20", got)
	}
	if _, err := p.CutLog(15); err != nil {
		t.Fatal(err)
	}
	if err := p.Wal.AppendReplicatedBatch(followedEvents(15, 10, 2)); err != nil {
		t.Fatal(err)
	}
	if got := start(); got != 15 {
		t.Fatalf("continues at %d after the log was cut at 15", got)
	}
	if _, err := p.CutLog(0); err != nil {
		t.Fatal(err)
	}
	if err := p.Wal.AppendReplicatedBatch(followedEvents(0, 30, 3)); err != nil {
		t.Fatal(err)
	}
	if got := start(); got != 0 {
		t.Fatalf("continues at %d after the whole log was replaced", got)
	}
}

// The next start of the node reads on from where the follower had got to.
func TestStopKeepsWhatAFollowerRecorded(t *testing.T) {
	cfg := replicatedTestConfig(t)
	pm := NewPartitionManager("node-1", cfg)
	p, err := pm.GetOrCreateInternalPartition(0, "orders")
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Wal.AppendReplicatedBatch(followedEvents(0, 20, 1)); err != nil {
		t.Fatal(err)
	}
	p.NoteCommitted(18, 19)
	if err := pm.recordCommittedIDs(p); err != nil {
		t.Fatal(err)
	}
	if err := pm.Close(); err != nil {
		t.Fatal(err)
	}

	pm = NewPartitionManager("node-1", cfg)
	defer pm.Close()
	if err := pm.CreatePartition(0, "orders"); err != nil {
		t.Fatal(err)
	}
	if p, err = pm.GetInternalPartition(0); err != nil {
		t.Fatal(err)
	}
	if point, err := p.DedupStore.LoadRecoveryPoint(); err != nil || point == nil || point.Offset != 17 {
		t.Fatalf("recovery point %+v (%v), want offset 17", point, err)
	}
	wantOutcome(t, p, "t1-17", dedup.Accepted, true)
}

// A filter is for the publishes a leader takes.
func TestOnlyALeaderHasAFilter(t *testing.T) {
	pm := NewPartitionManager("node-1", replicatedTestConfig(t))
	defer pm.Close()
	p, err := pm.GetOrCreateInternalPartition(0, "orders")
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Wal.AppendReplicatedBatch(followedEvents(0, 20, 1)); err != nil {
		t.Fatal(err)
	}
	p.NoteCommitted(10, 19)
	if err := pm.recordCommittedIDs(p); err != nil {
		t.Fatal(err)
	}
	filter := func() uint64 {
		stats, err := p.DedupStore.Counters()
		if err != nil {
			t.Fatal(err)
		}
		return stats.BloomMemoryBytes
	}
	if got := filter(); got != 0 {
		t.Fatalf("a follower has a filter of %d bytes", got)
	}
	if err := pm.PromoteToLeader(0, 2); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "the leader's filter", func() bool { return filter() > 0 })
	if err := pm.DemoteFromLeader(0); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "the filter to be freed", func() bool { return filter() == 0 })
}

// A replica reads its log for message IDs when it starts. It learns only later
// that the publishes were accepted, perhaps after another restart.
func TestIDsReadAtAStartAreAcceptedOnceCommitted(t *testing.T) {
	cfg := replicatedTestConfig(t)
	open := func() (*PartitionManager, *Partition) {
		t.Helper()
		pm := NewPartitionManager("node-1", cfg)
		p, err := pm.GetOrCreateInternalPartition(0, "orders")
		if err != nil {
			t.Fatal(err)
		}
		return pm, p
	}
	settle := func(pm *PartitionManager, p *Partition) {
		t.Helper()
		if err := pm.settleAppended(p); err != nil {
			t.Fatal(err)
		}
	}
	pm, p := open()
	if err := p.Wal.AppendReplicatedBatch(followedEvents(0, 20, 1)); err != nil {
		t.Fatal(err)
	}
	if err := pm.recoverDedupFromWAL(p); err != nil {
		t.Fatal(err)
	}
	settle(pm, p)
	wantOutcome(t, p, "t1-0", dedup.Appended, true)
	p.NoteCommitted(10, 19)
	settle(pm, p)
	wantOutcome(t, p, "t1-9", dedup.Accepted, true)
	wantOutcome(t, p, "t1-10", dedup.Appended, true)
	pm.Close()

	pm, p = open()
	defer func() { pm.Close() }()
	if err := pm.recoverDedupFromWAL(p); err != nil {
		t.Fatal(err)
	}
	p.NoteCommitted(20, 19)
	settle(pm, p)
	wantOutcome(t, p, "t1-19", dedup.Accepted, true)
	if p.dedupProgress.appended != nil {
		t.Fatalf("still to settle: %+v", *p.dedupProgress.appended)
	}
}
