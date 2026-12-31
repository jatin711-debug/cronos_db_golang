package api

import (
	"context"
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/internal/dedup"
	"github.com/jatin711-debug/cronos_db_golang/internal/partition"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

func (r *replicaLog) wantRecorded(id string, want dedup.Outcome, wantFound bool) {
	r.t.Helper()
	outcome, offset, found, err := r.p.DedupStore.Outcome(dedup.Key("orders", id))
	if err != nil || found != wantFound || (found && outcome != want) {
		r.t.Fatalf("%s is recorded: %v, with outcome %v at offset %d (%v), want %v with outcome %v", id, found, outcome, offset, err, wantFound, want)
	}
}

// The IDs that a new leader reads from its log are at first those of publishes
// that may not have been accepted. Once it knows that they were, they are
// refused for as long as any other, also when the log has not got them any more.
func TestTakeover_AnIDIsRefusedAfterItsEventWasRemoved(t *testing.T) {
	t.Parallel()
	a, b, c := newPrunableReplica(t, "node-a"), newPrunableReplica(t, "node-b"), newPrunableReplica(t, "node-c")
	if err := a.pm.PromoteToLeader(0, 1); err != nil {
		t.Fatal(err)
	}
	for id, follower := range map[string]*replicaLog{"node-b": b, "node-c": c} {
		if err := a.pm.AddFollower(0, id, follower.serveReplication()); err != nil {
			t.Fatal(err)
		}
	}
	h := NewEventServiceHandler(a.pm, a.p.DedupStore, a.p.ConsumerGroup)
	for _, event := range bigOrders("order", 6) {
		resp, err := h.PublishBatch(context.Background(), &types.PublishBatchRequest{Events: []*types.Event{event}})
		if err != nil || resp.GetPublishedCount() != 1 {
			t.Fatalf("publish: %+v, %v", resp, err)
		}
	}
	b.waitOffsets("the follower's log", "[0 1 2 3 4 5]")
	c.waitOffsets("the other follower's log", "[0 1 2 3 4 5]")

	a.pm.DemoteFromLeader(0)
	if err := b.pm.PromoteToLeader(0, 2); err != nil {
		t.Fatal(err)
	}
	if err := b.pm.AddFollower(0, "node-c", c.serveReplication()); err != nil {
		t.Fatal(err)
	}
	if err := b.p.ConsumerGroup.CreateGroup("workers", "orders", []int32{0}); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the new leader records the IDs as accepted", func() bool {
		outcome, _, found, err := b.p.DedupStore.Outcome(dedup.Key("orders", "order-5"))
		return err == nil && found && outcome == dedup.Accepted
	})
	b.finish("workers", 0, 1, 2, 3)
	if n := b.prune(); n != 4 {
		t.Fatalf("%d events were removed, want 4", n)
	}
	h = NewEventServiceHandler(b.pm, b.p.DedupStore, b.p.ConsumerGroup)
	resp, err := h.PublishBatch(context.Background(), &types.PublishBatchRequest{Events: bigOrders("order", 1)})
	if err != nil || resp.GetPublishedCount() != 0 || resp.GetDuplicateCount() != 1 {
		t.Fatalf("an event that was delivered and removed was published again: %+v, %v", resp, err)
	}
}

// stalledSnapshot begins a copy of the log and sends nothing until end is closed.
type stalledSnapshot struct {
	types.UnimplementedReplicationServiceServer
	begun, end chan struct{}
}

func (s *stalledSnapshot) Snapshot(_ *types.ReplicationSnapshotRequest, stream types.ReplicationService_SnapshotServer) error {
	close(s.begun)
	select {
	case <-stream.Context().Done():
	case <-s.end:
	}
	return nil
}

// A copy of the leader's log can take minutes. A partition is started, asked
// about and stopped meanwhile.
func TestSnapshotCopy_DoesNotHoldUpThePartition(t *testing.T) {
	r := newReplicaLog(t, "node-b")
	source := &stalledSnapshot{begun: make(chan struct{}), end: make(chan struct{})}
	addr := serveReplicationService(t, source)
	copied := make(chan error, 1)
	go func() { copied <- r.pm.SyncPartitionFromLeader(0, addr) }()
	<-source.begun
	defer func() { <-copied }()
	defer close(source.end)

	within := func(what string, do func() error) {
		t.Helper()
		done := make(chan error, 1)
		go func() { done <- do() }()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("%s during the copy: %v", what, err)
			}
		case <-time.After(5 * time.Second):
			t.Errorf("%s waits for the copy", what)
		}
	}
	within("starting", func() error { return r.pm.StartPartition(0) })
	within("the position", func() error { r.pm.LocalReplicaPosition(0); return nil })
	within("demoting", func() error { r.pm.DemoteFromLeader(0); return nil })
	within("stopping", func() error { return r.pm.StopPartition(0) })
}

// With one in-sync replica a leader acknowledges what no other replica may have.
// A follower that has it must not keep its ID as that of an accepted publish: the
// next leader may not have the event, and then no log has.
func TestReplication_OneInSyncReplicaCommitsNothing(t *testing.T) {
	t.Parallel()
	replica := func(nodeID string) *replicaLog {
		cfg := &types.Config{DataDir: t.TempDir(), ClusterEnabled: true, PartitionCount: 1, ReplicationFactor: 3, MinInSyncReplicas: 1, TickMS: 10, WheelSize: 100, SegmentSizeBytes: 1 << 20, IndexInterval: 1, FsyncMode: "periodic", FlushIntervalMS: 50, DedupTTLHours: 24, BloomCapacity: 1000}
		pm := partition.NewPartitionManager(nodeID, cfg)
		pm.SetTermStartRequirement(func(int32) bool { return true })
		t.Cleanup(func() { pm.Close() })
		if err := pm.CreatePartition(0, "orders"); err != nil {
			t.Fatal(err)
		}
		p, err := pm.GetInternalPartition(0)
		if err != nil {
			t.Fatal(err)
		}
		return &replicaLog{t: t, pm: pm, h: NewReplicationServiceHandler(pm), p: p}
	}
	lead := func(r *replicaLog, epoch int64, followers map[string]*replicaLog) *EventServiceHandler {
		t.Helper()
		if err := r.pm.PromoteToLeader(0, epoch); err != nil {
			t.Fatal(err)
		}
		for id, follower := range followers {
			if err := r.pm.AddFollower(0, id, follower.serveReplication()); err != nil {
				t.Fatal(err)
			}
		}
		return NewEventServiceHandler(r.pm, r.p.DedupStore, r.p.ConsumerGroup)
	}
	a, b, c := replica("node-a"), replica("node-b"), replica("node-c")
	h := lead(a, 1, map[string]*replicaLog{"node-b": b})
	if resp, err := h.PublishBatch(context.Background(), &types.PublishBatchRequest{Events: orders("k", 1)}); err != nil || resp.GetPublishedCount() != 1 {
		t.Fatalf("publish: %+v, %v", resp, err)
	}
	eventually(t, "node-b has the event", func() bool { return b.p.Wal.GetLastOffset() == 1 })
	time.Sleep(5 * time.Second) // the leader tells an idle follower after 2 s, which records every 2 s
	b.wantRecorded("k-0", 0, false)
	a.pm.DemoteFromLeader(0)

	h = lead(c, 2, map[string]*replicaLog{"node-b": b}) // which does not have it
	if resp, err := h.PublishBatch(context.Background(), &types.PublishBatchRequest{Events: orders("other", 3)}); err != nil || resp.GetPublishedCount() != 3 {
		t.Fatalf("publish: %+v, %v", resp, err)
	}
	eventually(t, "node-b follows", func() bool { return b.p.Wal.GetLastOffset() == c.p.Wal.GetLastOffset() })
	c.pm.DemoteFromLeader(0)

	h = lead(b, 3, nil)
	if resp, err := h.Publish(context.Background(), &types.PublishRequest{Event: orders("k", 1)[0]}); err != nil || !resp.GetSuccess() {
		t.Fatalf("k-0 is in no log, and is refused: %+v, %v", resp, err)
	}
}

// A replica has read the IDs of its log. It gets the leader's instead, and the
// next leader cuts that below the point which the replica had read to.
func TestSnapshotCopy_IDsAreReadAgainAfterACut(t *testing.T) {
	r := newReplicaLog(t, "node-r")
	if resp := r.send("node-r0", 1, entries("a", 1, 0, 20)); !resp.GetSuccess() {
		t.Fatal(resp.GetError())
	}
	if err := r.pm.StartPartition(0); err != nil {
		t.Fatal(err)
	}
	r.wantRecorded("a-20", dedup.Appended, true)

	source := newReplicaLog(t, "node-l")
	source.send("node-r0", 1, entries("a", 1, 0, 5))
	if resp := source.send("node-l", 2, entries("l", 2, 6, 15)); !resp.GetSuccess() {
		t.Fatal(resp.GetError())
	}
	if err := r.pm.SyncPartitionFromLeader(0, source.serveReplication()); err != nil {
		t.Fatal(err)
	}
	if resp := r.send("node-c", 3, entries("c", 3, 13, 14)); !resp.GetSuccess() {
		t.Fatal(resp.GetError())
	}
	if err := r.pm.PromoteToLeader(0, 4); err != nil {
		t.Fatal(err)
	}
	r.wantRecorded("l-10", dedup.Appended, true)
}
