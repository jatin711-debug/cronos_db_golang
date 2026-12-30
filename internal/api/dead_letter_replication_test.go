package api

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/internal/delivery"
	"github.com/jatin711-debug/cronos_db_golang/internal/replication"
	"github.com/jatin711-debug/cronos_db_golang/internal/storage"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

// Promotion installs a leader before reconciliation attaches all of its
// followers. A follower that was unreachable may still have the original.
func TestDLQCompactionWaitsForEveryReplica(t *testing.T) {
	a, b, c := newPrunableReplica(t, "node-a"), newPrunableReplica(t, "node-b"), newPrunableReplica(t, "node-c")
	if err := a.pm.PromoteToLeader(0, 1); err != nil {
		t.Fatal(err)
	}
	defer a.pm.DemoteFromLeader(0)
	if err := a.p.DLQ.Add(orders("d", 1)[0], "failed", 3, "timeout", "sub"); err != nil {
		t.Fatal(err)
	}
	original, _, _, err := a.p.DLQ.ExportPage(types.DeadLetterCursor{})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.p.DLQ.ApplyReplica(0, original); err != nil {
		t.Fatal(err)
	}
	if err := a.p.DLQ.Remove("failed"); err != nil {
		t.Fatal(err)
	}
	version := a.p.DLQ.Version()
	a.prune()
	if !a.p.DLQ.NeedsCompaction() {
		t.Fatal("leader dropped tombstones before any followers were attached")
	}
	for _, follower := range []struct {
		id   string
		node *replicaLog
	}{{"node-b", b}, {"node-c", c}} {
		if err := a.pm.AddFollower(0, follower.id, follower.node.serveReplication()); err != nil {
			t.Fatal(err)
		}
		deadline := time.Now().Add(15 * time.Second)
		for !a.p.ReplLeader.DeadLettersReplicated(version) {
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for %s to acknowledge version %d", follower.id, version)
			}
			time.Sleep(10 * time.Millisecond)
		}
		a.prune()
		if got, want := a.p.DLQ.NeedsCompaction(), follower.node == b; got != want {
			t.Fatalf("after %s acknowledged, needs compaction = %v, want %v", follower.id, got, want)
		}
	}
	if got := c.p.DLQ.Get(); len(got) != 0 {
		t.Fatalf("late follower did not learn the removal: %+v", got)
	}
}

func TestDeadLettersSurviveLeaderLossAfterRetention(t *testing.T) {
	a, b := newPrunableReplica(t, "node-a"), newPrunableReplica(t, "node-b")
	if err := a.pm.PromoteToLeader(0, 1); err != nil {
		t.Fatal(err)
	}
	if err := a.pm.AddFollower(0, "node-b", b.serveReplication()); err != nil {
		t.Fatal(err)
	}
	handler := NewEventServiceHandler(a.pm, a.p.DedupStore, a.p.ConsumerGroup)
	for _, e := range bigOrders("dead-letter", 3) {
		r, err := handler.PublishBatch(context.Background(), &types.PublishBatchRequest{Events: []*types.Event{e}})
		if err != nil || !r.GetSuccess() {
			t.Fatalf("publish: %v %v", r, err)
		}
	}
	if err := a.p.ConsumerGroup.CreateGroup("g", "orders", []int32{0}); err != nil {
		t.Fatal(err)
	}
	event, err := a.p.Wal.ReadEvent(0)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.p.DLQ.Add(event, "failed-delivery", 5, "exhausted retries", "subscriber"); err != nil {
		t.Fatal(err)
	}
	a.finish("g", 0, 1)
	deadline := time.Now().Add(15 * time.Second)
	for !a.p.ReplLeader.DeadLettersReplicated(a.p.DLQ.Version()) && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if !a.p.ReplLeader.DeadLettersReplicated(a.p.DLQ.Version()) {
		t.Fatal("DLQ did not reach follower")
	}
	if n := a.prune(); n == 0 {
		t.Fatal("no completed segments pruned")
	}
	if err := b.p.FollowLogStart(a.p.Wal.GetFirstOffset()); err != nil {
		t.Fatal(err)
	}
	// It goes once the follower has recorded its message ID.
	for deadline := time.Now().Add(15 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		if _, err := b.p.Wal.ReadEvent(0); err != nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("test failed to remove original WAL event")
		}
	}
	// Replacement replicas join after the failed event's WAL segment is
	// gone. A snapshot must install its journal before exposing that log.
	addr := a.serveReplication()
	replacement := newPrunableReplica(t, "replacement")
	if err := replacement.pm.SyncPartitionFromLeader(0, addr); err != nil {
		t.Fatal(err)
	}
	if got := replacement.p.DLQ.Get(); len(got) != 1 || got[0].Event.MessageId != event.MessageId {
		t.Fatalf("replacement snapshot lost dead letter: %+v", got)
	}
	if replacement.p.Wal.GetFirstOffset() != a.p.Wal.GetFirstOffset() {
		t.Fatal("replacement did not install retained log")
	}
	failed := newPrunableReplica(t, "failed-sink")
	if err := failed.p.DLQ.Close(); err != nil {
		t.Fatal(err)
	}
	if err := failed.pm.SyncPartitionFromLeader(0, addr); err == nil {
		t.Fatal("snapshot installed despite failed dead-letter write")
	}
	if failed.p.Wal.GetLastOffset() != -1 {
		t.Fatal("failed journal write exposed snapshot WAL")
	}
	legacy := newPrunableReplica(t, "legacy")
	receiver := replication.NewFollower(0, legacy.p.Wal, "legacy", nil)
	if err := receiver.InstallSnapshot(context.Background(), addr, 0, 0); err == nil || !strings.Contains(err.Error(), "dead-letter replication support") {
		t.Fatalf("legacy receiver was not safely refused: %v", err)
	}
	if err := a.pm.DemoteFromLeader(0); err != nil {
		t.Fatal(err)
	}
	if err := a.pm.ReleasePartition(0); err != nil {
		t.Fatal(err)
	}
	if err := b.p.DLQ.Close(); err != nil {
		t.Fatal(err)
	}
	b.p.DLQ, err = delivery.NewDeadLetterQueue(b.p.DataDir)
	if err != nil {
		t.Fatal(err)
	}
	copies := b.p.DLQ.Get()
	if len(copies) != 1 || copies[0].Event.MessageId != event.MessageId || len(copies[0].Event.Payload) != len(event.Payload) || copies[0].Attempts != 5 {
		t.Fatalf("lost failed event after leader loss: %+v", copies)
	}
	if err := b.pm.PromoteToLeader(0, 2); err != nil {
		t.Fatal(err)
	}
}

func TestDeadLetterWriteFailureDoesNotInstallCompletion(t *testing.T) {
	r := newReplicaLog(t, "follower")
	if !r.send("leader", 1, entries("x", 1, 0, 0)).Success {
		t.Fatal("append failed")
	}
	if err := r.p.DLQ.Close(); err != nil {
		t.Fatal(err)
	}
	resp, err := r.h.SyncConsumerProgress(context.Background(), &types.ReplicationProgressRequest{PartitionId: 0, Term: 1, LeaderId: "leader", RequireDeadLetterAck: true, DeadLetters: []*types.DeadLetterRecord{{Event: entries("x", 1, 0, 0)[0], DeliveryId: "d"}}, Groups: []*types.ConsumerGroupProgress{{GroupId: "g", Topic: "orders", CommittedOffset: 1}}})
	if err != nil {
		t.Fatal(err)
	}
	if resp.Success || resp.DeadLettersDurable || r.p.ConsumerGroup.IsCompleted("g", 0, 0) {
		t.Fatal("failed DLQ write released completion")
	}
}

func TestDLQCompactionPropagatesToFollowers(t *testing.T) {
	a, b, c := newPrunableReplica(t, "node-a"), newPrunableReplica(t, "node-b"), newPrunableReplica(t, "node-c")
	if err := a.pm.PromoteToLeader(0, 1); err != nil {
		t.Fatal(err)
	}
	defer a.pm.DemoteFromLeader(0)

	if err := a.p.DLQ.Add(orders("d", 1)[0], "failed", 3, "timeout", "sub"); err != nil {
		t.Fatal(err)
	}
	if err := a.p.DLQ.Remove("failed"); err != nil {
		t.Fatal(err)
	}
	version := a.p.DLQ.Version()

	// Attach only node-b first: node-b receives the tombstone, but neither a nor b
	// may compact while node-c is missing.
	if err := a.pm.AddFollower(0, "node-b", b.serveReplication()); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(15 * time.Second)
	for !a.p.ReplLeader.DeadLettersReplicated(version) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for node-b to acknowledge version %d", version)
		}
		time.Sleep(10 * time.Millisecond)
	}
	a.prune()
	if !a.p.DLQ.NeedsCompaction() || !b.p.DLQ.NeedsCompaction() {
		t.Fatalf("leader or follower compacted before all expected replicas caught up: a=%v b=%v",
			a.p.DLQ.NeedsCompaction(), b.p.DLQ.NeedsCompaction())
	}

	// Attach node-c: once all expected followers acknowledge version, leader
	// compacts and signals both followers to compact their journals as well.
	if err := a.pm.AddFollower(0, "node-c", c.serveReplication()); err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(15 * time.Second)
	for !a.p.ReplLeader.DeadLettersReplicatedBy(version, 2) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for both followers to acknowledge version %d", version)
		}
		time.Sleep(10 * time.Millisecond)
	}
	a.prune()
	if a.p.DLQ.NeedsCompaction() {
		t.Fatal("leader did not compact after all expected followers caught up")
	}

	deadline = time.Now().Add(15 * time.Second)
	for b.p.DLQ.NeedsCompaction() || c.p.DLQ.NeedsCompaction() {
		if time.Now().After(deadline) {
			t.Fatalf("followers did not compact after leader compaction: b=%v c=%v",
				b.p.DLQ.NeedsCompaction(), c.p.DLQ.NeedsCompaction())
		}
		time.Sleep(20 * time.Millisecond)
	}

	for name, node := range map[string]*replicaLog{"node-b": b, "node-c": c} {
		page, _, done, err := node.p.DLQ.ExportPage(types.DeadLetterCursor{})
		if err != nil || !done || len(page) != 0 {
			t.Fatalf("%s export after follower compaction: page=%v done=%v err=%v", name, page, done, err)
		}
		if err := node.p.DLQ.Close(); err != nil {
			t.Fatal(err)
		}
		reopened, err := delivery.NewDeadLetterQueue(node.p.DataDir)
		if err != nil {
			t.Fatal(err)
		}
		node.p.DLQ = reopened
		if got := reopened.Get(); len(got) != 0 || reopened.NeedsCompaction() {
			t.Fatalf("%s after reopen: entries=%v needsCompaction=%v", name, got, reopened.NeedsCompaction())
		}
	}
}

type probeEntryCipher struct {
	delivery.EntryCipher
	onDecrypt func()
}

func (c probeEntryCipher) Decrypt(data []byte) ([]byte, error) {
	if c.onDecrypt != nil {
		c.onDecrypt()
	}
	return c.EntryCipher.Decrypt(data)
}

func TestFollowerDLQCompactionRejectsStaleLeaderAndReleasesReplicateMu(t *testing.T) {
	r := newReplicaLog(t, "follower")
	if !r.send("leader-2", 2, entries("x", 1, 0, 0)).Success {
		t.Fatal("append failed")
	}

	// Replace the follower's DLQ with a probed encrypted queue to observe lock state during compaction.
	if err := r.p.DLQ.Close(); err != nil {
		t.Fatal(err)
	}
	cipher, err := storage.NewSegmentCipher(make([]byte, 32), 0)
	if err != nil {
		t.Fatal(err)
	}
	var lockChecked bool
	r.p.DLQ, err = delivery.NewEncryptedDeadLetterQueue(t.TempDir(), probeEntryCipher{
		EntryCipher: cipher,
		onDecrypt: func() {
			lockChecked = true
			if !r.p.ReplicateMu.TryLock() {
				t.Errorf("ReplicateMu was held during follower DLQ compaction")
				return
			}
			r.p.ReplicateMu.Unlock()
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	ev := entries("x", 1, 0, 0)[0]
	if err := r.p.DLQ.ApplyReplica(0, []*types.DeadLetterRecord{
		{Event: ev, DeliveryId: "d1", PartitionId: 0},
		{Event: ev, DeliveryId: "d1", PartitionId: 0, Tombstone: true},
	}); err != nil {
		t.Fatal(err)
	}
	if !r.p.DLQ.NeedsCompaction() {
		t.Fatal("expected follower DLQ to need compaction after tombstone")
	}

	// Stale leader (term 1 < 2) must be rejected without compacting.
	staleResp, err := r.h.SyncConsumerProgress(context.Background(), &types.ReplicationProgressRequest{
		PartitionId:          0,
		Term:                 1,
		LeaderId:             "leader-1",
		RequireDeadLetterAck: true,
		CompactDeadLetters:   true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if staleResp.Success || !r.p.DLQ.NeedsCompaction() {
		t.Fatalf("stale leader compacted follower DLQ: resp=%+v needsCompaction=%v", staleResp, r.p.DLQ.NeedsCompaction())
	}

	// Current leader (term 2) compacts outside ReplicateMu.
	resp, err := r.h.SyncConsumerProgress(context.Background(), &types.ReplicationProgressRequest{
		PartitionId:          0,
		Term:                 2,
		LeaderId:             "leader-2",
		RequireDeadLetterAck: true,
		CompactDeadLetters:   true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !resp.Success || !resp.DeadLettersDurable {
		t.Fatalf("unexpected compact response: %+v", resp)
	}
	if !lockChecked || r.p.DLQ.NeedsCompaction() {
		t.Fatalf("follower DLQ did not compact cleanly: lockChecked=%v needsCompaction=%v", lockChecked, r.p.DLQ.NeedsCompaction())
	}
}
