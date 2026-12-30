package cluster

import (
	"context"
	"fmt"
	"testing"
)

func (f *fakePositions) ReplicaMetadataIndex(_ context.Context, addr string, _ int32) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.unreachable[addr] {
		return 0, fmt.Errorf("node %s unreachable", addr)
	}
	return f.metadata[addr], nil
}

func (f *fakePositions) applyMetadata(node string, index int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.metadata == nil {
		f.metadata = make(map[string]int64)
	}
	f.metadata[node] = index
}

// A partition is not handed to a node that would not hear of it: one that has
// been restarted and that Raft is not in touch with again, although its log has
// caught up. The leader goes on taking publishes meanwhile.
func TestHandoff_WaitsForTheTargetToHearOfTheClusterMetadata(t *testing.T) {
	newFixture := func(t *testing.T) (*leadershipFixture, *fakeMetadata) {
		f := newLeadershipFixture(t, "node-1", "node-1", 3, 2, "node-1", "node-2", "node-3")
		nodes := []string{"node-2", "node-1", "node-3"}
		f.manager.router.UpdatePartitionAssignment(0, "node-2", nodes, nodes) // the ring now prefers node-2
		f.positions.set("node-1", ReplicaPosition{LastTerm: 1, LastOffset: 100, AcceptingWrites: true})
		f.positions.set("node-2", ReplicaPosition{LastTerm: 1, LastOffset: 100})
		f.positions.holdProgress("node-1", "node-2", "node-3")
		metadata := &fakeMetadata{current: true, index: 40}
		f.manager.metadata = metadata
		return f, metadata
	}
	waits := func(t *testing.T, f *leadershipFixture, why string) {
		t.Helper()
		f.manager.syncClusterState()
		if got := f.committed(t); got.TransferTo != "" || got.LeaderID != "node-1" || !f.manager.IsPartitionWritable(0) {
			t.Fatalf("the handoff started although %s: leader=%s transfer_to=%q", why, got.LeaderID, got.TransferTo)
		}
	}
	starts := func(t *testing.T, f *leadershipFixture, why string) {
		t.Helper()
		f.manager.syncClusterState()
		if got := f.committed(t); got.TransferTo != "node-2" {
			t.Fatalf("the handoff did not start although %s", why)
		}
	}

	t.Run("a node that has just started", func(t *testing.T) {
		f, _ := newFixture(t)
		f.positions.applyMetadata("node-2", -1)
		waits(t, f, "the target knows that it is behind")
		waits(t, f, "the target still knows that it is behind")
		f.positions.applyMetadata("node-2", 40)
		starts(t, f, "the target has applied everything")
	})
	t.Run("a node that was cut off", func(t *testing.T) {
		f, _ := newFixture(t)
		f.positions.applyMetadata("node-2", 37)
		waits(t, f, "the target lacks changes")
		waits(t, f, "the target still lacks changes")
		f.positions.applyMetadata("node-2", 40)
		starts(t, f, "the target has applied everything")
	})
	t.Run("metadata that changes all the time", func(t *testing.T) {
		f, metadata := newFixture(t)
		f.positions.applyMetadata("node-2", 38)
		waits(t, f, "the target lacks changes")
		metadata.index = 45
		f.positions.applyMetadata("node-2", 39)
		waits(t, f, "nothing says that the target was reached since")
		metadata.index = 50
		f.positions.applyMetadata("node-2", 48)
		starts(t, f, "the target was reached since the handoff began to wait")
	})
	t.Run("a node that starts again while the handoff waits", func(t *testing.T) {
		f, metadata := newFixture(t)
		f.positions.applyMetadata("node-2", 38)
		waits(t, f, "the target lacks changes")
		metadata.index = 45
		f.positions.applyMetadata("node-2", -1)
		waits(t, f, "the target knows that it is behind")
		f.positions.applyMetadata("node-2", 41) // of before it stopped
		waits(t, f, "the target was not reached since it started")
	})
	t.Run("a build that does not say", func(t *testing.T) {
		f, _ := newFixture(t)
		starts(t, f, "nothing is known of the target")
	})
	t.Run("a node that does not answer", func(t *testing.T) {
		f, _ := newFixture(t)
		f.positions.unreachable["node-2"] = true
		waits(t, f, "the target does not answer")
	})
}
