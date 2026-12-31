package cluster

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"
)

func (f *fakePositions) ReplicaRecordedIDs(_ context.Context, addr string, _ int32) (next, first, last, missing int64, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if addr == "" {
		addr = f.local
	}
	if f.unreachable[addr] {
		return 0, 0, -1, 0, fmt.Errorf("node %s unreachable", addr)
	}
	return f.ids[addr], f.starts[addr], f.byNode[addr].LastOffset, f.missing[addr], nil
}

func (f *fakePositions) recordIDs(node string, next int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.ids == nil {
		f.ids = make(map[string]int64)
	}
	f.ids[node] = next
}

// A partition is not handed to a node that would first have to read its log for
// message IDs: the leader goes on taking publishes until it has recorded them.
func TestHandoff_WaitsForTheTargetToRecordTheMessageIDs(t *testing.T) {
	const end = 10_000_000
	newFixture := func(t *testing.T) *leadershipFixture {
		f := newLeadershipFixture(t, "node-1", "node-1", 3, 2, "node-1", "node-2", "node-3")
		nodes := []string{"node-2", "node-1", "node-3"}
		f.manager.router.UpdatePartitionAssignment(0, "node-2", nodes, nodes) // the ring now prefers node-2
		f.positions.set("node-1", ReplicaPosition{LastTerm: 1, LastOffset: end, AcceptingWrites: true})
		f.positions.set("node-2", ReplicaPosition{LastTerm: 1, LastOffset: end})
		f.positions.holdProgress("node-1", "node-2", "node-3")
		return f
	}
	started := func(t *testing.T, f *leadershipFixture) bool {
		t.Helper()
		f.manager.syncClusterState()
		return f.committed(t).TransferTo == "node-2"
	}
	waits := func(t *testing.T, f *leadershipFixture, why string) {
		t.Helper()
		if started(t, f) {
			t.Fatalf("the handoff started although %s", why)
		}
	}
	starts := func(t *testing.T, f *leadershipFixture, why string) {
		t.Helper()
		if !started(t, f) {
			t.Fatalf("the handoff did not start although %s", why)
		}
	}

	t.Run("a node that is recording them", func(t *testing.T) {
		f := newFixture(t)
		f.positions.recordIDs("node-2", -1)
		waits(t, f, "the target does not know how far it is")
		f.positions.recordIDs("node-2", 2_000_000)
		waits(t, f, "the target lacks most of the IDs")
		f.positions.recordIDs("node-2", end-idsStartLag)
		waits(t, f, "the target lacks one ID too many")
		f.positions.recordIDs("node-2", end-idsStartLag+1)
		starts(t, f, "the target has nearly all of them")
	})
	t.Run("a short log", func(t *testing.T) {
		f := newFixture(t)
		f.positions.starts = map[string]int64{"node-2": end - 100}
		f.positions.recordIDs("node-2", -1)
		starts(t, f, "the log holds a hundred entries")
	})
	t.Run("a node that gets no further", func(t *testing.T) {
		f := newFixture(t)
		ago := func(since time.Duration) {
			wait := f.manager.idsWaits[replicaKey{0, "node-2"}]
			wait.since = time.Now().Add(-since)
			f.manager.idsWaits[replicaKey{0, "node-2"}] = wait
		}
		f.positions.recordIDs("node-2", 100)
		waits(t, f, "the target lacks most of the IDs")
		ago(idsWaitLimit)
		f.positions.recordIDs("node-2", 200)
		waits(t, f, "the target got further")
		ago(idsWaitLimit / 2)
		waits(t, f, "the target may still get further")
		ago(idsWaitLimit)
		starts(t, f, "the target stopped recording them")
	})
	t.Run("a node that lacks IDs of removed events", func(t *testing.T) {
		f := newFixture(t)
		lacks := func(missing int64) {
			f.positions.mu.Lock()
			defer f.positions.mu.Unlock()
			f.positions.missing = map[string]int64{"node-2": missing}
		}
		f.positions.recordIDs("node-2", end+1)
		lacks(1)
		waits(t, f, "the target has not been sent any")
		wait := f.manager.idsWaits[replicaKey{0, "node-2"}]
		wait.since = time.Now().Add(-idsWaitLimit)
		f.manager.idsWaits[replicaKey{0, "node-2"}] = wait
		lacks(4097)
		f.positions.recordIDs("node-2", end+2)
		waits(t, f, "the target is being sent them")
		lacks(0)
		starts(t, f, "the target has all of them")
	})
	t.Run("a build that does not say", func(t *testing.T) {
		starts(t, newFixture(t), "nothing is known of the target")
	})
	t.Run("a node that does not answer", func(t *testing.T) {
		f := newFixture(t)
		f.positions.unreachable["node-2"] = true
		waits(t, f, "the target does not answer")
	})
}

// A replica that lacks message IDs asks the other replicas for them, the leader
// first, and has to know whether it has asked all of them.
func TestOtherReplicas(t *testing.T) {
	want := func(m *Manager, wantAll bool, want ...string) {
		t.Helper()
		if addresses, all := m.OtherReplicas(0); !slices.Equal(addresses, want) || all != wantAll {
			t.Errorf("other replicas: %v, all of them: %v, want %v and %v", addresses, all, want, wantAll)
		}
	}
	f := newLeadershipFixture(t, "node-2", "node-3", 3, 2, "node-1", "node-2", "node-3")
	want(f.manager, true, "node-3", "node-1")
	delete(f.membership.nodes, "node-1")
	want(f.manager, false, "node-3")

	want(newLeadershipFixture(t, "node-3", "node-3", 3, 2, "node-1", "node-2", "node-3").manager, true, "node-1", "node-2")
	want(newLeadershipFixture(t, "node-1", "node-1", 1, 1, "node-1").manager, true)

	joining := newLeadershipFixture(t, "node-1", "node-1", 2, 1, "node-1", "node-2").manager
	joining.config.NodeID = "node-4"
	want(joining, false, "node-1", "node-2")
}

// Two nodes join, and both followers of a partition move to them. The new ones
// have copied the log, and ask for the message IDs of removed events. The former
// ones have them, and are not released before the new ones do.
func TestFormerReplicasStayUntilTheNewOnesHaveTheMessageIDs(t *testing.T) {
	f := newLeadershipFixture(t, "node-2", "node-1", 3, 2, "node-1", "node-2", "node-3")
	joinNodes(f, []string{"node-1", "node-4", "node-5"}, "node-4", "node-5")
	at := func(epoch int64, missing int64, nodes ...string) {
		for _, id := range nodes {
			f.positions.set(id, ReplicaPosition{LastTerm: 1, LastOffset: 100, Epoch: epoch, AcceptingWrites: id == "node-1"})
			f.positions.recordIDs(id, 101)
		}
		f.positions.mu.Lock()
		f.positions.missing = map[string]int64{"node-4": missing, "node-5": missing}
		f.positions.mu.Unlock()
	}
	retiring := func(when string, want ...string) {
		t.Helper()
		for range 3 {
			f.manager.syncClusterState()
		}
		if got := f.committed(t).Retiring; !slices.Equal(slices.Sorted(slices.Values(got)), want) {
			t.Fatalf("former replicas %v %s, want %v", got, when, want)
		}
	}
	at(1, 0, "node-1", "node-2", "node-3")
	f.manager.syncClusterState()
	at(f.committed(t).Epoch, 1, "node-1", "node-4", "node-5")
	retiring("while the new ones lack the IDs", "node-2", "node-3")

	// The new ones can ask them, also when the leader is gone.
	f.manager.config.NodeID = "node-4"
	if addresses, all := f.manager.OtherReplicas(0); !all || !slices.Equal(addresses, []string{"node-1", "node-5", "node-2", "node-3"}) {
		t.Errorf("a new replica asks %v, all of them: %v", addresses, all)
	}
	f.manager.config.NodeID = "node-2"

	at(f.committed(t).Epoch, 0, "node-1", "node-4", "node-5")
	retiring("once the new ones have them")
}

// A new replica that gets no further does not keep the former ones for good.
func TestFormerReplicasDoNotStayForGood(t *testing.T) {
	f := newLeadershipFixture(t, "node-2", "node-1", 3, 2, "node-1", "node-2", "node-3")
	f.positions.recordIDs("node-2", 5)
	f.positions.set("node-2", ReplicaPosition{LastTerm: 1, LastOffset: 1_000_000})
	knows := func() bool { return f.manager.knowsIDs(0, "node-2", "a test", f.manager.aliveNodes()) }
	if knows() || knows() {
		t.Fatal("it does not lack any")
	}
	key := replicaKey{0, "node-2"}
	ago := func(since time.Duration) {
		wait := f.manager.idsWaits[key]
		wait.since = time.Now().Add(-since)
		f.manager.idsWaits[key] = wait
	}
	ago(idsWaitLimit)
	if !knows() || !knows() {
		t.Fatal("waits although it gets no further")
	}
	ago(idsWaitAgain)
	if knows() {
		t.Fatal("does not wait again later")
	}
	f.positions.recordIDs("node-2", 1_000_001)
	if !knows() || len(f.manager.idsWaits) != 0 {
		t.Fatal("waits although it has them")
	}
}
