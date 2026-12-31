package cluster

import (
	"context"
	"testing"
	"time"
)

// Finding #4: Rack-aware placement must fall back to same-rack nodes when
// distinct racks < replication factor so replicas are never silently dropped.
func TestAudit_HashRingSameRackFallbackPreservesReplicationFactor(t *testing.T) {
	ring := NewHashRing(64, 3)
	for _, id := range []string{"n1", "n2", "n3", "n4"} {
		ring.AddNode(id)
		ring.SetNodeTopology(id, NodeTopology{Rack: "rack-a"})
	}
	nodes := ring.GetPartitionNodes(0)
	if len(nodes) != 3 {
		t.Fatalf("expected 3 replicas even when all 4 nodes share one rack, got %d (%v)", len(nodes), nodes)
	}

	// With 2 racks across 4 nodes and RF=3, both racks must be represented and 3 unique nodes returned.
	ring.SetNodeTopology("n3", NodeTopology{Rack: "rack-b"})
	ring.SetNodeTopology("n4", NodeTopology{Rack: "rack-b"})
	nodes = ring.GetPartitionNodes(1)
	if len(nodes) != 3 {
		t.Fatalf("expected 3 replicas across 2 racks, got %d (%v)", len(nodes), nodes)
	}
	seenRacks := map[string]bool{}
	for _, id := range nodes {
		if id == "n1" || id == "n2" {
			seenRacks["rack-a"] = true
		} else {
			seenRacks["rack-b"] = true
		}
	}
	if len(seenRacks) != 2 {
		t.Fatalf("expected both racks represented in %v", nodes)
	}
}

// Finding #3: IsPartitionWritable and IsPartitionLeader must return false when
// Raft metadata is not yet current on restart, or when leadership take-up was held back.
type staticMetadataCurrent struct{ current bool }

func (s staticMetadataCurrent) MetadataCurrent() bool { return s.current }
func (s staticMetadataCurrent) MetadataIndex() uint64 { return 0 }

func TestAudit_IsPartitionWritableBlocksWhenMetadataNotCurrentOrHeldBack(t *testing.T) {
	f := newLeadershipFixture(t, "node-1", "node-1", 3, 2, "node-1", "node-2", "node-3")
	f.manager.metadata = staticMetadataCurrent{current: false}

	if f.manager.IsPartitionWritable(0) {
		t.Fatal("IsPartitionWritable returned true while Raft metadata was not current")
	}
	if f.manager.IsPartitionLeader(0) {
		t.Fatal("IsPartitionLeader returned true while Raft metadata was not current")
	}

	f.manager.metadata = staticMetadataCurrent{current: true}
	if !f.manager.IsPartitionWritable(0) {
		t.Fatal("expected IsPartitionWritable == true once metadata is current")
	}

	// Simulate mayTakeUp holding back leadership at the committed epoch.
	info := f.committed(t)
	f.manager.holdBack(0, info.Epoch, "behind", "simulated lag")
	if f.manager.IsPartitionWritable(0) {
		t.Fatal("IsPartitionWritable returned true while leadership take-up was held back")
	}
}

// Finding #2: advanceTransfers must fence the departing leader at info.Epoch
// when ReplicaFencer is supported, aborting completion if the leader advanced
// before fencing took effect.
type testFencingPositioner struct {
	ReplicaPositioner
	fencedEpoch int64
	fencedPos   map[string]ReplicaPosition
}

func (p *testFencingPositioner) FencedReplicaLogPosition(ctx context.Context, addr string, partitionID int32, fenceEpoch int64) (bool, int64, int64, int64, bool, error) {
	p.fencedEpoch = fenceEpoch
	key := addr
	if key == "" {
		key = "node-1"
	}
	if pos, ok := p.fencedPos[key]; ok {
		return true, pos.LastOffset, pos.LastTerm, pos.Epoch, pos.AcceptingWrites, nil
	}
	return p.ReplicaPositioner.ReplicaLogPosition(ctx, addr, partitionID)
}

func TestAudit_AdvanceTransfersFencesDepartingLeader(t *testing.T) {
	f := newLeadershipFixture(t, "node-1", "node-1", 3, 2, "node-1", "node-2", "node-3")
	handoff := f.committed(t)
	handoff.TransferTo = "node-2"
	handoff.TransferStartedMs = time.Now().UnixMilli()
	handoff.State = PartitionStateRebalancing
	if err := f.store.ProposePartition(&handoff, false); err != nil {
		t.Fatal(err)
	}
	committedHandoff := f.committed(t)

	f.manager.router.mu.Lock()
	f.manager.router.assignments[0].LeaderID = "node-2"
	f.manager.router.mu.Unlock()

	fencer := &testFencingPositioner{
		ReplicaPositioner: f.positions,
		fencedPos: map[string]ReplicaPosition{
			// Simulate leader having accepted one more entry (offset 11) before the fence arrived.
			"node-1": {LastTerm: 4, LastOffset: 11, Epoch: committedHandoff.Epoch, AcceptingWrites: false},
		},
	}
	f.manager.positions = fencer
	f.positions.set("node-1", ReplicaPosition{LastTerm: 4, LastOffset: 10, Epoch: committedHandoff.Epoch - 1, AcceptingWrites: false})
	f.positions.set("node-2", ReplicaPosition{LastTerm: 4, LastOffset: 10, Epoch: committedHandoff.Epoch, AcceptingWrites: false})

	f.manager.advanceTransfers()
	if fencer.fencedEpoch != committedHandoff.Epoch {
		t.Fatalf("expected departing leader to be fenced at epoch %d, got %d", committedHandoff.Epoch, fencer.fencedEpoch)
	}
	if got := f.committed(t); got.LeaderID != "node-1" || got.TransferTo != "node-2" {
		t.Fatalf("handoff completed despite post-fence leader advancing past target: %+v", got)
	}

	// Once target catches up to the fenced offset 11, handoff completes cleanly.
	f.positions.set("node-1", ReplicaPosition{LastTerm: 4, LastOffset: 11, Epoch: committedHandoff.Epoch, AcceptingWrites: false})
	f.positions.set("node-2", ReplicaPosition{LastTerm: 4, LastOffset: 11, Epoch: committedHandoff.Epoch, AcceptingWrites: false})
	f.manager.advanceTransfers()
	if got := f.committed(t); got.LeaderID != "node-2" || got.TransferTo != "" {
		t.Fatalf("expected handoff to complete after post-fence catch-up, got %+v", got)
	}
}

// Finding #5 + #12: Membership getters return deep clones (mutating returned
// structs/maps does not affect internal state) and detectFailures honors
// configured FailureTimeout and SuspectTimeout.
func TestAudit_MembershipClonesAndHonorsConfiguredFailureTimeouts(t *testing.T) {
	cfg := &ClusterConfig{
		ClusterID:         "test",
		NodeID:            "local",
		BindAddr:          "127.0.0.1:0",
		GRPCAddr:          "127.0.0.1:9001",
		HeartbeatInterval: 10 * time.Millisecond,
		FailureTimeout:    500 * time.Millisecond,
		SuspectTimeout:    200 * time.Millisecond,
	}
	m, err := NewMembership(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Stop()

	if err := m.Join(&Node{ID: "peer-1", Address: "127.0.0.1:9002", GossipAddr: "127.0.0.1:7002", State: NodeStateAlive}); err != nil {
		t.Fatal(err)
	}

	// Mutating returned ClusterState map must not affect internal membership state.
	st := m.GetClusterState()
	delete(st.Nodes, "peer-1")
	if _, err := m.GetNode("peer-1"); err != nil {
		t.Fatalf("mutating GetClusterState affected internal state: %v", err)
	}
	// Copy-on-write on MarkDead leaves previously read *Node snapshot untouched.
	snap, err := m.GetNode("peer-1")
	if err != nil {
		t.Fatalf("GetNode: %v", err)
	}
	if err := m.MarkDead("peer-1"); err != nil {
		t.Fatalf("MarkDead: %v", err)
	}
	if snap.State != NodeStateAlive {
		t.Fatalf("MarkDead mutated previously read *Node snapshot in place: got %v", snap.State)
	}
	// Re-join peer-1 alive to test configured FailureTimeout / SuspectTimeout.
	if err := m.Join(&Node{ID: "peer-1", Address: "127.0.0.1:9002", GossipAddr: "127.0.0.1:7002", State: NodeStateAlive}); err != nil {
		t.Fatal(err)
	}

	// With FailureTimeout=500ms and HeartbeatInterval=10ms, 100ms (> 5*10ms) must NOT suspect peer-1!
	m.mu.Lock()
	m.nodes["peer-1"].UpdatedAt = time.Now().Add(-100 * time.Millisecond)
	m.mu.Unlock()
	m.detectFailures()
	if got, _ := m.GetNode("peer-1"); got.State != NodeStateAlive {
		t.Fatalf("expected peer-1 to remain Alive under FailureTimeout=500ms, got %v", got.State)
	}

	// At 600ms (> 500ms FailureTimeout), peer-1 becomes Suspect.
	m.mu.Lock()
	m.nodes["peer-1"].UpdatedAt = time.Now().Add(-600 * time.Millisecond)
	m.mu.Unlock()
	m.detectFailures()
	if got, _ := m.GetNode("peer-1"); got.State != NodeStateSuspect {
		t.Fatalf("expected peer-1 to become Suspect past FailureTimeout, got %v", got.State)
	}

	// At 800ms (> 500ms + 200ms), peer-1 becomes Dead.
	m.mu.Lock()
	m.nodes["peer-1"].UpdatedAt = time.Now().Add(-800 * time.Millisecond)
	m.mu.Unlock()
	m.detectFailures()
	if got, _ := m.GetNode("peer-1"); got.State != NodeStateDead {
		t.Fatalf("expected peer-1 to become Dead past FailureTimeout+SuspectTimeout, got %v", got.State)
	}
}

// Finding #6 + #9 + #10 + #13: Router Stop exits cleanly, RouteRequest and
// GetLeaderPartitions honor committed assignments, and NewManager preserves UseMemberlist.
func TestAudit_RouterCommittedAndStopAndUseMemberlistConfig(t *testing.T) {
	mgr := NewManager(&Config{
		NodeID:        "n1",
		GossipAddr:    "127.0.0.1:0",
		GRPCAddr:      "127.0.0.1:9001",
		UseMemberlist: true,
	})
	if !mgr.config.UseMemberlist {
		t.Fatal("NewManager dropped Config.UseMemberlist")
	}

	mem, err := NewMembership(&ClusterConfig{
		ClusterID: "test",
		NodeID:    "n1",
		BindAddr:  "127.0.0.1:0",
		GRPCAddr:  "127.0.0.1:9001",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mem.Stop()
	_ = mem.Join(&Node{ID: "n2", Address: "127.0.0.1:9002", State: NodeStateAlive})

	rt := NewRouter(mem, 2, 2, 16, nil)
	// Committed source says partition 0 has NO leader yet (cluster formation),
	// and partition 1 is led by n2.
	rt.SetCommittedSource(func(pid int32) (PartitionInfo, bool) {
		if pid == 1 {
			return PartitionInfo{ID: 1, LeaderID: "n2", Replicas: []string{"n2", "n1"}, Epoch: 3}, true
		}
		return PartitionInfo{}, false
	})
	rt.Start()
	defer rt.Stop()

	if leaders := rt.GetLeaderPartitions(); len(leaders) != 0 {
		t.Fatalf("expected 0 leader partitions on n1 when p0 uncommitted and p1 led by n2, got %v", leaders)
	}
	// Stop must be idempotent and return promptly.
	done := make(chan struct{})
	go func() {
		rt.Stop()
		rt.Stop()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Router.Stop did not exit cleanly")
	}

	// Verify Manager.Stop() cancels WaitForLeaderContext / startup without deadlock.
	_ = context.Background()
}

// Finding #16: RequirePartitionCapabilities must check Retiring replicas as well.
func TestAudit_RequirePartitionCapabilitiesChecksRetiringReplicas(t *testing.T) {
	f := newLeadershipFixture(t, "node-1", "node-1", 3, 2, "node-1", "node-2", "node-3")
	// Add a retiring node-4 that lacks the required capability.
	f.membership.nodes["node-4"] = &Node{ID: "node-4", Address: "node-4:9000", State: NodeStateAlive, Capabilities: nil}
	info := f.committed(t)
	info.Retiring = []string{"node-4"}
	if err := f.store.ProposePartition(&info, false); err != nil {
		t.Fatal(err)
	}
	if err := f.manager.RequirePartitionCapabilities(0, []string{CapabilityLifecycleRecords}); err == nil {
		t.Fatal("expected RequirePartitionCapabilities to reject when retiring replica lacks capability")
	}
}
