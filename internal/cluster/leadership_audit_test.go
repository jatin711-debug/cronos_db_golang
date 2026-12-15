package cluster

import (
	"slices"
	"testing"
	"time"
)

// Completing a leadership handoff that drops the former leader from the replica
// set must keep the former leader on Retiring until minISR-1 remaining replicas
// hold the log. Dropping it immediately let an immediate crash of the new leader
// elect a behind or empty replica.
func TestAdvanceTransfers_KeepsDroppedOldLeaderRetiring(t *testing.T) {
	f := newLeadershipFixture(t, "node-2", "node-1", 3, 2, "node-1", "node-2", "node-3")
	f.membership.nodes["node-4"] = &Node{ID: "node-4", Address: "node-4", State: NodeStateAlive}
	// Ring moves partition 0 to [node-2, node-3, node-4] led by node-2 (dropping node-1).
	f.manager.router.UpdatePartitionAssignment(0, "node-2", []string{"node-2", "node-3", "node-4"}, []string{"node-2", "node-3", "node-4"})

	// Start handoff node-1 -> node-2 while node-1 still holds the log, node-2 is caught up,
	// node-3 is behind, and node-4 is empty.
	handoff := f.committed(t)
	handoff.Replicas = []string{"node-1", "node-2", "node-3", "node-4"}
	handoff.ISR = []string{"node-1", "node-2", "node-3"}
	handoff.State = PartitionStateRebalancing
	handoff.TransferTo = "node-2"
	handoff.TransferStartedMs = time.Now().UnixMilli()
	if err := f.store.ProposePartition(&handoff, false); err != nil {
		t.Fatal(err)
	}

	f.positions.set("node-1", ReplicaPosition{LastTerm: 2, LastOffset: 100, Epoch: handoff.Epoch, AcceptingWrites: false})
	f.positions.set("node-2", ReplicaPosition{LastTerm: 2, LastOffset: 100, Epoch: handoff.Epoch})
	f.positions.set("node-3", ReplicaPosition{LastTerm: 2, LastOffset: 80, Epoch: handoff.Epoch})
	f.positions.set("node-4", ReplicaPosition{LastTerm: 0, LastOffset: -1})

	f.manager.advanceTransfers()

	got := f.committed(t)
	if got.LeaderID != "node-2" || got.TransferTo != "" {
		t.Fatalf("handoff did not complete to node-2: %+v", got)
	}
	if !slices.Contains(got.Retiring, "node-1") {
		t.Fatalf("former leader node-1 dropped immediately on handoff completion; retiring=%v replicas=%v", got.Retiring, got.Replicas)
	}

	// If the newly promoted leader node-2 dies immediately before node-3 or node-4 catches up,
	// election must still consult retiring node-1 and elect it rather than losing offsets 81..100.
	delete(f.membership.nodes, "node-2")
	f.manager.checkPartitionHealth()
	elected := f.committed(t)
	if elected.LeaderID != "node-1" {
		t.Fatalf("elected %q after immediate leader crash, want retiring node-1 holding offsets 81..100", elected.LeaderID)
	}
}

// When Raft commits a Step-1 vacant election assignment (LeaderID == ""), a node
// that still believes it leads the partition must demote immediately instead of
// continuing to deliver, export, compact, or relocate under the old epoch.
func TestReconcileLocalLeadership_DemotesOnStep1VacantAssignment(t *testing.T) {
	f := newLeadershipFixture(t, "node-1", "node-1", 3, 2, "node-1", "node-2", "node-3")
	f.positions.set("node-1", ReplicaPosition{LastTerm: 1, LastOffset: 10, Epoch: 1, AcceptingWrites: true})
	f.positions.set("node-2", ReplicaPosition{LastTerm: 1, LastOffset: 10, Epoch: 1})
	f.positions.set("node-3", ReplicaPosition{LastTerm: 1, LastOffset: 10, Epoch: 1})

	f.manager.reconcileLocalLeadership()
	if got := f.accessor.promoteCalls[0]; got != 1 {
		t.Fatalf("expected initial promote to epoch 1, got %d", got)
	}

	// Step 1 of election commits a vacant leader at a higher epoch.
	vacant := f.committed(t)
	vacant.LeaderID = ""
	vacant.Epoch++
	if err := f.store.ProposePartition(&vacant, false); err != nil {
		t.Fatal(err)
	}

	f.manager.reconcileLocalLeadership()
	if !f.accessor.demoteCalls[0] {
		t.Fatal("local leader was not demoted when Raft committed a Step-1 vacant assignment")
	}
}
