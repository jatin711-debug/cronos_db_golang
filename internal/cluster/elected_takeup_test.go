package cluster

import "testing"

// singleLinkDown sets up what TestNetworkPartitions met with one link down.
// node-2 leads, and the link between it and the node that decides elections
// is cut; node-3 still reaches both. node-2 had appended an entry (offset 222)
// that neither follower received. The fixture's manager is node-3, and it
// also decides elections, which here cannot see node-2.
func singleLinkDown(t *testing.T, minISR int) (*leadershipFixture, *Node) {
	t.Helper()
	f := newLeadershipFixture(t, "node-3", "node-2", 3, minISR, "node-1", "node-2", "node-3")
	withFencing(f)
	// node-2 took up the partition at epoch 7, and leads in term 7.
	info := f.committed(t)
	info.Epoch = 7
	if err := f.store.ProposePartition(&info, false); err != nil {
		t.Fatal(err)
	}
	f.positions.set("node-1", ReplicaPosition{LastTerm: 7, LastOffset: 219, Epoch: 7})
	f.positions.set("node-2", ReplicaPosition{LastTerm: 7, LastOffset: 222, Epoch: 7})
	f.positions.set("node-3", ReplicaPosition{LastTerm: 7, LastOffset: 221, Epoch: 7})
	oldLeader := f.membership.nodes["node-2"]
	delete(f.membership.nodes, "node-2")
	return f, oldLeader
}

// The node an election chose takes the partition up although the leader it
// replaced holds more of the log, when the election shows that the extra
// entries were never acknowledged.
//
// The election heard from node-1 and node-3, two of three replicas with two
// in sync, each fenced first, and chose node-3. Every acknowledged entry was
// on one of them, so node-3 holds it; node-2's offset 222, of the term it led
// in, was on node-2 alone. Before the record of the election, node-3 saw
// node-2 ahead and refused, and the node that decides, which cannot see
// node-2, had no reason to elect anyone else: the partition took no publishes
// until the link came back.
func TestTakeUp_ElectedLeaderLeadsPastEntriesThatWereNotAcknowledged(t *testing.T) {
	f, oldLeader := singleLinkDown(t, 2)

	f.manager.checkPartitionHealth()
	elected := f.committed(t)
	if elected.LeaderID != "node-3" {
		t.Fatalf("elected %q, want node-3", elected.LeaderID)
	}
	record := elected.Elected
	if record == nil {
		t.Fatal("the election recorded nothing")
	}
	if record.Leader != "node-3" || record.LastOffset != 221 || record.LastTerm != 7 {
		t.Fatalf("record %+v; want node-3 through offset 221, term 7", *record)
	}
	if record.FenceEpoch <= 7 || record.FenceEpoch >= elected.Epoch {
		t.Fatalf("fence epoch %d; want one above node-2's 7 and below the new leader's %d", record.FenceEpoch, elected.Epoch)
	}

	// Placement drops node-2 to retiring, as it did in the failing run; that
	// commit raises the epoch and must carry the record along.
	updated := elected.clone()
	updated.Replicas = []string{"node-3", "node-1"}
	updated.Retiring = []string{"node-2"}
	if err := f.store.ProposePartition(&updated, false); err != nil {
		t.Fatal(err)
	}
	bumped := f.committed(t)
	if bumped.Elected == nil || *bumped.Elected != *record {
		t.Fatalf("a placement commit changed the record to %+v", bumped.Elected)
	}

	// node-3 itself reaches node-2, and hears where its log ends.
	f.membership.nodes["node-2"] = oldLeader
	f.manager.reconcileLocalLeadership()
	if epoch, promoted := f.accessor.promoteCalls[0]; !promoted || epoch != bumped.Epoch {
		t.Fatalf("promoted=%v at epoch %d; want node-3 to lead at %d", promoted, epoch, bumped.Epoch)
	}
}

// The record excuses nothing once the elected node's log no longer reaches
// where it ended when it was chosen: it may have lost acknowledged entries.
func TestTakeUp_ElectedLeaderThatLostItsLogDoesNotLead(t *testing.T) {
	f, oldLeader := singleLinkDown(t, 2)
	f.manager.checkPartitionHealth()
	if f.committed(t).Elected == nil {
		t.Fatal("the election recorded nothing")
	}

	f.positions.set("node-3", ReplicaPosition{LastTerm: 7, LastOffset: 150, Epoch: 9})
	f.membership.nodes["node-2"] = oldLeader
	f.manager.reconcileLocalLeadership()
	if _, promoted := f.accessor.promoteCalls[0]; promoted {
		t.Fatal("took up the leadership with less of the log than it was elected with")
	}
}

// Entries of the term the elected node leads in, or of any term from the
// fence on, were written by a leader the election did not rule out. A replica
// that holds more of them than the elected node does is waited for.
func TestTakeUp_ElectedLeaderBehindEntriesFromAfterTheFenceDoesNotLead(t *testing.T) {
	f, oldLeader := singleLinkDown(t, 2)
	f.manager.checkPartitionHealth()
	elected := f.committed(t)
	if elected.Elected == nil {
		t.Fatal("the election recorded nothing")
	}

	f.positions.set("node-1", ReplicaPosition{LastTerm: elected.Epoch, LastOffset: 230, Epoch: elected.Epoch})
	f.membership.nodes["node-2"] = oldLeader
	f.manager.reconcileLocalLeadership()
	if _, promoted := f.accessor.promoteCalls[0]; promoted {
		t.Fatalf("took up the leadership while node-1 holds entries of term %d beyond its log", elected.Epoch)
	}
}

// With one replica in sync, the leader alone could have acknowledged node-2's
// extra entry. The election cannot rule that out and records nothing, and the
// elected node waits as before.
func TestTakeUp_ElectionThatCannotRuleOutLossRecordsNothing(t *testing.T) {
	f, oldLeader := singleLinkDown(t, 1)
	f.manager.checkPartitionHealth()
	elected := f.committed(t)
	if elected.LeaderID != "node-3" {
		t.Fatalf("elected %q, want node-3", elected.LeaderID)
	}
	if elected.Elected != nil {
		t.Fatalf("recorded %+v for an election that could not rule out losing an acknowledged write", *elected.Elected)
	}

	f.membership.nodes["node-2"] = oldLeader
	f.manager.reconcileLocalLeadership()
	if _, promoted := f.accessor.promoteCalls[0]; promoted {
		t.Fatal("took up the leadership while node-2 holds an entry that may have been acknowledged")
	}
}

// A record speaks for the node it names. Leadership handed to another node
// drops it, and another node named leader is not excused by it.
func TestTakeUp_RecordSpeaksOnlyForTheNodeItNames(t *testing.T) {
	f := newLeadershipFixture(t, "node-1", "node-1", 3, 2, "node-1", "node-2", "node-3")
	info := f.committed(t)
	info.Elected = &ElectionRecord{Leader: "node-2", FenceEpoch: 5, LastOffset: 10, LastTerm: 4}
	if err := f.store.ProposePartition(&info, false); err != nil {
		t.Fatal(err)
	}
	f.positions.set("node-1", ReplicaPosition{LastTerm: 4, LastOffset: 10, Epoch: 4})
	f.positions.set("node-2", ReplicaPosition{LastTerm: 4, LastOffset: 12, Epoch: 4})

	f.manager.reconcileLocalLeadership()
	if _, promoted := f.accessor.promoteCalls[0]; promoted {
		t.Fatal("node-1 took up the leadership on a record that names node-2")
	}

	// The same record naming node-1 lets it lead.
	info = f.committed(t)
	info.Elected.Leader = "node-1"
	if err := f.store.ProposePartition(&info, false); err != nil {
		t.Fatal(err)
	}
	f.manager.reconcileLocalLeadership()
	if _, promoted := f.accessor.promoteCalls[0]; !promoted {
		t.Fatal("node-1 did not take up the leadership on a record that names it")
	}
}

// A handoff moves leadership to a node shown to hold the leader's log; the
// record of the election that chose the old leader goes with it.
func TestHandoff_DropsTheElectionRecord(t *testing.T) {
	f := newLeadershipFixture(t, "node-1", "node-1", 3, 2, "node-1", "node-2", "node-3")
	info := f.committed(t)
	info.Elected = &ElectionRecord{Leader: "node-1", FenceEpoch: 1, LastOffset: 90, LastTerm: 1}
	if err := f.store.ProposePartition(&info, false); err != nil {
		t.Fatal(err)
	}
	nodes := []string{"node-2", "node-1", "node-3"}
	f.manager.router.UpdatePartitionAssignment(0, "node-2", nodes, nodes)
	f.positions.set("node-1", ReplicaPosition{LastTerm: 1, LastOffset: 100, AcceptingWrites: true})
	f.positions.set("node-2", ReplicaPosition{LastTerm: 1, LastOffset: 98})

	f.manager.syncClusterState()
	if started := f.committed(t); started.TransferTo != "node-2" || started.Elected == nil {
		t.Fatalf("after planning: transfer_to=%q record=%+v; want a handoff to node-2 that keeps the record", started.TransferTo, started.Elected)
	}
	f.positions.set("node-1", ReplicaPosition{LastTerm: 1, LastOffset: 100})
	f.positions.set("node-2", ReplicaPosition{LastTerm: 1, LastOffset: 100})
	f.manager.advanceTransfers()
	done := f.committed(t)
	if done.LeaderID != "node-2" {
		t.Fatalf("leader %q, want node-2 after the handoff", done.LeaderID)
	}
	if done.Elected != nil {
		t.Fatalf("the handoff kept the record %+v", *done.Elected)
	}
}

// An update from a build that does not know the record carries none, and the
// record goes: the leader then takes the partition up as it did before.
func TestFSM_UpdateWithoutTheRecordDropsIt(t *testing.T) {
	f := newLeadershipFixture(t, "node-1", "node-1", 3, 2, "node-1", "node-2", "node-3")
	info := f.committed(t)
	info.Elected = &ElectionRecord{Leader: "node-1", FenceEpoch: 1, LastOffset: 5, LastTerm: 1}
	if err := f.store.ProposePartition(&info, false); err != nil {
		t.Fatal(err)
	}
	if got := f.committed(t).Elected; got == nil || *got != *info.Elected {
		t.Fatalf("committed record %+v, want %+v", got, *info.Elected)
	}
	info.Elected = nil
	if err := f.store.ProposePartition(&info, false); err != nil {
		t.Fatal(err)
	}
	if got := f.committed(t).Elected; got != nil {
		t.Fatalf("record %+v kept by an update without one", *got)
	}
}
