package cluster

import "testing"

// A node that joins copies a partition's whole log from its leader only when
// it holds nothing of it and has read the cluster state. Up to v0.14.1 it
// copied whenever it knew the leader: a node that had only restarted
// downloaded the whole log however little it lacked, and one that had not
// read the cluster state yet downloaded it and then refused to install it.
func TestJoin_CopiesOnlyAnEmptyPartitionOnceTheClusterStateIsRead(t *testing.T) {
	f := newLeadershipFixture(t, "node-2", "node-1", 3, 2, "node-1", "node-2", "node-3")
	metadata := &fakeMetadata{}
	metadata.set(true)
	f.manager.mu.Lock()
	f.manager.metadata = metadata
	f.manager.mu.Unlock()

	f.positions.set("node-2", ReplicaPosition{LastTerm: 1, LastOffset: 160025})
	if f.manager.copiesAtJoin(0, "node-1") {
		t.Fatal("a node that holds the partition's log to offset 160025 copies all of it again at join")
	}

	// A partition directory with an empty log is nothing to keep.
	f.positions.set("node-2", ReplicaPosition{LastOffset: -1})
	if !f.manager.copiesAtJoin(0, "node-1") {
		t.Fatal("a node with an empty log does not copy the partition at join")
	}

	// Without the cluster state the node cannot tell which log format the
	// partition requires, and would refuse the copy once it had it.
	metadata.set(false)
	if f.manager.copiesAtJoin(0, "node-1") {
		t.Fatal("a node that has not read the cluster state copies the partition at join")
	}
}

// copyCalls is a partition accessor that reports the copies asked of it.
type copyCalls struct {
	*MockPartitionAccessor
	copied chan int32
	hold   chan struct{} // a copy runs until this is closed
}

func (c *copyCalls) SyncPartitionFromLeader(partitionID int32, _ string) error {
	c.copied <- partitionID
	if c.hold != nil {
		<-c.hold
	}
	return nil
}

func (c *copyCalls) none(t *testing.T, what string) {
	t.Helper()
	select {
	case id := <-c.copied:
		t.Fatalf("%s: partition %d was copied", what, id)
	default:
	}
}

// When a node fails, the ring may name a replica that holds the partition as
// the first of those left. The replica follows the leader the cluster elects;
// it does not download the log it already has, turning that leader's appends
// away while it does.
func TestRebalance_CopiesOnlyWhatTheNodeDoesNotHold(t *testing.T) {
	f := newLeadershipFixture(t, "node-3", "node-1", 3, 2, "node-1", "node-2", "node-3")
	accessor := &copyCalls{MockPartitionAccessor: f.accessor, copied: make(chan int32, 4)}
	router := NewRouter(f.membership, 1, 3, 16, accessor)
	router.SetCommittedSource(f.manager.committed)
	router.SetCopyClaim(f.manager.claimCopy)
	// The ring wanted node-2 first; it has failed, and node-1 was elected.
	moves := []PartitionMove{{PartitionID: 0, FromNode: "node-2", ToNode: "node-3", IsLeader: true}}

	f.positions.set("node-3", ReplicaPosition{LastTerm: 1, LastOffset: 160025})
	router.executeRebalance(moves)
	accessor.none(t, "node-3 holds the log")

	// A node that holds nothing copies it, once at a time.
	f.positions.set("node-3", ReplicaPosition{LastOffset: -1})
	accessor.hold = make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		router.executeRebalance(moves)
	}()
	if id := <-accessor.copied; id != 0 {
		t.Fatalf("copied partition %d, want 0", id)
	}
	router.executeRebalance(moves)
	accessor.none(t, "a copy is under way")
	close(accessor.hold)
	<-done
	router.executeRebalance(moves)
	if id := <-accessor.copied; id != 0 {
		t.Fatalf("copied partition %d after the first copy ended, want 0", id)
	}
}
