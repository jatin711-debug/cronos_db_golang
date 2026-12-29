package cluster

import (
	"context"
	"encoding/json"
	"net"
	"slices"
	"testing"
	"time"
)

// announcingMembership is a membership whose announcement that the node
// leaves is acted on by the test.
type announcingMembership struct {
	*mockMembershipService
	announced func()
}

func (m *announcingMembership) AnnounceLeaving(context.Context) { m.announced() }

// A node that is stopped refuses publishes, waits until its followers hold
// what it acknowledged, and only then says that it leaves. It goes on until
// the cluster has another leader for what it led.
func TestStepDown_LeavesOnceTheFollowersHoldItsLog(t *testing.T) {
	f := newLeadershipFixture(t, "node-1", "node-1", 3, 2, "node-1", "node-2", "node-3")
	f.store.leader = false // another node replaces the leaders
	f.positions.set("node-1", ReplicaPosition{LastTerm: 1, LastOffset: 100, AcceptingWrites: true})
	f.positions.set("node-2", ReplicaPosition{LastTerm: 1, LastOffset: 90})
	f.positions.set("node-3", ReplicaPosition{LastTerm: 1, LastOffset: 80})

	left := make(chan struct{})
	f.manager.membership = &announcingMembership{f.membership, func() { close(left) }}
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		f.manager.StepDown(context.Background())
	}()

	notYet := func(what string) {
		t.Helper()
		select {
		case <-left:
			t.Fatalf("the node left %s", what)
		case <-time.After(4 * stepDownPoll):
		}
	}
	eventually(t, "the node refuses publishes", func() bool { return !f.manager.IsPartitionWritable(0) })
	if ready, detail := f.manager.LeadershipReady(); ready {
		t.Fatalf("a node that is being stopped reports that it is ready: %s", detail)
	}
	notYet("with a publish still in flight")
	f.positions.set("node-1", ReplicaPosition{LastTerm: 1, LastOffset: 100})
	notYet("before any follower held its log to the end")
	f.positions.set("node-3", ReplicaPosition{LastTerm: 1, LastOffset: 100})
	select {
	case <-left:
	case <-time.After(stepDownCatchUp - time.Second):
		t.Fatal("the node did not leave although enough followers hold its log")
	}

	select {
	case <-stopped:
		t.Fatal("the node stopped while the cluster still had it as the leader")
	case <-time.After(4 * stepDownPoll):
	}
	next := f.committed(t)
	next.LeaderID, next.Epoch = "node-3", next.Epoch+1
	raftLeader := &fsmStore{fsm: f.store.fsm, leader: true}
	if err := raftLeader.ProposePartition(&next, false); err != nil {
		t.Fatal(err)
	}
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("the node did not go on to stop once another node led its partition")
	}
}

// What a stopping node waits for may never come: the followers are down, the
// Raft leader cannot be reached, or every node is being stopped at once.
func TestStepDown_DoesNotWaitForWhatCannotHappen(t *testing.T) {
	stepDown := func(f *leadershipFixture, ctx context.Context) time.Duration {
		start := time.Now()
		f.manager.StepDown(ctx)
		return time.Since(start)
	}
	t.Run("no other node runs", func(t *testing.T) {
		f := newLeadershipFixture(t, "node-1", "node-1", 3, 2, "node-1", "node-2", "node-3")
		delete(f.membership.nodes, "node-2")
		delete(f.membership.nodes, "node-3")
		f.positions.set("node-1", ReplicaPosition{LastTerm: 1, LastOffset: 100})
		if took := stepDown(f, context.Background()); took > time.Second {
			t.Fatalf("waited %v for nodes that do not run", took)
		}
	})
	t.Run("partitions have no other replica", func(t *testing.T) {
		f := newLeadershipFixture(t, "node-1", "node-1", 1, 1, "node-1", "node-2")
		f.positions.set("node-1", ReplicaPosition{LastTerm: 1, LastOffset: 100})
		if took := stepDown(f, context.Background()); took > time.Second {
			t.Fatalf("waited %v for a replica that does not exist", took)
		}
	})
	t.Run("nobody replaces the leader", func(t *testing.T) {
		f := newLeadershipFixture(t, "node-1", "node-1", 3, 2, "node-1", "node-2", "node-3")
		f.store.leader = false
		for _, id := range []string{"node-1", "node-2", "node-3"} {
			f.positions.set(id, ReplicaPosition{LastTerm: 1, LastOffset: 100})
		}
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		if took := stepDown(f, ctx); took > 2*time.Second {
			t.Fatalf("went on waiting for %v after its time was up", took)
		}
	})
}

// settlingPositions does not answer for this node's own log, as while the node
// is taking the partition over.
type settlingPositions struct {
	*fakePositions
	settled chan struct{}
}

func (p settlingPositions) ReplicaLogPosition(ctx context.Context, addr string, partitionID int32) (bool, int64, int64, int64, bool, error) {
	if addr == "" {
		<-p.settled
	}
	return p.fakePositions.ReplicaLogPosition(ctx, addr, partitionID)
}

// A node is stopped while it is taking a partition over. It says that it leaves
// within the usual time, and does not refuse publishes for all of its partitions
// until it has read that one's log.
func TestStepDown_DoesNotWaitForAPartitionBeingTakenOver(t *testing.T) {
	f := newLeadershipFixture(t, "node-1", "node-1", 3, 2, "node-1", "node-2", "node-3")
	f.store.leader = false
	settled := make(chan struct{})
	defer close(settled)
	f.manager.positions = settlingPositions{f.positions, settled}
	left := make(chan struct{})
	f.manager.membership = &announcingMembership{f.membership, func() { close(left) }}

	ctx, cancel := context.WithTimeout(context.Background(), stepDownCatchUp+time.Second)
	defer cancel()
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		f.manager.StepDown(ctx)
	}()
	select {
	case <-left:
	case <-time.After(stepDownCatchUp + 5*time.Second):
		t.Fatal("the node does not say that it leaves while it is taking a partition over")
	}
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("StepDown went on after its time was up")
	}
}

// The Raft leader replaces the leaders among a node's partitions as soon as
// the node says that it leaves, not when its heartbeats have stayed away.
func TestStepDown_LeaderThatLeftIsReplacedAtOnce(t *testing.T) {
	f := newLeadershipFixture(t, "node-2", "node-1", 3, 2, "node-1", "node-2", "node-3")
	f.positions.set("node-2", ReplicaPosition{LastTerm: 1, LastOffset: 90})
	f.positions.set("node-3", ReplicaPosition{LastTerm: 1, LastOffset: 100})
	f.manager.replaceDepartedLeaders()
	if got := f.committed(t); got.LeaderID != "node-1" {
		t.Fatalf("leader is %q although nobody left", got.LeaderID)
	}
	delete(f.membership.nodes, "node-1")
	f.manager.nodeLeft.Store(true)
	f.manager.replaceDepartedLeaders()
	if got := f.committed(t); got.LeaderID != "node-3" {
		t.Fatalf("leader is %q after node-1 left, want node-3, which holds the most of the log", got.LeaderID)
	}
}

// A node that says it leaves is out of the others' count at once, and stays
// out when a heartbeat it sent before arrives late. Its next process is back
// in as soon as it is heard from.
func TestMembership_NodeThatLeavesIsNotWaitedFor(t *testing.T) {
	addrA, addrB := freeAddr(t), freeAddr(t)
	a := quickMember(t, "node-a", addrA, nil)
	b := quickMember(t, "node-b", addrB, []string{addrA})
	leftNodes := make(chan *Node, 4)
	b.OnLeave(func(node *Node) { leftNodes <- node })
	startMember(t, a)
	startMember(t, b)
	eventually(t, "the two nodes know each other", func() bool { return alive(a, "node-b") && alive(b, "node-a") })

	sentBefore := time.Now().UnixMilli()
	a.AnnounceLeaving(context.Background())
	select {
	case node := <-leftNodes:
		if node.ID != "node-a" || node.State != NodeStateLeft {
			t.Fatalf("reported as left: %+v", node)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("node-b was not told that node-a leaves")
	}
	late := func(at int64) {
		b.handleHeartbeatMessage(&GossipMessage{
			Type: "heartbeat", NodeID: "node-a", Address: "grpc-of-node-a", RaftAddr: "raft-of-node-a", GossipAddr: addrA, Timestamp: at,
		})
	}
	late(sentBefore)
	if alive(b, "node-a") {
		t.Fatal("a heartbeat from before the node left brought it back")
	}
	if !alive(a, "node-b") {
		t.Fatal("the node that leaves lost sight of the others, whose decisions it still has to follow")
	}
	time.Sleep(3 * a.config.HeartbeatInterval)
	if alive(b, "node-a") {
		t.Fatal("the node went on sending heartbeats after it left")
	}
	if _, err := b.GetNode("node-a"); err != nil {
		t.Fatalf("the node is no member any more, but it was only stopped: %v", err)
	}

	// The clock of the node's machine is set back while it is stopped. No
	// heartbeat from before can be under way any more, so this is a new one.
	b.mu.Lock()
	left := b.leftAt["node-a"]
	left.heard = left.heard.Add(-lateHeartbeatWait)
	b.leftAt["node-a"] = left
	b.mu.Unlock()
	late(sentBefore - time.Hour.Milliseconds())
	if !alive(b, "node-a") {
		t.Fatal("a node whose clock was set back is not taken back")
	}
	b.handleLeaving(&GossipMessage{Type: messageLeaving, NodeID: "node-a", Timestamp: time.Now().UnixMilli()})

	a.Stop()
	restarted := quickMember(t, "node-a", addrA, []string{addrB})
	startMember(t, restarted)
	eventually(t, "the node is back after its restart", func() bool { return alive(b, "node-a") && alive(restarted, "node-b") })
}

// A node of an older version answers a kind of message it does not know by
// ignoring it. This one must do the same for kinds that come later, and go on
// reading the connection.
func TestMembership_UnknownMessageIsIgnored(t *testing.T) {
	addr := freeAddr(t)
	m := quickMember(t, "node-a", addr, nil)
	startMember(t, m)
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	enc := json.NewEncoder(conn)
	_ = enc.Encode(GossipMessage{Type: "of-a-later-version", NodeID: "node-b"})
	_ = enc.Encode(GossipMessage{Type: "heartbeat", NodeID: "node-b", GossipAddr: freeAddr(t), Timestamp: time.Now().UnixMilli()})
	eventually(t, "the heartbeat after the unknown message is taken", func() bool {
		return slices.ContainsFunc(m.GetNodes(), func(n *Node) bool { return n.ID == "node-b" })
	})
}
