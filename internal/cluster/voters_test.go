package cluster

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// A node that joins while the cluster has no Raft leader becomes a voter once
// there is one. It used to be added only by a node that was the leader at the
// moment it first heard of the newcomer; otherwise it stayed without the
// cluster's metadata for good, as a replica of partitions it never took up.
func TestVoters_NodeThatJoinsDuringAFailoverIsAdded(t *testing.T) {
	nodes, seeds := startManagers(t, "127.0.0.1")
	leader, others := coordinatorOf(t, nodes)
	if err := leader.Stop(); err != nil {
		t.Fatal(err)
	}
	joined := startManager(t, "node-4", "127.0.0.1", freeAddr(t), seeds, false)
	within(t, 30*time.Second, "node-4 is a voter and has the cluster's metadata", func() bool {
		return slices.Contains(voterIDs(others[0]), "node-4") && slices.Contains(voterIDs(others[1]), "node-4") && joined.MetadataCurrent()
	})
}

// fakeVoters is a Raft group that takes every change.
type fakeVoters struct {
	mu     sync.Mutex
	voters map[string]string
	fail   error
	joins  int
}

func (f *fakeVoters) IsLeader() bool { return true }

func (f *fakeVoters) Voters() ([]Voter, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []Voter
	for id, addr := range f.voters {
		out = append(out, Voter{ID: id, Address: addr})
	}
	return out, nil
}

func (f *fakeVoters) Join(nodeID, addr string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.joins++
	if f.fail != nil {
		return f.fail
	}
	f.voters[nodeID] = addr
	return nil
}

// raftPort is a Raft port that accepts connections.
func raftPort(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	return l.Addr().String()
}

func TestVoters_FollowTheMembersThatMayVote(t *testing.T) {
	f := newLeadershipFixture(t, "a", "a", 3, 2, "a", "b", "c", "d")
	f.requireDirectly(t, testCap)
	f.advertise([]string{testCap}, "a", "b", "c")
	addr := map[string]string{"a": raftPort(t), "b": raftPort(t), "c": raftPort(t), "d": raftPort(t)}
	for id, node := range f.membership.nodes {
		node.RaftAddr = addr[id]
	}
	group := &fakeVoters{voters: map[string]string{"a": addr["a"]}}
	step := func(what string, want map[string]string) {
		t.Helper()
		f.manager.reconcileVoters(group)
		if fmt.Sprint(group.voters) != fmt.Sprint(want) {
			t.Fatalf("%s: voters %v, want %v", what, group.voters, want)
		}
	}

	f.membership.nodes["b"].State = NodeStateDead
	step("b is not heard from and d lacks what the cluster requires", map[string]string{"a": addr["a"], "c": addr["c"]})

	f.membership.nodes["b"].State = NodeStateAlive
	group.fail = errors.New("no majority")
	step("the change is not committed", map[string]string{"a": addr["a"], "c": addr["c"]})
	group.fail = nil
	f.advertise([]string{testCap}, "d")
	all := map[string]string{"a": addr["a"], "b": addr["b"], "c": addr["c"], "d": addr["d"]}
	step("b is back and d runs a newer build", all)

	joins := group.joins
	step("nothing changed", all)
	if group.joins != joins {
		t.Fatalf("a round with nothing to do made %d changes", group.joins-joins)
	}

	// A voter that is not heard from stays one until it is removed.
	f.membership.nodes["c"].State = NodeStateDead
	step("c failed", all)

	// One that announces another address is moved there, if it is reached there.
	unreachable := freeAddr(t)
	f.membership.nodes["d"].RaftAddr = unreachable
	step("d announces an address nobody answers at", all)
	addr["d"] = raftPort(t)
	f.membership.nodes["d"].RaftAddr = addr["d"]
	all["d"] = addr["d"]
	step("d moved", all)
}

// A node that is asked for by name is held to the same conditions as one the
// leader finds among the members.
func TestVoters_AdmissionOnRequestIsChecked(t *testing.T) {
	f := newLeadershipFixture(t, "a", "a", 3, 2, "a", "b")
	f.requireDirectly(t, testCap)
	addr := raftPort(t)
	f.membership.nodes["b"].RaftAddr = addr
	group := &fakeVoters{voters: map[string]string{}}
	for _, tc := range []struct {
		what, id, addr, want string
		prepare              func()
	}{
		{"a node nobody has heard of", "stranger", addr, "not a member", nil},
		{"a build without the requirement", "b", addr, testCap, nil},
		{"another address than it announces", "b", raftPort(t), "announces", func() { f.advertise([]string{testCap}, "b") }},
		{"a node that failed", "b", addr, "alive", func() { f.membership.nodes["b"].State = NodeStateSuspect }},
	} {
		if tc.prepare != nil {
			tc.prepare()
		}
		if err := f.manager.admitVoter(context.Background(), group, tc.id, tc.addr); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: %v, want an error naming %q", tc.what, err, tc.want)
		}
	}
	f.membership.nodes["b"].State = NodeStateAlive
	if err := f.manager.admitVoter(context.Background(), group, "b", addr); err != nil || group.voters["b"] != addr {
		t.Fatalf("b was not admitted: %v, voters %v", err, group.voters)
	}
}

// Every node forgets a node that was removed, also one that never sees the
// entry that says so: it was behind, and was sent a snapshot instead. Nobody
// is forgotten who only failed.
func TestVoters_ARemovedNodeIsForgottenWithoutHearingOfTheRemoval(t *testing.T) {
	f := newLeadershipFixture(t, "a", "a", 3, 2, "a", "b", "c", "d")
	group := &fakeVoters{voters: map[string]string{"a": "a", "b": "b", "c": "c"}}
	known := make(map[string]bool)
	step := func(what string, want ...string) {
		t.Helper()
		f.manager.forgetRemoved(group, known)
		var members []string
		for id := range f.membership.nodes {
			members = append(members, id)
		}
		slices.Sort(members)
		if !slices.Equal(members, want) {
			t.Fatalf("%s: members %v, want %v", what, members, want)
		}
	}
	f.membership.nodes["c"].State = NodeStateDead
	f.membership.nodes["d"].State = NodeStateDead
	step("c and d failed; d was never a voter", "a", "b", "c", "d")

	delete(group.voters, "b")
	delete(group.voters, "c")
	step("b and c are no voters any more, and b is still heard from", "a", "b", "d")

	f.membership.nodes["b"].State = NodeStateSuspect
	step("b is not heard from for a moment", "a", "b", "d")
	f.membership.nodes["b"].State = NodeStateDead
	step("b failed", "a", "d")

	// c is started again: it is heard of and added like a new node.
	f.membership.nodes["c"] = &Node{ID: "c", Address: "c", State: NodeStateAlive}
	step("c is back", "a", "c", "d")
	group.voters["c"] = "c"
	f.membership.nodes["c"].State = NodeStateDead
	step("c is a voter that failed", "a", "c", "d")

	// One that says that it leaves stays a member until it is removed.
	f.membership.nodes["c"].State = NodeStateLeft
	step("c was stopped", "a", "c", "d")
	delete(group.voters, "c")
	step("c was removed after it was stopped", "a", "d")

	// A node that was itself taken out keeps what it knows.
	group.voters = map[string]string{"d": "d"}
	step("a itself is no voter", "a", "d")
}

// The same with nodes that run: one is not told of the removal.
func TestVoters_ANodeThatMissedARemovalForgetsTheRemovedNode(t *testing.T) {
	nodes, _ := startManagers(t, "127.0.0.1")
	leader, others := coordinatorOf(t, nodes)
	removed, behind := others[0], others[1]
	removedID := removed.config.NodeID
	within(t, 10*time.Second, "the node knows the voters", func() bool { return len(voterIDs(behind)) == 3 && behind.MetadataCurrent() })
	time.Sleep(voterCheckInterval + time.Second) // and has compared its members with them
	if err := removed.Stop(); err != nil {
		t.Fatal(err)
	}
	behind.GetRaft().SetOnNodeRemoved(nil)
	within(t, 30*time.Second, "the node was removed", func() bool { return leader.RemoveNode(removedID) == nil })
	within(t, 30*time.Second, "the node that missed the removal forgot the node", func() bool {
		_, err := behind.membership.GetNode(removedID)
		return err != nil
	})
}
