package api

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/internal/cluster"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestRaftServiceHandler_StatusUnavailableWithoutRaft(t *testing.T) {
	h := NewRaftServiceHandler(nil, "node-1")

	_, err := h.Status(context.Background(), &types.RaftStatusRequest{})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("expected Unavailable, got %v", err)
	}
}

func TestRaftServiceHandler_JoinValidation(t *testing.T) {
	h := NewRaftServiceHandler(nil, "node-1")

	_, err := h.Join(context.Background(), &types.RaftJoinRequest{NodeId: "", Address: ""})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument, got %v", err)
	}
}

func TestRaftServiceHandler_LeaveValidation(t *testing.T) {
	h := NewRaftServiceHandler(nil, "node-1")

	_, err := h.Leave(context.Background(), &types.RaftLeaveRequest{NodeId: ""})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument, got %v", err)
	}
}

// A node is made a voter on request only if it is a member of the cluster. The
// request used to go straight to Raft: naming a node nobody had heard of, or
// one of a build the cluster's data is not safe with, made it count towards
// the majority all the same.
func TestRaftServiceHandler_JoinRefusesANodeThatIsNoMember(t *testing.T) {
	addr := func() string {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer l.Close()
		return l.Addr().String()
	}
	manager := cluster.NewManager(&cluster.Config{
		NodeID: "node-1", GossipAddr: addr(), GRPCAddr: addr(), RaftAddr: addr(), RaftDir: t.TempDir(),
		Bootstrap: true, PartitionCount: 1, ReplicationFactor: 1, HeartbeatInterval: 500 * time.Millisecond,
	})
	if err := manager.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = manager.Stop() })
	for deadline := time.Now().Add(15 * time.Second); !manager.IsLeader() || !manager.MetadataCurrent(); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the only node did not become the Raft leader")
		}
	}

	// Something listens there, so that its being unreachable is not the reason.
	stranger, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer stranger.Close()
	resp, err := NewRaftServiceHandler(manager, "node-1").Join(context.Background(), &types.RaftJoinRequest{NodeId: "stranger", Address: stranger.Addr().String()})
	if err != nil {
		t.Fatal(err)
	}
	if resp.GetSuccess() || !strings.Contains(resp.GetError(), "not a member") {
		t.Fatalf("join of a node that is no member: success=%v error=%q", resp.GetSuccess(), resp.GetError())
	}
	voters, err := manager.GetRaft().Voters()
	if err != nil || len(voters) != 1 {
		t.Fatalf("voters after the refusal: %v (%v), want node-1 alone", voters, err)
	}
}
