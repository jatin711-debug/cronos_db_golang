package replication

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/internal/logcontrol"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// formatServer takes appends in one of the two formats, as the cluster's record
// of the partition says on that node.
type formatServer struct {
	gatedReplServer
	termStart atomic.Bool
	refused   atomic.Int64
}

func (s *formatServer) Append(ctx context.Context, req *types.ReplicationAppendRequest) (*types.ReplicationAppendResponse, error) {
	if s.termStart.Load() {
		s.refused.Add(1)
		return nil, status.Error(codes.FailedPrecondition, "the committed partition format requires AppendTermStart")
	}
	return s.gatedReplServer.Append(ctx, req)
}

func (s *formatServer) AppendTermStart(ctx context.Context, req *types.ReplicationTermAppendRequest) (*types.ReplicationAppendResponse, error) {
	if !s.termStart.Load() {
		s.refused.Add(1)
		return nil, status.Error(codes.FailedPrecondition, "partition does not require the term-start format on this node")
	}
	return s.gatedReplServer.Append(ctx, req.GetAppend())
}

// The cluster decides that a partition requires another format of its log, and
// the leader and its follower hear of it one after the other. Publishes wait for
// that, whichever is first; they used to be refused.
func TestLeader_PublishesWaitWhileTheLogFormatChanges(t *testing.T) {
	setup := func(t *testing.T) (*Leader, *formatServer) {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		follower := &formatServer{gatedReplServer: gatedReplServer{gate: make(chan struct{})}}
		close(follower.gate)
		srv := grpc.NewServer()
		types.RegisterReplicationServiceServer(srv, follower)
		go func() { _ = srv.Serve(lis) }()
		t.Cleanup(srv.Stop)
		l := NewLeader(0, 500, time.Hour, nil, 2, "leader", nil)
		t.Cleanup(l.Stop)
		if err := l.AddFollower("follower", lis.Addr().String()); err != nil {
			t.Fatal(err)
		}
		if err := l.Replicate(batchAt(0, 1)); err != nil {
			t.Fatal(err)
		}
		return l, follower
	}
	publish := func(t *testing.T, l *Leader, follower *formatServer, heard func()) {
		answer := make(chan error, 1)
		go func() { answer <- l.Replicate(batchAt(1, 1)) }()
		waitFor(t, "the follower to refuse the format", func() bool { return follower.refused.Load() > 1 })
		heard()
		if err := <-answer; err != nil {
			t.Fatalf("a publish was refused while the format changed: %v", err)
		}
	}
	t.Run("the follower hears of it first", func(t *testing.T) {
		l, follower := setup(t)
		follower.termStart.Store(true)
		publish(t, l, follower, func() { l.SetTermStartFormat(logcontrol.TermStartFormat) })
	})
	t.Run("the leader hears of it first", func(t *testing.T) {
		l, follower := setup(t)
		l.SetTermStartFormat(logcontrol.TermStartFormat)
		publish(t, l, follower, func() { follower.termStart.Store(true) })
	})
	t.Run("the follower never does", func(t *testing.T) {
		l, follower := setup(t)
		l.SetTermStartFormat(logcontrol.TermStartFormat)
		if err := l.Replicate(batchAt(1, 1)); err == nil {
			t.Fatal("a publish was accepted that the follower refused")
		}
		before := follower.refused.Load()
		start := time.Now()
		if err := l.Replicate(batchAt(1, 1)); err == nil {
			t.Fatal("a publish was accepted that the follower refused")
		}
		if took := time.Since(start); took >= formatsAgreeWithin || follower.refused.Load() > before+2 {
			t.Fatalf("the second publish waited %s for a follower that keeps refusing, and asked it %d times", took, follower.refused.Load()-before)
		}
	})
}
