package replication

import (
	"context"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"google.golang.org/grpc"
)

// deletionServer is a follower that notes in which order it is told of deleted
// groups and of progress. An old one does not know deletions.
type deletionServer struct {
	types.UnimplementedReplicationServiceServer
	old bool

	mu       sync.Mutex
	received []string
}

func (s *deletionServer) Append(_ context.Context, req *types.ReplicationAppendRequest) (*types.ReplicationAppendResponse, error) {
	return &types.ReplicationAppendResponse{Success: true, LastOffset: -1}, nil
}

func (s *deletionServer) SyncConsumerProgress(_ context.Context, req *types.ReplicationProgressRequest) (*types.ReplicationProgressResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, group := range req.GetDeletedGroups() {
		s.received = append(s.received, "deleted "+group.GetGroupId())
	}
	for _, group := range req.GetGroups() {
		s.received = append(s.received, "progress "+group.GetGroupId())
	}
	return &types.ReplicationProgressResponse{Success: true, GroupsDeleted: !s.old}, nil
}

func (s *deletionServer) all() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.received)
}

func startDeletionLeader(t *testing.T, follower *deletionServer) (l *Leader, deletions, progress *atomic.Uint64, address string) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	types.RegisterReplicationServiceServer(srv, follower)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	deletions, progress = &atomic.Uint64{}, &atomic.Uint64{}
	progress.Store(1)
	l = NewLeader(0, 500, 20*time.Millisecond, newLeaderTestWAL(t), 2, "leader", nil)
	l.SetProgressPageSource(progress.Load, func(types.ProgressCursor) ([]*types.ConsumerGroupProgress, types.ProgressCursor, bool, error) {
		return []*types.ConsumerGroupProgress{{GroupId: "g", Topic: "t"}}, types.ProgressCursor{}, true, nil
	})
	l.SetGroupDeletionSource(deletions.Load, func() []*types.DeletedConsumerGroup {
		return []*types.DeletedConsumerGroup{{GroupId: "gone", DeletedTs: 5}}
	})
	return l, deletions, progress, lis.Addr().String()
}

// A follower is told which groups are gone before it is sent progress, and
// again whenever it is connected anew.
func TestLeader_DeletedGroupsGoBeforeProgress(t *testing.T) {
	follower := &deletionServer{}
	l, deletions, _, address := startDeletionLeader(t, follower)
	deletions.Store(1)
	if err := l.AddFollower("f1", address); err != nil {
		t.Fatal(err)
	}
	l.Start()
	defer l.Stop()
	waitFor(t, "progress", func() bool { return len(follower.all()) >= 2 })
	if got := follower.all(); got[0] != "deleted gone" || got[1] != "progress g" {
		t.Fatalf("the follower was sent %v", got)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if pending := l.WaitGroupDeletions(ctx, 1); len(pending) != 0 {
		t.Fatalf("%v have not confirmed", pending)
	}

	// Another one is deleted while nothing else changes.
	deletions.Store(2)
	if pending := l.WaitGroupDeletions(ctx, 1); len(pending) != 0 {
		t.Fatalf("%v have not confirmed the second deletion", pending)
	}
	count := func() (n int) {
		for _, what := range follower.all() {
			if what == "deleted gone" {
				n++
			}
		}
		return n
	}
	if got := count(); got != 2 {
		t.Fatalf("deletions were sent %d times, want 2", got)
	}
	time.Sleep(200 * time.Millisecond)
	if got := count(); got != 2 {
		t.Fatalf("deletions that are known were sent again: %d times", got)
	}
}

// A follower of an earlier build ignores deletions. It goes on receiving
// progress, and is named as one that has not confirmed.
func TestLeader_FollowerThatDoesNotKnowDeletions(t *testing.T) {
	follower := &deletionServer{old: true}
	l, deletions, progress, address := startDeletionLeader(t, follower)
	deletions.Store(1)
	if err := l.AddFollower("f1", address); err != nil {
		t.Fatal(err)
	}
	l.Start()
	defer l.Stop()
	received := func() int { return len(follower.all()) }
	waitFor(t, "progress", func() bool { return received() >= 2 })
	progress.Store(2)
	waitFor(t, "progress after the deletion was ignored", func() bool { return received() >= 3 })

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	if pending := l.WaitGroupDeletions(ctx, 2); len(pending) != 2 || pending[0] != "f1" {
		t.Fatalf("not confirmed by %v, want f1 and one that is not connected", pending)
	}
}
