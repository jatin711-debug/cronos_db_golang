package replication

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type fixedAppendRespServer struct {
	types.UnimplementedReplicationServiceServer
	resp *types.ReplicationAppendResponse
}

func (s *fixedAppendRespServer) Append(_ context.Context, _ *types.ReplicationAppendRequest) (*types.ReplicationAppendResponse, error) {
	return s.resp, nil
}

// An empty probe sent while a follower is behind (resp.LastOffset < prev) must
// not reset a previously acknowledged f.HighWatermark back to -1.
func TestLeader_EmptyProbeDoesNotClobberHighWatermark(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	types.RegisterReplicationServiceServer(srv, &fixedAppendRespServer{
		resp: &types.ReplicationAppendResponse{
			Success:    true,
			LastOffset: 5,
			NextOffset: 6,
		},
	})
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	wal := newLeaderTestWAL(t)
	loggedAt(t, wal, 0, 12) // prev = 11 > follower LastOffset 5

	l := NewLeader(0, 100, time.Hour, wal, 2, "leader", nil)
	f := &FollowerInfo{
		ID:            "f1",
		Address:       lis.Addr().String(),
		client:        types.NewReplicationServiceClient(conn),
		conn:          conn,
		Connected:     true,
		HighWatermark: 5,
		NextOffset:    6,
	}
	if err := l.appendToFollower(f, nil, 0); err != nil {
		t.Fatalf("empty probe failed: %v", err)
	}
	if f.HighWatermark != 5 {
		t.Fatalf("empty probe clobbered HighWatermark to %d, want 5", f.HighWatermark)
	}
}

// When a delta carries more completions beyond a follower's log end than
// maxRoundCarry, shipProgressDelta must clear progressCarry, reset
// progressFullAt, and record the full reach so the follower does not retain
// unbounded slices and triggers a clean full copy once its log catches up.
func TestLeader_ProgressDeltaCarryOverflowBoundsMemoryAndTriggersFullCopy(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	follower := &progressRecordingServer{}
	srv := grpc.NewServer()
	types.RegisterReplicationServiceServer(srv, follower)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	client := types.NewReplicationServiceClient(conn)
	l := NewLeader(0, 100, time.Hour, nil, 2, "leader", nil)
	f := &FollowerInfo{
		ID:             "f1",
		client:         client,
		conn:           conn,
		Connected:      true,
		NextOffset:     10,
		LastAckTS:      time.Now().UnixMilli(),
		progressFullAt: time.Now(),
	}

	overflowOffsets := make([]int64, maxRoundCarry+10)
	for i := range overflowOffsets {
		overflowOffsets[i] = int64(10 + i)
	}
	deltaSource := func(uint64) ([]*types.ConsumerGroupProgress, uint64, bool) {
		return []*types.ConsumerGroupProgress{{
			GroupId:          "g",
			Topic:            "t",
			CommittedOffset:  0,
			CompletedOffsets: overflowOffsets,
		}}, 2, true
	}

	l.shipProgressDelta(f, client, deltaSource, 1, nil, 10, 0, false)

	f.mu.Lock()
	defer f.mu.Unlock()
	if f.progressCarry != nil {
		t.Fatalf("progressCarry was not cleared on overflow: len=%d", len(f.progressCarry["g"]))
	}
	if !f.progressFullAt.IsZero() {
		t.Fatal("progressFullAt was not reset on carry overflow")
	}
	wantReach := overflowOffsets[len(overflowOffsets)-1] + 1
	if f.progressSentReach != wantReach {
		t.Fatalf("progressSentReach = %d, want %d so full copy triggers when follower catches up", f.progressSentReach, wantReach)
	}
}
