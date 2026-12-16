package metadata

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/client/internal/connpool"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type controllablePartitionServer struct {
	types.UnimplementedPartitionServiceServer
	mu      sync.Mutex
	leader  string
	blockCh chan struct{}
	calls   atomic.Int32
}

func (s *controllablePartitionServer) ListPartitions(ctx context.Context, _ *types.ListPartitionsRequest) (*types.ListPartitionsResponse, error) {
	s.calls.Add(1)
	s.mu.Lock()
	block := s.blockCh
	leader := s.leader
	s.mu.Unlock()
	if block != nil {
		select {
		case <-block:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return &types.ListPartitionsResponse{
		Partitions: []*types.PartitionInfo{
			{PartitionId: 0, LeaderId: leader},
		},
	}, nil
}

func startTestPartitionGRPC(t *testing.T, srv types.PartitionServiceServer) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	gs := grpc.NewServer()
	types.RegisterPartitionServiceServer(gs, srv)
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(func() {
		gs.Stop()
		_ = lis.Close()
	})
	return lis.Addr().String()
}

func TestManager_MarkStaleWakesRefreshAndCloseDoesNotHang(t *testing.T) {
	srv := &controllablePartitionServer{leader: "node-1"}
	addr := startTestPartitionGRPC(t, srv)

	pool, err := connpool.New(context.Background(), []string{addr}, connpool.Config{
		ConnectionsPerNode: 1,
		DialTimeout:        2 * time.Second,
		DialOptions:        []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())},
	})
	if err != nil {
		t.Fatalf("connpool.New: %v", err)
	}
	defer pool.Close()

	changedCh := make(chan []int32, 4)
	mgr := NewManager(pool, Config{
		TTL:             time.Hour,
		RefreshInterval: time.Hour, // intentionally huge so only MarkStale wakes background refresh
		RequestTimeout:  10 * time.Second,
		NodeIDToAddress: map[string]string{"node-1": addr, "node-2": addr},
		OnTopologyChange: func(_ []string, changedPartitions []int32) {
			changedCh <- changedPartitions
		},
	})
	if err := mgr.Refresh(context.Background()); err != nil {
		t.Fatalf("initial Refresh: %v", err)
	}

	bgCtx, bgCancel := context.WithCancel(context.Background())
	mgr.Start(bgCtx)

	// Change leader and trigger MarkStale(); background loop must wake immediately.
	srv.mu.Lock()
	srv.leader = "node-2"
	srv.mu.Unlock()
	mgr.MarkStale()

	select {
	case changed := <-changedCh:
		if len(changed) != 1 || changed[0] != 0 {
			t.Fatalf("expected changed partition [0], got %v", changed)
		}
	case <-time.After(time.Second):
		t.Fatal("MarkStale did not wake background refresh")
	}

	// Now block the next ListPartitions call and verify bgCancel()+Close() return immediately
	// rather than hanging for RequestTimeout (10s).
	block := make(chan struct{})
	srv.mu.Lock()
	srv.blockCh = block
	srv.mu.Unlock()
	beforeCalls := srv.calls.Load()
	mgr.MarkStale()
	deadline := time.Now().Add(time.Second)
	for srv.calls.Load() == beforeCalls && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}

	closeDone := make(chan struct{})
	go func() {
		bgCancel()
		mgr.Close()
		close(closeDone)
	}()
	select {
	case <-closeDone:
	case <-time.After(500 * time.Millisecond):
		close(block)
		t.Fatal("Manager.Close hung while background refresh was blocked")
	}
	close(block)
}
