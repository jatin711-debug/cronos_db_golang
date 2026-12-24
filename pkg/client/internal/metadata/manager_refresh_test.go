package metadata

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/client/internal/connpool"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

// metadataNode is a node that answers metadata requests, or takes them and
// does not answer while hold is open.
type metadataNode struct {
	types.UnimplementedPartitionServiceServer

	mu     sync.Mutex
	leader string
	calls  int
	hold   chan struct{}
}

func (n *metadataNode) ListPartitions(ctx context.Context, _ *types.ListPartitionsRequest) (*types.ListPartitionsResponse, error) {
	n.mu.Lock()
	n.calls++
	leader, hold := n.leader, n.hold
	n.mu.Unlock()
	if hold != nil {
		select {
		case <-hold:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return &types.ListPartitionsResponse{Partitions: []*types.PartitionInfo{{PartitionId: 0, LeaderId: leader}}}, nil
}

func (n *metadataNode) set(leader string, hold chan struct{}) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.leader, n.hold = leader, hold
}

func (n *metadataNode) asked() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.calls
}

// managerOf returns a manager for a cluster of the given nodes, whose
// addresses are a:1, b:1 and so on.
func managerOf(t *testing.T, nodes ...*metadataNode) *Manager {
	t.Helper()
	listeners := map[string]*bufconn.Listener{}
	var addresses []string
	for i, node := range nodes {
		addr := string(rune('a'+i)) + ":1"
		addresses = append(addresses, addr)
		lis := bufconn.Listen(1 << 16)
		listeners[addr] = lis
		srv := grpc.NewServer()
		types.RegisterPartitionServiceServer(srv, node)
		go func() { _ = srv.Serve(lis) }()
		t.Cleanup(srv.Stop)
	}
	pool, err := connpool.New(t.Context(), addresses, connpool.Config{
		ConnectionsPerNode: 1,
		DialTimeout:        5 * time.Second,
		DialOptions: []grpc.DialOption{
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithContextDialer(func(ctx context.Context, addr string) (net.Conn, error) {
				return listeners[addr].DialContext(ctx)
			}),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	pool.AwaitBootstrap(t.Context(), time.Second)
	manager := NewManager(pool, Config{TTL: time.Hour, RefreshInterval: time.Hour, RequestTimeout: 10 * time.Second})
	t.Cleanup(func() {
		manager.Close()
		_ = pool.Close()
	})
	return manager
}

// A node that takes a request and does not answer it costs one refresh a short
// delay. After that the node that does answer is asked first.
func TestRefresh_FrozenNodeDoesNotHoldUpTheOthers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		frozen, live := &metadataNode{hold: make(chan struct{})}, &metadataNode{leader: "b"}
		manager := managerOf(t, frozen, live)

		start := time.Now()
		if err := manager.Refresh(t.Context()); err != nil {
			t.Fatal(err)
		}
		if waited := time.Since(start); waited > nextSourceDelay {
			t.Errorf("the refresh took %v with a node that answers at once", waited)
		}
		if info, ok := manager.GetPartitionInfo(0); !ok || info.GetLeaderId() != "b" {
			t.Fatalf("partition 0 is %v, want what the live node said", info)
		}

		start = time.Now()
		if err := manager.Refresh(t.Context()); err != nil {
			t.Fatal(err)
		}
		if waited := time.Since(start); waited != 0 {
			t.Errorf("the next refresh waited %v for the frozen node again", waited)
		}
	})
}

// Everyone who finds the metadata stale at the same time waits for one refresh.
func TestEnsureFresh_ConcurrentCallersShareOneRefresh(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hold := make(chan struct{})
		node := &metadataNode{leader: "a", hold: hold}
		manager := managerOf(t, node)
		manager.Start(t.Context())

		manager.MarkStale()
		errs := make(chan error, 50)
		for range cap(errs) {
			go func() { errs <- manager.EnsureFresh(t.Context()) }()
		}
		synctest.Wait()
		close(hold)
		for range cap(errs) {
			if err := <-errs; err != nil {
				t.Fatal(err)
			}
		}
		synctest.Wait()
		if got := node.asked(); got != 1 {
			t.Fatalf("the node was asked %d times, want once", got)
		}
		if manager.IsStaleOrExpired() {
			t.Fatal("the metadata is still stale")
		}
	})
}

// A refresh that was under way when the metadata was marked stale may have
// asked too early. It does not count as the refresh the mark calls for.
func TestEnsureFresh_WaitsForARefreshThatBeganAfterTheMark(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hold := make(chan struct{})
		node := &metadataNode{leader: "old", hold: hold}
		manager := managerOf(t, node)

		early := make(chan error, 1)
		go func() { early <- manager.Refresh(t.Context()) }()
		synctest.Wait()

		node.set("new", nil)
		manager.MarkStale()
		late := make(chan error, 1)
		go func() { late <- manager.EnsureFresh(t.Context()) }()
		synctest.Wait()
		close(hold)
		if err := <-early; err != nil {
			t.Fatal(err)
		}
		if err := <-late; err != nil {
			t.Fatal(err)
		}
		if info, _ := manager.GetPartitionInfo(0); info.GetLeaderId() != "new" {
			t.Fatalf("leader %q after the refresh, want the one elected before the mark", info.GetLeaderId())
		}
		if got := node.asked(); got != 2 {
			t.Fatalf("the node was asked %d times, want 2", got)
		}
	})
}

// The caller's context ends its wait, not the refresh, which others share.
func TestRefresh_ContextBoundsTheWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hold := make(chan struct{})
		node := &metadataNode{leader: "a", hold: hold}
		manager := managerOf(t, node)

		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()
		start := time.Now()
		if err := manager.Refresh(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("got %v, want the caller's deadline", err)
		}
		if waited := time.Since(start); waited != 50*time.Millisecond {
			t.Fatalf("waited %v past a deadline of 50ms", waited)
		}
		close(hold)
		synctest.Wait()
		if _, ok := manager.GetPartitionInfo(0); !ok {
			t.Fatal("the refresh ended with the caller that began it")
		}
	})
}
