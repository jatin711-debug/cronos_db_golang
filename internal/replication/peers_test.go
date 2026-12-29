package replication

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"

	"google.golang.org/grpc"
)

// positions answers every question with the partition's number, once wait, if
// set, is closed.
type positions struct {
	types.UnimplementedReplicationServiceServer
	asked atomic.Int32
	wait  chan struct{}
}

func (p *positions) Position(_ context.Context, req *types.ReplicationPositionRequest) (*types.ReplicationPositionResponse, error) {
	p.asked.Add(1)
	if p.wait != nil && req.GetPartitionId() == 0 {
		<-p.wait
	}
	return &types.ReplicationPositionResponse{Found: true, LastOffset: int64(req.GetPartitionId())}, nil
}

func (p *positions) LeaderReport(context.Context, *types.ReplicationLeaderReportRequest) (*types.ReplicationLeaderReportResponse, error) {
	return &types.ReplicationLeaderReportResponse{NodeId: "node-b"}, nil
}

// servePositions serves p at addr and returns where, and how to stop it.
func servePositions(t *testing.T, addr string, p *positions) (*countingListener, func()) {
	t.Helper()
	var lis net.Listener
	var err error
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		if lis, err = net.Listen("tcp", addr); err == nil || time.Now().After(deadline) {
			break
		}
	}
	if err != nil {
		t.Fatal(err)
	}
	counted := &countingListener{Listener: lis}
	server := grpc.NewServer()
	types.RegisterReplicationServiceServer(server, p)
	go server.Serve(counted)
	t.Cleanup(server.Stop)
	return counted, server.Stop
}

func askPosition(t *testing.T, peers *Peers, addr string, partitionID int32) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := peers.Position(ctx, addr, partitionID, 0, nil)
	if err == nil && resp.GetLastOffset() != int64(partitionID) {
		t.Errorf("partition %d: answer %v", partitionID, resp)
	}
	return err
}

// A node is asked about all of its replicas over one connection.
func TestPeers_AskANodeOverOneConnection(t *testing.T) {
	lis, _ := servePositions(t, "127.0.0.1:0", &positions{})
	addr := lis.Addr().String()
	peers := NewPeers()
	defer peers.Close()
	for round := 0; round < 3; round++ {
		var wg sync.WaitGroup
		for id := int32(0); id < 50; id++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if err := askPosition(t, peers, addr, id); err != nil {
					t.Error(err)
				}
			}()
		}
		wg.Wait()
		if report, err := peers.LeaderReport(context.Background(), addr, nil); err != nil || report.GetNodeId() != "node-b" {
			t.Errorf("leader report: %v, %v", report, err)
		}
	}
	if got := lis.opened.Load(); got != 1 {
		t.Fatalf("153 questions took %d connections, want 1", got)
	}
}

// A node that was away is asked again as soon as it is back. gRPC would keep a
// connection that failed waiting for a second, then longer each time.
func TestPeers_ANodeThatIsBackIsAskedAtOnce(t *testing.T) {
	lis, stop := servePositions(t, "127.0.0.1:0", &positions{})
	addr := lis.Addr().String()
	peers := NewPeers()
	defer peers.Close()
	if err := askPosition(t, peers, addr, 1); err != nil {
		t.Fatal(err)
	}
	stop()
	for range 5 {
		if err := askPosition(t, peers, addr, 1); err == nil {
			t.Fatal("a node that is down answered")
		}
	}
	servePositions(t, addr, &positions{})
	start := time.Now()
	if err := askPosition(t, peers, addr, 1); err != nil {
		t.Fatalf("the node that is back is not reached: %v", err)
	}
	if took := time.Since(start); took > 500*time.Millisecond {
		t.Fatalf("the node that is back was asked after %v", took)
	}
}

// A question that fails does not take the answer from others that are under way
// on the same connection, and closing leaves them their answer too.
func TestPeers_AConnectionIsClosedOnceItIsNotUsed(t *testing.T) {
	served := &positions{wait: make(chan struct{})}
	lis, _ := servePositions(t, "127.0.0.1:0", served)
	addr := lis.Addr().String()
	peers := NewPeers()
	slow := make(chan error, 1)
	go func() { slow <- askPosition(t, peers, addr, 0) }()
	for deadline := time.Now().Add(5 * time.Second); served.asked.Load() == 0; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the question did not arrive")
		}
	}

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := peers.Position(cancelled, addr, 1, 0, nil); err == nil {
		t.Fatal("a cancelled question was answered")
	}
	if err := askPosition(t, peers, addr, 2); err != nil {
		t.Fatal(err)
	}
	peers.Close()
	if err := askPosition(t, peers, addr, 3); err != nil {
		t.Fatalf("after Close: %v", err)
	}
	close(served.wait)
	if err := <-slow; err != nil {
		t.Fatalf("the question under way was cut off: %v", err)
	}
	peers.mu.Lock()
	defer peers.mu.Unlock()
	if len(peers.conns) != 0 {
		t.Fatalf("%d connections kept after Close", len(peers.conns))
	}
}
