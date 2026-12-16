package connpool

import (
	"context"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func TestPool_SlowAddNodeDoesNotBlockHealthyLookups(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv := grpc.NewServer()
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(func() {
		srv.Stop()
		_ = lis.Close()
	})
	healthyAddr := lis.Addr().String()

	dialStarted := make(chan struct{}, 1)
	releaseDial := make(chan struct{})
	dialer := func(ctx context.Context, target string) (net.Conn, error) {
		if target != healthyAddr {
			select {
			case dialStarted <- struct{}{}:
			default:
			}
			select {
			case <-releaseDial:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		var d net.Dialer
		return d.DialContext(ctx, "tcp", target)
	}

	pool, err := New(context.Background(), []string{healthyAddr}, Config{
		ConnectionsPerNode: 1,
		DialTimeout:        2 * time.Second,
		DialOptions: []grpc.DialOption{
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithContextDialer(dialer),
		},
	})
	if err != nil {
		t.Fatalf("pool.New: %v", err)
	}
	defer pool.Close()

	addCtx, addCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer addCancel()
	addDone := make(chan error, 1)
	go func() {
		addDone <- pool.AddNode(addCtx, "127.0.0.1:1")
	}()

	select {
	case <-dialStarted:
	case <-time.After(time.Second):
		addCancel()
		close(releaseDial)
		<-addDone
		t.Fatal("slow AddNode did not reach dialer")
	}

	// Healthy lookups must complete immediately while the slow AddNode dial is blocked.
	lookupDone := make(chan error, 1)
	go func() {
		_, err := pool.EventClient(healthyAddr)
		lookupDone <- err
	}()
	select {
	case err := <-lookupDone:
		if err != nil {
			addCancel()
			close(releaseDial)
			<-addDone
			t.Fatalf("EventClient(%s) failed: %v", healthyAddr, err)
		}
	case <-time.After(150 * time.Millisecond):
		addCancel()
		close(releaseDial)
		<-addDone
		t.Fatal("EventClient on healthy node blocked behind slow AddNode dial")
	}

	addCancel()
	close(releaseDial)
	<-addDone
}
