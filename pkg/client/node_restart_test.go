package client

import (
	"context"
	"fmt"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

// A node that was away for a few seconds is used again as soon as it is back.
// The client used to stay away from it for longer: its circuit breaker for ten
// seconds after the last failure, and gRPC, which waits longer and longer
// before it connects again, for up to two minutes.
func TestProducer_UsesANodeAgainSoonAfterItsRestart(t *testing.T) {
	t.Parallel()
	start := func(addr string) (*grpc.Server, string) {
		listener, err := net.Listen("tcp", addr)
		if err != nil {
			t.Fatal(err)
		}
		server := grpc.NewServer()
		types.RegisterEventServiceServer(server, &auditFuncEventServer{publishFn: func(context.Context, *types.PublishRequest) (*types.PublishResponse, error) {
			return &types.PublishResponse{Success: true}, nil
		}})
		types.RegisterPartitionServiceServer(server, &testPartitionServer{})
		go func() { _ = server.Serve(listener) }()
		return server, listener.Addr().String()
	}
	server, addr := start("127.0.0.1:0")
	cl, err := Dial(context.Background(), DefaultConfig(addr))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	producer, err := cl.NewProducer(DefaultProducerConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()

	var sent atomic.Int64
	send := func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := producer.Send(ctx, Message{MessageID: fmt.Sprint("m-", sent.Add(1)), Topic: "orders", Payload: []byte("x"), ScheduleAt: time.Now().Add(time.Minute)})
		return err
	}
	if err := send(); err != nil {
		t.Fatal(err)
	}

	server.Stop()
	for away := time.Now().Add(5 * time.Second); time.Now().Before(away); time.Sleep(20 * time.Millisecond) {
		if send() == nil {
			t.Fatal("published to a node that is not there")
		}
	}
	server, _ = start(addr)
	defer server.Stop()
	back := time.Now()
	// At worst the breaker has just opened when the connection is tried again:
	// a second for each, and the retries of a publish.
	for send() != nil {
		if time.Since(back) > 4*time.Second {
			t.Fatalf("the node is not used again %s after it came back", time.Since(back).Round(time.Millisecond))
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Logf("used again %s after it came back", time.Since(back).Round(time.Millisecond))
}
