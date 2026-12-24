package api

import (
	"context"
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/internal/partition"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// A subscription and its stream of acks last until the consumer ends them. A
// server that is stopped has to end them itself, with a status that sends the
// consumer to another node: it used to wait for them until its time was up.
func TestGracefulStopEndsOpenStreams(t *testing.T) {
	pm := partition.NewPartitionManager("node-a", &types.Config{
		DataDir: t.TempDir(), PartitionCount: 1, FsyncMode: "periodic", FlushIntervalMS: 10,
		TickMS: 10, WheelSize: 64, DedupTTLHours: 1, BloomCapacity: 10000, ReplicationFactor: 1,
	})
	defer pm.Close()
	if err := pm.CreatePartition(0, "orders"); err != nil {
		t.Fatal(err)
	}
	p, err := pm.GetInternalPartition(0)
	if err != nil {
		t.Fatal(err)
	}
	config := DefaultConfig()
	config.Address = "127.0.0.1:0"
	server, err := NewGRPCServer(config)
	if err != nil {
		t.Fatal(err)
	}
	server.RegisterServices(NewEventServiceHandler(pm, p.DedupStore, p.ConsumerGroup), nil, nil, nil)
	if err := server.Start(); err != nil {
		t.Fatal(err)
	}
	defer server.Stop()

	conn, err := grpc.NewClient(server.Address(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	events := types.NewEventServiceClient(conn)
	subscription, err := events.Subscribe(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := subscription.Send(&types.SubscribeRequest{ConsumerGroup: "workers", Topic: "orders", PartitionId: 0, SubscriptionId: "one", StartOffset: -1}); err != nil {
		t.Fatal(err)
	}
	acks, err := events.Ack(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// An answer shows that the ack stream is being served.
	if err := acks.Send(&types.AckRequest{DeliveryId: "no such delivery", Success: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := acks.Recv(); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(10 * time.Second); p.Dispatcher.GetStats().ActiveSubscriptions == 0; {
		if time.Now().After(deadline) {
			t.Fatal("the subscription was not registered")
		}
		time.Sleep(5 * time.Millisecond)
	}

	stopCtx, stopCancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer stopCancel()
	server.GracefulStopWithTimeout(stopCtx)
	if stopCtx.Err() != nil {
		t.Fatal("the server waited for the open streams until its time was up")
	}
	if _, err := subscription.Recv(); status.Code(err) != codes.Unavailable {
		t.Errorf("the subscription ended with %v, want Unavailable", err)
	}
	if _, err := acks.Recv(); status.Code(err) != codes.Unavailable {
		t.Errorf("the ack stream ended with %v, want Unavailable", err)
	}
}
