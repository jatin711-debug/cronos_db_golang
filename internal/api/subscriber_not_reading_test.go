package api

import (
	"context"
	"fmt"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/internal/partition"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// A subscriber whose connection is up and which reads nothing holds up nobody:
// the other groups get their events, and the subscriber's subscription is
// ended once it has taken nothing for the send timeout. Ending it lets go of
// the send that waited for it, and its events go to the group's next consumer.
func TestSubscriberThatDoesNotReadIsEndedAndHoldsUpNobody(t *testing.T) {
	cfg := &types.Config{DataDir: t.TempDir(), PartitionCount: 1, FsyncMode: "periodic", FlushIntervalMS: 10, TickMS: 10, WheelSize: 64, DedupTTLHours: 1, BloomCapacity: 10000, DefaultAckTimeout: 2 * time.Second}
	pm := partition.NewPartitionManager("node", cfg)
	defer pm.Close()
	if err := pm.CreatePartition(0, "orders"); err != nil {
		t.Fatal(err)
	}
	if err := pm.StartPartition(0); err != nil {
		t.Fatal(err)
	}
	p, _ := pm.GetInternalPartition(0)
	scfg := DefaultConfig()
	scfg.Address = "127.0.0.1:0"
	scfg.SLORecorder = nil
	srv, err := NewGRPCServer(scfg)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Stop()
	srv.RegisterServices(NewEventServiceHandler(pm, p.DedupStore, p.ConsumerGroup), nil, NewPartitionServiceHandler(pm, nil, "node"), nil)
	if err = srv.Start(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	connect := func() types.EventServiceClient {
		// Small windows: the server learns soon that nothing is read.
		conn, err := grpc.NewClient(srv.listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithInitialWindowSize(64<<10), grpc.WithInitialConnWindowSize(64<<10), grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(16<<20)))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { conn.Close() })
		return types.NewEventServiceClient(conn)
	}
	subscribe := func(client types.EventServiceClient, group string) grpc.BidiStreamingClient[types.SubscribeRequest, types.Delivery] {
		stream, err := client.Subscribe(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := stream.Send(&types.SubscribeRequest{ConsumerGroup: group, Topic: "orders", PartitionId: 0, StartOffset: -1, SubscriptionId: "s", MaxBufferSize: 1000}); err != nil {
			t.Fatal(err)
		}
		return stream
	}
	// read acknowledges what a subscription is sent and counts the events.
	read := func(client types.EventServiceClient, stream grpc.BidiStreamingClient[types.SubscribeRequest, types.Delivery]) *atomic.Int64 {
		acks, err := client.Ack(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var events atomic.Int64
		go func() {
			for {
				if _, err := acks.Recv(); err != nil {
					return
				}
			}
		}()
		go func() {
			for {
				d, err := stream.Recv()
				if err != nil {
					return
				}
				batch := d.GetBatch()
				if d.GetEvent() != nil {
					batch = []*types.Event{d.GetEvent()}
				}
				if err := acks.Send(&types.AckRequest{DeliveryId: d.GetDeliveryId(), Success: true, NextOffset: batch[len(batch)-1].GetOffset() + 1}); err != nil {
					return
				}
				events.Add(int64(len(batch)))
			}
		}()
		return &events
	}

	idle := subscribe(connect(), "idle")
	reader := connect()
	read1 := read(reader, subscribe(reader, "reading"))
	time.Sleep(200 * time.Millisecond) // both are open

	const total, size = 60, 100 << 10 // far more than fits the windows
	publisher := connect()
	for i := range total {
		resp, err := publisher.Publish(ctx, &types.PublishRequest{Event: &types.Event{MessageId: fmt.Sprintf("m-%d", i), Topic: "orders", ScheduleTs: time.Now().UnixMilli(), Payload: make([]byte, size)}})
		if err != nil || !resp.GetSuccess() {
			t.Fatalf("publish %d: %v %v", i, resp, err)
		}
	}
	eventuallyWithin(t, 5*time.Second, "the other group to get every event", func() bool { return read1.Load() == total })
	if !strings.Contains(allStacks(), "GRPCStream).Send") {
		t.Fatal("setup: no send waits for the subscriber that does not read")
	}

	// The send timeout is 10 s at least.
	eventuallyWithin(t, 20*time.Second, "the subscription to be ended", func() bool { return p.Dispatcher.GetStats().ActiveSubscriptions == 1 })
	eventuallyWithin(t, 5*time.Second, "the send that waited to be let go", func() bool { return !strings.Contains(allStacks(), "GRPCStream).Send") })
	if entries := p.DLQ.Count(); entries != 0 {
		t.Fatalf("%d events were dead-lettered that nobody was sent", entries)
	}

	// What the client reads now is what was on its way, and then why it ended.
	for {
		_, err := idle.Recv()
		if err == nil {
			continue
		}
		if status.Code(err) != codes.ResourceExhausted {
			t.Fatalf("the subscription ended with %v", err)
		}
		break
	}
	next := connect()
	read2 := read(next, subscribe(next, "idle"))
	eventuallyWithin(t, 5*time.Second, "the group's next consumer to get every event", func() bool { return read2.Load() >= total })
}

func eventuallyWithin(t *testing.T, limit time.Duration, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(limit); !cond(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

func allStacks() string {
	buf := make([]byte, 4<<20)
	return string(buf[:runtime.Stack(buf, true)])
}
