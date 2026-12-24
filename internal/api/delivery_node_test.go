package api

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/internal/partition"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// deliveryNode is a standalone node with one partition, served over gRPC.
type deliveryNode struct {
	t       *testing.T
	ctx     context.Context
	pm      *partition.PartitionManager
	p       *partition.Partition
	admin   *AdminServiceHandler
	address string
}

func newDeliveryNode(t *testing.T, change func(*types.Config)) *deliveryNode {
	t.Helper()
	cfg := &types.Config{DataDir: t.TempDir(), PartitionCount: 1, FsyncMode: "periodic", FlushIntervalMS: 10, TickMS: 10, WheelSize: 64, DedupTTLHours: 1, BloomCapacity: 10000, DefaultAckTimeout: 10 * time.Second, MaxRetries: 2, RetryBackoff: 10 * time.Millisecond,
		// Tests refuse many deliveries in a row, and go on with the same consumer.
		CircuitBreakerFailureThreshold: 0.5, CircuitBreakerMinAttempts: 1000}
	if change != nil {
		change(cfg)
	}
	n := &deliveryNode{t: t, pm: partition.NewPartitionManager("node", cfg)}
	t.Cleanup(func() { n.pm.Close() })
	if err := n.pm.CreatePartition(0, "orders"); err != nil {
		t.Fatal(err)
	}
	if err := n.pm.StartPartition(0); err != nil {
		t.Fatal(err)
	}
	if err := n.pm.PromoteToLeader(0, 1); err != nil {
		t.Fatal(err)
	}
	n.p, _ = n.pm.GetInternalPartition(0)
	scfg := DefaultConfig()
	scfg.Address = "127.0.0.1:0"
	scfg.SLORecorder = nil
	srv, err := NewGRPCServer(scfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { srv.Stop() })
	srv.RegisterServices(NewEventServiceHandler(n.pm, n.p.DedupStore, n.p.ConsumerGroup), nil, NewPartitionServiceHandler(n.pm, nil, "node"), nil)
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	n.address = srv.listener.Addr().String()
	n.admin = NewAdminServiceHandler(n.pm, nil, nil, "node", cfg.DataDir, nil, nil)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)
	n.ctx = ctx
	return n
}

func (n *deliveryNode) client() types.EventServiceClient {
	n.t.Helper()
	conn, err := grpc.NewClient(n.address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		n.t.Fatal(err)
	}
	n.t.Cleanup(func() { conn.Close() })
	return types.NewEventServiceClient(conn)
}

func (n *deliveryNode) publish(ids ...string) {
	n.t.Helper()
	for _, id := range ids {
		resp, err := n.client().Publish(n.ctx, &types.PublishRequest{Event: &types.Event{MessageId: id, Topic: "orders", ScheduleTs: time.Now().UnixMilli(), Payload: []byte("payload of " + id)}})
		if err != nil || !resp.GetSuccess() {
			n.t.Fatalf("publish %s: %v %v", id, resp, err)
		}
	}
}

// consumer is a subscription whose deliveries a test answers one by one.
type testConsumer struct {
	n          *deliveryNode
	cancel     context.CancelFunc
	deliveries chan *types.Delivery
	acks       grpc.BidiStreamingClient[types.AckRequest, types.AckResponse]
}

func (n *deliveryNode) consume(group, id string) *testConsumer {
	n.t.Helper()
	return n.consumeWithin(group, id, 100)
}

// consumeWithin subscribes with a credit window of that many events.
func (n *deliveryNode) consumeWithin(group, id string, window int32) *testConsumer {
	n.t.Helper()
	client := n.client()
	ctx, cancel := context.WithCancel(n.ctx)
	n.t.Cleanup(cancel)
	stream, err := client.Subscribe(ctx)
	if err != nil {
		n.t.Fatal(err)
	}
	if err := stream.Send(&types.SubscribeRequest{ConsumerGroup: group, Topic: "orders", PartitionId: 0, StartOffset: -1, SubscriptionId: id, MaxBufferSize: window}); err != nil {
		n.t.Fatal(err)
	}
	acks, err := client.Ack(ctx)
	if err != nil {
		n.t.Fatal(err)
	}
	c := &testConsumer{n: n, cancel: cancel, deliveries: make(chan *types.Delivery, 10000), acks: acks}
	go func() {
		for {
			d, err := stream.Recv()
			if err != nil {
				return
			}
			c.deliveries <- d
		}
	}()
	return c
}

// next returns the next delivery and the message IDs in it.
func (c *testConsumer) next() (*types.Delivery, []string) {
	c.n.t.Helper()
	select {
	case d := <-c.deliveries:
		var ids []string
		for _, e := range eventsOf(d) {
			ids = append(ids, e.GetMessageId())
		}
		return d, ids
	case <-time.After(15 * time.Second):
		c.n.t.Fatal("no delivery")
		return nil, nil
	}
}

func (c *testConsumer) nothing(within time.Duration) {
	c.n.t.Helper()
	select {
	case d := <-c.deliveries:
		c.n.t.Fatalf("a delivery that should not have come: %v", d)
	case <-time.After(within):
	}
}

func eventsOf(d *types.Delivery) []*types.Event {
	if d.GetEvent() != nil {
		return []*types.Event{d.GetEvent()}
	}
	return d.GetBatch()
}

func (c *testConsumer) answer(d *types.Delivery, success bool) error {
	c.n.t.Helper()
	events := eventsOf(d)
	if err := c.acks.Send(&types.AckRequest{DeliveryId: d.GetDeliveryId(), Success: success, NextOffset: events[len(events)-1].GetOffset() + 1}); err != nil {
		c.n.t.Fatal(err)
	}
	resp, err := c.acks.Recv()
	if err != nil {
		c.n.t.Fatal(err)
	}
	if !resp.GetSuccess() {
		return fmt.Errorf("%s", resp.GetError())
	}
	return nil
}

// A delivery ID is made of the group, the partition and the subscription, with
// colons between them. The group's name may have colons as well. What followed
// its first one was taken for the partition, so such a group could not
// acknowledge anything: all it consumed became dead letters.
func TestNamesWithColonsCanBeAcknowledged(t *testing.T) {
	n := newDeliveryNode(t, nil)
	for _, name := range [][2]string{{"team:billing", "worker"}, {"team:7:billing", "worker"}, {"plain", "pod:3:worker"}, {"0:0", "0:0"}} {
		group, subscription := name[0], name[1]
		c := n.consume(group, subscription)
		n.publish("for " + group)
		for {
			d, ids := c.next()
			if err := c.answer(d, true); err != nil {
				t.Errorf("group %q, subscription %q: %v", group, subscription, err)
				break
			}
			if ids[len(ids)-1] == "for "+group {
				break
			}
		}
		c.cancel()
	}
	if n.p.DLQ.Count() != 0 {
		t.Error("events were dead-lettered")
	}
}

// A subscription that is accepted says so at once, whether there is something
// to deliver or not, and one that is refused does not.
func TestAcceptedSubscriptionSaysSo(t *testing.T) {
	n := newDeliveryNode(t, nil)
	for topic, accepted := range map[string]bool{"orders": true, "": false} {
		ctx, cancel := context.WithTimeout(n.ctx, 5*time.Second)
		stream, err := n.client().Subscribe(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := stream.Send(&types.SubscribeRequest{ConsumerGroup: "g", Topic: topic, SubscriptionId: "s", StartOffset: -1}); err != nil {
			t.Fatal(err)
		}
		if header, err := stream.Header(); ctx.Err() != nil || (err == nil && header != nil) != accepted {
			t.Errorf("topic %q: header %v, %v; the context: %v", topic, header, err, ctx.Err())
		}
		cancel()
	}
}
