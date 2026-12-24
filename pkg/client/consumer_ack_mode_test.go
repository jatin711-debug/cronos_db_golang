package client

import (
	"context"
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"google.golang.org/grpc"
)

// AutoAck decides who acknowledges as long as AckMode is empty, as it is in
// DefaultConsumerConfig. An explicit AckMode decides whatever AutoAck says,
// also for a configuration that was not made from the defaults.
func TestConsumer_AckModeAndAutoAck(t *testing.T) {
	defaults := func(change func(*ConsumerConfig)) ConsumerConfig {
		cfg := DefaultConsumerConfig("orders", "g")
		change(&cfg)
		return cfg
	}
	for _, test := range []struct {
		name string
		cfg  ConsumerConfig
		auto bool
	}{
		{"defaults", defaults(func(*ConsumerConfig) {}), true},
		{"defaults without AutoAck", defaults(func(c *ConsumerConfig) { c.AutoAck = false }), false},
		{"defaults with AckModeManual", defaults(func(c *ConsumerConfig) { c.AckMode = AckModeManual }), false},
		{"defaults with AckModeAuto", defaults(func(c *ConsumerConfig) { c.AckMode = AckModeAuto }), true},
		{"defaults without AutoAck and with AckModeAuto", defaults(func(c *ConsumerConfig) { c.AutoAck, c.AckMode = false, AckModeAuto }), true},
		{"literal with AckModeAuto", ConsumerConfig{Topic: "orders", ConsumerGroup: "g", AckMode: AckModeAuto}, true},
		{"literal with AutoAck", ConsumerConfig{Topic: "orders", ConsumerGroup: "g", AutoAck: true}, true},
		{"literal with neither", ConsumerConfig{Topic: "orders", ConsumerGroup: "g"}, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			acks := make(chan string, 2)
			addr := startTestEventServer(t, &auditFuncEventServer{
				subscribeFn: func(stream grpc.BidiStreamingServer[types.SubscribeRequest, types.Delivery]) error {
					for _, id := range []string{"first", "second"} {
						if err := stream.Send(&types.Delivery{DeliveryId: id, Event: &types.Event{Topic: "orders"}}); err != nil {
							return err
						}
					}
					<-stream.Context().Done()
					return stream.Context().Err()
				},
				ackFn: func(stream grpc.BidiStreamingServer[types.AckRequest, types.AckResponse]) error {
					for {
						ack, err := stream.Recv()
						if err != nil {
							return err
						}
						acks <- ack.GetDeliveryId()
						if err := stream.Send(&types.AckResponse{Success: true}); err != nil {
							return err
						}
					}
				},
			}, &testPartitionServer{})
			cl, err := Dial(context.Background(), DefaultConfig(addr))
			if err != nil {
				t.Fatal(err)
			}
			defer cl.Close()

			// The handler acknowledges the second delivery only. One worker
			// takes them in order, so the first acknowledgement the server
			// hears of tells whether returning from the handler sends one.
			consumer, err := NewConsumer(cl, test.cfg, func(ctx context.Context, d Delivery) error {
				if d.DeliveryID == "second" {
					return d.AckSuccess(ctx)
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan error, 1)
			go func() { done <- consumer.consumeFromNode(ctx, addr) }()
			defer func() {
				cancel()
				<-done
			}()

			want := "second"
			if test.auto {
				want = "first"
			}
			select {
			case got := <-acks:
				if got != want {
					t.Errorf("the first acknowledgement is of the %s delivery, want the %s", got, want)
				}
			case <-time.After(20 * time.Second):
				t.Fatal("no acknowledgement was sent")
			}
		})
	}
}

// A caller may check the configuration it is about to use.
func TestDefaultConsumerConfig_IsValid(t *testing.T) {
	if err := DefaultConsumerConfig("orders", "g").Validate(); err != nil {
		t.Fatal(err)
	}
}
