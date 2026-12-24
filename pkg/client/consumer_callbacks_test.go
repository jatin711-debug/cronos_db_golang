package client

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type subscribeStream = grpc.BidiStreamingServer[types.SubscribeRequest, types.Delivery]

// subscribeNode answers subscriptions with subscribe, which gets the stream
// after the request was read, and keeps the ack stream open.
func subscribeNode(subscribe func(stream subscribeStream) error) *auditFuncEventServer {
	return &auditFuncEventServer{
		subscribeFn: func(stream subscribeStream) error {
			if _, err := stream.Recv(); err != nil {
				return err
			}
			return subscribe(stream)
		},
		ackFn: func(stream grpc.BidiStreamingServer[types.AckRequest, types.AckResponse]) error {
			<-stream.Context().Done()
			return stream.Context().Err()
		},
	}
}

func silent(stream subscribeStream) error {
	<-stream.Context().Done()
	return stream.Context().Err()
}

// gatedPartitions answers GetPartition with get.
type gatedPartitions struct {
	testPartitionServer
	get func(context.Context) error
}

func (s *gatedPartitions) GetPartition(ctx context.Context, _ *types.GetPartitionRequest) (*types.PartitionInfo, error) {
	return &types.PartitionInfo{}, s.get(ctx)
}

// callbackLog records the callbacks of a consumer in the order of their calls.
type callbackLog struct {
	mu    sync.Mutex
	calls []string
	last  Assignment
	added chan string
}

func (l *callbackLog) add(name string) {
	l.mu.Lock()
	l.calls = append(l.calls, name)
	l.mu.Unlock()
	select {
	case l.added <- name:
	default:
	}
}

func (l *callbackLog) all() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.calls)
}

// next waits for the next callback.
func (l *callbackLog) next(t *testing.T) string {
	t.Helper()
	select {
	case name := <-l.added:
		return name
	case <-time.After(20 * time.Second):
		t.Fatalf("no further callback after %v", l.all())
		return ""
	}
}

func (l *callbackLog) assignment() Assignment {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.last
}

// consumerWithCallbacks returns a consumer of the nodes that logs its
// callbacks. settle is how long it waits before it asks whether a node that has
// said nothing is alive.
func consumerWithCallbacks(t *testing.T, partition int32, settle time.Duration, addresses ...string) (*Consumer, *callbackLog) {
	t.Helper()
	cl, err := Dial(context.Background(), DefaultConfig(addresses...))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cl.Close() })
	cl.pool.AwaitBootstrap(context.Background(), 10*time.Second)

	log := &callbackLog{added: make(chan string, 100)}
	record := func(name string) func(context.Context, Assignment) {
		return func(_ context.Context, a Assignment) {
			log.mu.Lock()
			log.last = a
			log.mu.Unlock()
			log.add(name)
		}
	}
	consumerCfg := DefaultConsumerConfig("orders", "g")
	consumerCfg.PartitionID = partition
	consumerCfg.OnJoin, consumerCfg.OnLeave = record("join"), record("leave")
	consumerCfg.OnAssigned, consumerCfg.OnRevoked = record("assigned"), record("revoked")
	consumerCfg.OnReconnect = func(_ context.Context, _ int, err error) { log.add("reconnect: " + status.Code(err).String()) }
	consumer, err := NewConsumer(cl, consumerCfg, func(context.Context, Delivery) error {
		log.add("handler")
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	consumer.acceptSettleTime = settle
	return consumer, log
}

// start runs fn until stop is called, which waits for it to return.
func start(fn func(context.Context) error) (stop func()) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = fn(ctx)
	}()
	return func() {
		cancel()
		<-done
	}
}

// A node that does not lead the partition refuses the subscription. The caller
// hears of joining and of its assignment only from the node that accepts it.
func TestConsumer_CallbacksSkipANodeThatRefuses(t *testing.T) {
	refusing := startTestEventServer(t, subscribeNode(func(subscribeStream) error { return errNotLeader }), &testPartitionServer{})
	leading := startTestEventServer(t, subscribeNode(func(stream subscribeStream) error {
		if err := stream.SendHeader(metadata.MD{}); err != nil {
			return err
		}
		return silent(stream)
	}), &testPartitionServer{})
	consumer, log := consumerWithCallbacks(t, 0, time.Hour, refusing, leading)
	stop := start(consumer.Run)
	for log.next(t) != "assigned" {
	}
	if got := log.assignment().NodeAddress; got != leading {
		t.Errorf("assigned by %s, want %s", got, leading)
	}
	stop()
	want := []string{"reconnect: " + codes.FailedPrecondition.String(), "join", "assigned", "revoked", "leave"}
	if got := log.all(); !slices.Equal(got, want) {
		t.Errorf("callbacks %v, want %v", got, want)
	}
}

// A server without a header for the subscriptions it accepts says nothing until
// it has something to deliver. The caller does not have to wait for that.
func TestConsumer_CallbacksDoNotWaitForADelivery(t *testing.T) {
	for _, test := range []struct {
		name   string
		answer error
	}{
		{"node with the partition service", nil},
		{"node without it", status.Error(codes.Unimplemented, "unknown service")},
		{"node that refuses the caller", status.Error(codes.PermissionDenied, "not allowed")},
	} {
		t.Run(test.name, func(t *testing.T) {
			addr := startTestEventServer(t, subscribeNode(silent), &gatedPartitions{get: func(context.Context) error { return test.answer }})
			consumer, log := consumerWithCallbacks(t, 0, time.Millisecond, addr)
			defer start(consumer.Run)()
			if first, second := log.next(t), log.next(t); first != "join" || second != "assigned" {
				t.Fatalf("callbacks %s and %s, want join and assigned", first, second)
			}
		})
	}
}

// A frozen node does not refuse a subscription either. It has accepted one only
// once it answers again.
func TestConsumer_CallbacksWaitForAFrozenNode(t *testing.T) {
	asked := make(chan struct{})
	thaw := make(chan struct{})
	addr := startTestEventServer(t, subscribeNode(silent), &gatedPartitions{get: func(context.Context) error {
		select {
		case <-thaw:
			return nil
		case asked <- struct{}{}:
			// What the client sees when RequestTimeout is over.
			return status.Error(codes.DeadlineExceeded, "context deadline exceeded")
		}
	}})
	consumer, log := consumerWithCallbacks(t, 0, time.Millisecond, addr)
	defer start(consumer.Run)()
	for range 3 {
		select {
		case <-asked:
		case <-time.After(20 * time.Second):
			t.Fatalf("the node is not asked whether it is alive, callbacks %v", log.all())
		}
	}
	if got := log.all(); len(got) != 0 {
		t.Fatalf("callbacks %v of a node that has answered nothing", got)
	}
	close(thaw)
	if got := log.next(t); got != "join" {
		t.Fatalf("callback %s after the node answered, want join", got)
	}
}

// A delivery proves that the server accepted the subscription. The caller hears
// of the assignment before it gets the delivery.
func TestConsumer_CallbacksComeBeforeTheFirstDelivery(t *testing.T) {
	handled := make(chan struct{})
	addr := startTestEventServer(t, subscribeNode(func(stream subscribeStream) error {
		if err := stream.Send(&types.Delivery{DeliveryId: "d", Event: &types.Event{Topic: "orders"}}); err != nil {
			return err
		}
		<-handled
		return nil
	}), &testPartitionServer{})
	consumer, log := consumerWithCallbacks(t, 0, time.Hour, addr)
	stop := start(func(ctx context.Context) error { return consumer.consumeFromNode(ctx, addr) })
	for log.next(t) != "handler" {
	}
	close(handled)
	for log.next(t) != "leave" {
	}
	stop()
	if got, want := log.all(), []string{"join", "assigned", "handler", "revoked", "leave"}; !slices.Equal(got, want) {
		t.Errorf("callbacks %v, want %v", got, want)
	}
}

// With PartitionID -1 and no known partitions the server chooses the partition,
// which the client learns from the first delivery. Until then there is no
// assignment that could be revoked.
func TestConsumer_CallbacksOfAServerAssignedPartition(t *testing.T) {
	for _, delivers := range []bool{true, false} {
		joined := make(chan struct{})
		addr := startTestEventServer(t, subscribeNode(func(stream subscribeStream) error {
			if err := stream.SendHeader(metadata.MD{}); err != nil {
				return err
			}
			<-joined
			if !delivers {
				return nil
			}
			if err := stream.Send(&types.Delivery{DeliveryId: "d", Event: &types.Event{Topic: "orders", PartitionId: 3}}); err != nil {
				return err
			}
			return silent(stream)
		}), &testPartitionServer{})
		consumer, log := consumerWithCallbacks(t, -1, time.Hour, addr)
		stop := start(func(ctx context.Context) error { return consumer.consumeFromNode(ctx, addr) })
		if got := log.next(t); got != "join" {
			t.Fatalf("callback %s after the server accepted, want join", got)
		}
		close(joined)
		want := []string{"join", "leave"}
		if delivers {
			want = []string{"join", "assigned", "handler", "revoked", "leave"}
			for log.next(t) != "handler" {
			}
			if got := log.assignment().PartitionID; got != 3 {
				t.Errorf("assigned partition %d, want 3", got)
			}
		} else {
			for log.next(t) != "leave" {
			}
		}
		stop()
		if got := log.all(); !slices.Equal(got, want) {
			t.Errorf("callbacks %v, want %v", got, want)
		}
	}
}

// OnHeartbeat says that a subscription is alive, so it starts when one is.
func TestConsumer_HeartbeatsStartWithTheSubscription(t *testing.T) {
	accept := make(chan struct{})
	addr := startTestEventServer(t, subscribeNode(func(stream subscribeStream) error {
		<-accept
		if err := stream.SendHeader(metadata.MD{}); err != nil {
			return err
		}
		return silent(stream)
	}), &testPartitionServer{})
	consumer, log := consumerWithCallbacks(t, 0, time.Hour, addr)
	consumer.cfg.HeartbeatInterval = time.Millisecond
	consumer.cfg.OnHeartbeat = func(context.Context, Assignment) { log.add("heartbeat") }
	defer start(consumer.Run)()
	time.AfterFunc(20*time.Millisecond, func() { close(accept) })
	if got := log.next(t); got != "join" {
		t.Fatalf("callback %s first, want join", got)
	}
	for log.next(t) != "heartbeat" {
	}
}
