package delivery

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

// idleStream is the stream of a consumer that is connected and does not read:
// after the sends it is given, the next one waits until the test ends it.
type idleStream struct {
	taken atomic.Int64 // messages the consumer has taken
	room  chan struct{}
	ended chan struct{}
	end   func()

	waiting atomic.Int32
}

func newIdleStream(room int) *idleStream {
	s := &idleStream{room: make(chan struct{}, 1024), ended: make(chan struct{})}
	s.end = sync.OnceFunc(func() { close(s.ended) })
	for range room {
		s.room <- struct{}{}
	}
	return s
}

func (s *idleStream) Send(*DeliveryMessage) error {
	s.waiting.Add(1)
	defer s.waiting.Add(-1)
	select {
	case <-s.room:
		s.taken.Add(1)
		return nil
	case <-s.ended:
		return errors.New("the stream has ended")
	}
}
func (s *idleStream) Recv() (*Control, error) { return nil, nil }

func (s *idleStream) subscription(id, group string) *Subscription {
	sub := makeTestSubscription(id, 0, newMockStream())
	sub.ConsumerGroup, sub.Stream, sub.MaxCredits = group, streamOf(s), 1000
	return sub
}

// streamOf gives a stream the methods its tests have no use for.
func streamOf(s interface{ Send(*DeliveryMessage) error }) Stream {
	return &sendingStream{mockStream: newMockStream(), send: s.Send}
}

type sendingStream struct {
	*mockStream
	send func(*DeliveryMessage) error
}

func (s *sendingStream) Send(msg *DeliveryMessage) error { return s.send(msg) }

// One consumer that is connected and does not read used to stop the
// partition's worker: no other group was sent anything until it read again.
func TestConsumerThatDoesNotReadHoldsUpNoOtherGroup(t *testing.T) {
	d := NewDispatcher(nil)
	defer d.Close()
	worker := NewWorker(d, 10)
	worker.Start()
	defer worker.Stop()

	idle := newIdleStream(0)
	defer idle.end()
	if err := d.Subscribe(idle.subscription("idle", "not-reading")); err != nil {
		t.Fatal(err)
	}
	reading := newMockStream()
	sub := makeTestSubscription("reader", 0, reading)
	sub.MaxCredits = 1000
	if err := d.Subscribe(sub); err != nil {
		t.Fatal(err)
	}

	for offset := int64(0); offset < 100; offset += 10 {
		worker.AddReadyEvents(testEvents(offset, offset+9))
		time.Sleep(2 * time.Millisecond)
	}
	eventually(t, "the group that reads to be sent every event", func() bool {
		d.pendingMu.Lock()
		defer d.pendingMu.Unlock()
		return len(d.pending[sub.ConsumerGroup]) == 100
	})
	settleSub(t, sub)
	if reading.SendCount() == 0 {
		t.Fatal("the group that reads was sent nothing")
	}
	if idle.taken.Load() != 0 || idle.waiting.Load() != 1 {
		t.Fatalf("setup: the other stream took %d messages, %d sends wait", idle.taken.Load(), idle.waiting.Load())
	}
}

// settleSub waits until a subscription's deliveries are with its stream.
func settleSub(t *testing.T, sub *Subscription) {
	t.Helper()
	eventually(t, "a subscription's deliveries to be sent", func() bool {
		sub.out.mu.Lock()
		defer sub.out.mu.Unlock()
		return !sub.out.running
	})
}

// Sending a delivery again waited in the loop that ends overdue deliveries.
// With one consumer not reading, no delivery of the partition timed out or was
// sent again any more.
func TestConsumerThatDoesNotReadHoldsUpNoTimeouts(t *testing.T) {
	d := NewDispatcher(quickRetryConfig(time.Millisecond))
	defer d.Close()
	idle := newIdleStream(1) // takes the first delivery, and never the repeat
	defer idle.end()
	if err := d.Subscribe(idle.subscription("idle", "not-reading")); err != nil {
		t.Fatal(err)
	}
	if err := d.DispatchGroup("not-reading", testEvents(0, 0)); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the repeat to wait for the consumer", func() bool { return idle.taken.Load() == 1 && idle.waiting.Load() == 1 })

	reading := newMockStream()
	sub := makeTestSubscription("reader", 0, reading)
	if err := d.Subscribe(sub); err != nil {
		t.Fatal(err)
	}
	if err := d.DispatchGroup(sub.ConsumerGroup, testEvents(1, 1)); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the unacknowledged delivery to be sent again", func() bool { return reading.SendCount() >= 2 })
}

// A stream that takes nothing for the send timeout loses its subscription, and
// what was dispatched to it goes back to its group: none of it counts as
// attempted, however long it waited.
func TestSubscriptionThatTakesNothingIsEnded(t *testing.T) {
	config := quickRetryConfig(time.Millisecond) // deliveries time out after 30 ms
	config.SendTimeout = 400 * time.Millisecond
	d := NewDispatcher(config)
	defer d.Close()
	finished := deadLetters(t, d)

	idle := newIdleStream(0)
	defer idle.end()
	sub := idle.subscription("idle", "group")
	if err := d.Subscribe(sub); err != nil {
		t.Fatal(err)
	}
	cursor := d.RegisterRedrive("group")
	defer d.UnregisterRedrive(cursor)
	for offset := int64(0); offset < 30; offset += 10 {
		if err := d.DispatchBatch(testEvents(offset, offset+9)); err != nil {
			t.Fatal(err)
		}
	}
	start := time.Now()
	select {
	case <-sub.Ended():
	case <-time.After(5 * time.Second):
		t.Fatal("the subscription was not ended")
	}
	if took := time.Since(start); took < config.SendTimeout/2 {
		t.Fatalf("ended after %v, with a send timeout of %v", took, config.SendTimeout)
	}
	if !errors.Is(sub.EndReason(), ErrStreamStalled) {
		t.Fatalf("reason: %v", sub.EndReason())
	}
	if stats := d.GetStats(); stats.ActiveDeliveries != 3 || stats.RetryQueueDepth != 0 {
		t.Fatalf("deliveries that were never sent have timed out: %+v", stats)
	}
	// Its owner is told, and unsubscribes it. The send still waits then.
	if err := d.Unsubscribe(sub.ID); err != nil {
		t.Fatal(err)
	}
	if low, high, ok := takeSpan(cursor); !ok || low != 0 || high != 29 {
		t.Fatalf("redrive request = [%d, %d] ok=%v, want [0, 29]", low, high, ok)
	}
	if d.Delivering(0) || d.Delivering(29) || d.getInFlight() != 0 {
		t.Fatal("events are still marked as on their way to a subscription that has ended")
	}
	if finished.Load() != 0 {
		t.Fatal("events were dead-lettered that no consumer was sent")
	}

	// Another member of the group takes them, and the end of the old stream
	// changes nothing for it.
	reading := newMockStream()
	next := makeTestSubscription("reader", 0, reading)
	next.ConsumerGroup = "group"
	if err := d.Subscribe(next); err != nil {
		t.Fatal(err)
	}
	if dispatched, blocked := d.RedriveGroup("group", testEvents(0, 29)); dispatched != 30 || blocked {
		t.Fatalf("redrive: dispatched=%d blocked=%v, want 30 and not blocked", dispatched, blocked)
	}
	settle(t, d)
	inFlight := d.getInFlight()
	idle.end()
	eventually(t, "the send of the ended subscription to return", func() bool { return idle.waiting.Load() == 0 })
	if !d.Delivering(0) || !d.Delivering(29) || d.getInFlight() != inFlight {
		t.Fatal("the end of the old stream took back a delivery of the new one")
	}
}

// A subscription has one sender, and its deliveries go out in the order they
// were dispatched, repeats and first deliveries together.
func TestDeliveriesOfASubscriptionKeepTheirOrder(t *testing.T) {
	d := NewDispatcher(nil)
	defer d.Close()
	var sending atomic.Int32
	var offsets []int64 // written by the one sender
	stream := streamOf(sendFunc(func(msg *DeliveryMessage) error {
		if sending.Add(1) != 1 {
			t.Error("two sends on one stream at a time")
		}
		defer sending.Add(-1)
		for _, event := range deliveryEvents(msg) {
			offsets = append(offsets, event.Offset)
		}
		return nil
	}))
	sub := makeTestSubscription("sub", 0, newMockStream())
	sub.Stream, sub.MaxCredits = stream, 50000
	if err := d.Subscribe(sub); err != nil {
		t.Fatal(err)
	}
	const events = 5000
	var next atomic.Int64
	var order sync.Mutex // dispatches from several goroutines, one after the other
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for {
				order.Lock()
				from := next.Add(7) - 7
				if from >= events {
					order.Unlock()
					return
				}
				if err := d.DispatchBatch(testEvents(from, from+6)); err != nil {
					t.Error(err)
				}
				order.Unlock()
			}
		})
	}
	wg.Wait()
	settle(t, d)
	if len(offsets) < events {
		t.Fatalf("%d events sent, want at least %d", len(offsets), events)
	}
	for i, offset := range offsets {
		if offset != int64(i) {
			t.Fatalf("event %d sent has offset %d", i, offset)
		}
	}
}

type sendFunc func(*DeliveryMessage) error

func (f sendFunc) Send(msg *DeliveryMessage) error { return f(msg) }

// What waits for a stream is bounded in bytes, whatever the consumer's
// credits. The rest stays in the log and is offered again once there is room.
func TestUnsentDeliveriesAreBoundedInBytes(t *testing.T) {
	d := NewDispatcher(nil)
	defer d.Close()
	idle := newIdleStream(0)
	defer idle.end()
	sub := idle.subscription("idle", "group")
	if err := d.Subscribe(sub); err != nil {
		t.Fatal(err)
	}
	cursor := d.RegisterRedrive("group")
	defer d.UnregisterRedrive(cursor)

	large := func(from, to int64) []*types.Event {
		events := testEvents(from, to)
		for _, event := range events {
			event.Payload = make([]byte, 1<<20)
		}
		return events
	}
	for offset := int64(0); offset < 40; offset++ {
		if err := d.DispatchBatch(large(offset, offset)); err != nil {
			t.Fatal(err)
		}
	}
	if unsent := sub.out.unsent.Load(); unsent > maxUnsentBytes || unsent < maxUnsentBytes/2 {
		t.Fatalf("%d bytes wait for the stream, with a bound of %d", unsent, maxUnsentBytes)
	}
	held := atomic.LoadInt32(&sub.MaxCredits) - atomic.LoadInt32(&sub.Credits)
	if held != 7 {
		t.Fatalf("%d credits taken, want one for each of the 7 events that fit", held)
	}
	if low, high, ok := takeSpan(cursor); !ok || low != 7 || high != 39 {
		t.Fatalf("redrive request = [%d, %d] ok=%v, want [7, 39]", low, high, ok)
	}
	if dispatched, blocked := d.RedriveGroup("group", large(7, 7)); dispatched != 0 || !blocked {
		t.Fatalf("redrive without room: dispatched=%d blocked=%v, want 0 and blocked", dispatched, blocked)
	}
	expectWake(t, cursor, true)
	expectWake(t, cursor, false)

	for range 7 {
		idle.room <- struct{}{}
	}
	eventually(t, "the group to be told that there is room", func() bool {
		select {
		case <-cursor.Wake():
			return true
		default:
			return false
		}
	})
	settle(t, d)
	if unsent := sub.out.unsent.Load(); unsent != 0 {
		t.Fatalf("%d bytes still count as unsent", unsent)
	}
	// An event larger than the bound is sent alone, not held back for good.
	event := testEvents(50, 50)
	event[0].Payload = make([]byte, maxUnsentBytes+1)
	if dispatched, _ := d.RedriveGroup("group", event); dispatched != 1 {
		t.Fatal("an event larger than the bound was held back")
	}
}

// The ack deadline runs from when the stream has taken a delivery. It used to
// run while the delivery waited for the stream.
func TestAckDeadlineStartsWhenTheStreamTakesTheDelivery(t *testing.T) {
	config := quickRetryConfig(time.Millisecond)
	d := NewDispatcher(config)
	defer d.Close()
	finished := deadLetters(t, d)
	idle := newIdleStream(0)
	defer idle.end()
	sub := idle.subscription("idle", "group")
	if err := d.Subscribe(sub); err != nil {
		t.Fatal(err)
	}
	if err := d.DispatchBatch(testEvents(0, 0)); err != nil {
		t.Fatal(err)
	}
	time.Sleep(400 * time.Millisecond) // several ack timeouts
	shard := d.getShard(sub.ID)
	shard.mu.RLock()
	attempts := []int32{}
	for _, active := range shard.activeDeliveries {
		attempts = append(attempts, active.Attempt)
	}
	shard.mu.RUnlock()
	if len(attempts) != 1 || attempts[0] != 1 || finished.Load() != 0 {
		t.Fatalf("a delivery that no consumer has taken timed out: attempts in flight %v, dead-lettered %d", attempts, finished.Load())
	}
	idle.room <- struct{}{}
	// Once taken it is overdue after 30 ms, like any other.
	eventually(t, "the delivery to time out and be sent again", func() bool { return idle.taken.Load() == 1 && idle.waiting.Load() == 1 })
}

// Close returns although a consumer is not reading, ends its subscription,
// and leaves nobody using the partition's stores.
func TestCloseDoesNotWaitForAConsumerThatDoesNotRead(t *testing.T) {
	d := NewDispatcher(nil)
	var closed, usedAfterClose atomic.Bool
	d.EventEligible = func(*types.Event) bool {
		if closed.Load() {
			usedAfterClose.Store(true)
		}
		return true
	}
	idle := newIdleStream(0)
	defer idle.end()
	sub := idle.subscription("idle", "group")
	if err := d.Subscribe(sub); err != nil {
		t.Fatal(err)
	}
	for offset := int64(0); offset < 5; offset++ {
		if err := d.DispatchBatch(testEvents(offset, offset)); err != nil {
			t.Fatal(err)
		}
	}
	done := make(chan struct{})
	go func() { d.Close(); closed.Store(true); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Close waits for the consumer")
	}
	select {
	case <-sub.Ended():
	default:
		t.Fatal("the subscription was not ended")
	}
	if !errors.Is(sub.EndReason(), ErrDispatcherClosed) {
		t.Fatalf("reason: %v", sub.EndReason())
	}
	idle.end()
	eventually(t, "the sender to finish", func() bool {
		sub.out.mu.Lock()
		defer sub.out.mu.Unlock()
		return !sub.out.running
	})
	if usedAfterClose.Load() {
		t.Fatal("a sender looked at an event after Close")
	}
	if err := d.DispatchBatch(testEvents(9, 9)); err != nil || idle.waiting.Load() != 0 {
		t.Fatalf("dispatch after Close: %v", err)
	}
}

// A stream that refuses every message is tried again at intervals, not in a
// loop: its events go back to the group each time, which offers them at once.
func TestStreamThatRefusesMessagesIsNotTriedInALoop(t *testing.T) {
	config := DefaultConfig()
	config.CircuitBreakerMinAttempts = 1 << 30
	d := NewDispatcher(config)
	defer d.Close()
	var tries atomic.Int32
	sub := makeTestSubscription("sub", 0, newMockStream())
	sub.Stream = streamOf(sendFunc(func(*DeliveryMessage) error { tries.Add(1); return errors.New("message too large") }))
	if err := d.Subscribe(sub); err != nil {
		t.Fatal(err)
	}
	cursor := d.RegisterRedrive(sub.ConsumerGroup)
	defer d.UnregisterRedrive(cursor)
	for start := time.Now(); time.Since(start) < 600*time.Millisecond; {
		d.RedriveGroup(sub.ConsumerGroup, testEvents(0, 0))
		select {
		case <-cursor.Wake():
		case <-time.After(5 * time.Millisecond):
		}
	}
	if n := tries.Load(); n < 2 || n > 4 {
		t.Fatalf("a refused message was sent %d times in 600 ms", n)
	}
}
