package delivery

import (
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

// ackOf acknowledges a delivery as its consumer does.
func ackOf(t *testing.T, d *Dispatcher, m *DeliveryMessage) {
	t.Helper()
	events := deliveryEvents(m)
	next := events[len(events)-1].GetOffset() + 1
	if _, _, _, err := d.ValidateAck(m.DeliveryID, "", next, true); err != nil {
		t.Fatalf("ack of %s: %v", m.DeliveryID, err)
	}
	if err := d.HandleAck(m.DeliveryID, true, next); err != nil {
		t.Fatal(err)
	}
}

// pacing returns a dispatcher whose deliveries time out after 200 ms and are
// not sent again within the test, and a consumer with n deliveries in hand.
func pacing(t *testing.T, n int64) (*Dispatcher, *Subscription, []*DeliveryMessage) {
	t.Helper()
	config := quickRetryConfig(time.Hour)
	config.DefaultAckTimeout = 200 * time.Millisecond
	d := NewDispatcher(config)
	t.Cleanup(d.Close)
	stream := newKeepingStream()
	sub := groupSub("s", 1000, stream)
	if err := d.Subscribe(sub); err != nil {
		t.Fatal(err)
	}
	for offset := range n {
		if err := d.DispatchBatch([]*types.Event{makeTestEvent(0, offset, "m")}); err != nil {
			t.Fatal(err)
		}
	}
	settle(t, d)
	return d, sub, received(stream)
}

// The time a delivery waits behind others that the consumer gets through is
// not held against it.
func TestAckTimeoutRunsFromADeliverysTurn(t *testing.T) {
	d, _, deliveries := pacing(t, 6)
	for _, m := range deliveries { // 600 ms, three times the timeout
		time.Sleep(100 * time.Millisecond)
		if n := d.waitingForRetry(); n != 0 {
			t.Fatalf("%d deliveries timed out while they waited for their turn", n)
		}
		ackOf(t, d, m)
	}
	if d.getInFlight() != 0 {
		t.Errorf("%d in flight after all were acknowledged", d.getInFlight())
	}
}

// One that the consumer has passed over times out as if it were alone, and so
// do all of a consumer that hangs.
func TestAckTimeoutOfWhatIsNotHandled(t *testing.T) {
	d, _, deliveries := pacing(t, 6)
	start := time.Now()
	for _, m := range deliveries[1:4] {
		time.Sleep(50 * time.Millisecond)
		ackOf(t, d, m)
	}
	eventually(t, "the first delivery to time out", func() bool { return d.waitingForRetry() == 1 })
	if took := time.Since(start); took > 330*time.Millisecond {
		t.Errorf("the delivery that was passed over timed out after %v", took)
	}
	if !d.isPending("g", 0) || d.waitingRetry(deliveries[0].DeliveryID) == nil {
		t.Error("another delivery has timed out")
	}
	// The other two had their turn after 150 ms, and it does not come again.
	eventually(t, "the rest to time out", func() bool { return d.waitingForRetry() == 3 })
	if took := time.Since(start); took < 300*time.Millisecond || took > 600*time.Millisecond {
		t.Errorf("the others timed out after %v", took)
	}
}

func TestDeliverySizeFollowsTheConsumer(t *testing.T) {
	const timeout = 40 * time.Second // a delivery is to take 10 s
	active := func(events int) *ActiveDelivery {
		return &ActiveDelivery{Attempt: 1, sentAt: time.Now(), Delivery: &DeliveryMessage{Batch: make([]*types.Event, events)}}
	}
	s := newSender()
	if s.eventLimit() != firstDeliveryEvents {
		t.Fatalf("starts with %d", s.eventLimit())
	}
	answer := func(events int, took time.Duration) {
		a := active(events)
		s.noteAnswered(a, a.sentAt.Add(took), timeout)
	}
	for range 10 {
		answer(s.eventLimit(), time.Millisecond)
	}
	if s.eventLimit() != maxDeliveryEvents {
		t.Errorf("a fast consumer gets %d", s.eventLimit())
	}
	answer(100, 50*time.Second)
	if s.eventLimit() != 20 {
		t.Errorf("one that takes 0.5 s for an event gets %d", s.eventLimit())
	}
	answer(1, time.Minute)
	if s.eventLimit() != 1 {
		t.Errorf("one that takes a minute for an event gets %d", s.eventLimit())
	}
	answer(1, time.Millisecond)
	answer(2, time.Millisecond)
	if s.eventLimit() != 4 {
		t.Errorf("one that recovers gets %d", s.eventLimit())
	}
	s.limit.Store(100)
	s.noteTimedOut(active(60))
	if s.eventLimit() != 30 {
		t.Errorf("after 60 events timed out: %d", s.eventLimit())
	}
	late := active(60)
	late.Attempt = 2
	s.noteAnswered(late, late.sentAt, timeout)
	if s.eventLimit() != 30 {
		t.Errorf("after an ack that can be of an earlier attempt: %d", s.eventLimit())
	}
}
