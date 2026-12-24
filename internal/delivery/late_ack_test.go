package delivery

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

func (d *Dispatcher) waitingForRetry() int {
	d.retryMu.Lock()
	defer d.retryMu.Unlock()
	return d.retryHeap.Len()
}

// A consumer that has more in hand than it gets through within the ack timeout
// acknowledges late. While the delivery waited to be sent again its ack was
// refused, and an event that the consumer had handled was delivered again, and
// dead-lettered if that went on.
func TestLateAckOfADeliveryThatWaitsToBeSentAgain(t *testing.T) {
	d := NewDispatcher(quickRetryConfig(time.Hour))
	defer d.Close()
	finished := deadLetters(t, d)
	stream := newKeepingStream()
	sub := groupSub("s", 5, stream)
	sub.Subject = "owner"
	if err := d.Subscribe(sub); err != nil {
		t.Fatal(err)
	}
	if err := d.DispatchBatch(testEvents(3, 5)); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the delivery to time out", func() bool { return d.waitingForRetry() == 1 })
	id := received(stream)[0].DeliveryID

	if _, _, _, err := d.ValidateAck(id, "somebody else", 6, true); err == nil {
		t.Error("the ack of another subject was accepted")
	}
	if _, _, _, err := d.ValidateAck(id, "owner", 5, true); err == nil {
		t.Error("an ack of a part was accepted")
	}
	group, _, events, err := d.ValidateAck(id, "owner", 6, true)
	if err != nil || group != "g" || len(events) != 3 {
		t.Fatalf("a late ack: group %q, %d events, %v", group, len(events), err)
	}
	// A late refusal is about an attempt that has been counted already.
	if err := d.HandleAck(id, false, 6); err != nil || d.waitingForRetry() != 1 {
		t.Fatalf("a late refusal: %v, %d wait", err, d.waitingForRetry())
	}
	if err := d.HandleAck(id, true, 6); err != nil {
		t.Fatal(err)
	}
	if d.waitingForRetry() != 0 || d.Delivering(4) || d.getInFlight() != 0 || atomic.LoadInt32(&sub.Credits) != 5 {
		t.Errorf("after the ack: %d wait, on its way %v, %d in flight, %d credits", d.waitingForRetry(), d.Delivering(4), d.getInFlight(), sub.Credits)
	}
	if finished.Load() != 0 || len(received(stream)) != 1 {
		t.Errorf("%d dead letters, %d deliveries", finished.Load(), len(received(stream)))
	}
}

// An ack is recorded before the dispatcher hears of it. An attempt that ends in
// between is not repeated, and the last one makes no dead letter.
func TestHandledDeliveryIsNeitherRepeatedNorDeadLettered(t *testing.T) {
	for name, retries := range map[string]int32{"repeated": 3, "dead-lettered": 1} {
		t.Run(name, func(t *testing.T) {
			config := quickRetryConfig(time.Millisecond)
			config.MaxRetries = retries
			d := NewDispatcher(config)
			defer d.Close()
			finished := deadLetters(t, d)
			var completed atomic.Bool
			d.IsCompleted = func(string, int64) bool { return completed.Load() }
			stream := newKeepingStream()
			sub := groupSub("s", 5, stream)
			if err := d.Subscribe(sub); err != nil {
				t.Fatal(err)
			}
			if err := d.DispatchBatch([]*types.Event{makeTestEvent(0, 1, "m")}); err != nil {
				t.Fatal(err)
			}
			settle(t, d)
			completed.Store(true)
			eventually(t, "the delivery to end", func() bool { return !d.Delivering(1) })
			if finished.Load() != 0 || len(received(stream)) != 1 || atomic.LoadInt32(&sub.Credits) != 5 {
				t.Errorf("%d dead letters, %d deliveries, %d credits", finished.Load(), len(received(stream)), sub.Credits)
			}
		})
	}
}
