package delivery

import (
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

// redelivering returns a dispatcher, whose loop delivers dead letters, and its
// queue with a dead letter of group g at each of the offsets.
func redelivering(t *testing.T, config *Config, offsets ...int64) (*Dispatcher, *DeadLetterQueue) {
	t.Helper()
	dlq, err := NewDeadLetterQueue(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	d := NewDispatcherWithDLQ(config, dlq)
	t.Cleanup(func() {
		d.Close()
		_ = dlq.Close()
	})
	for _, offset := range offsets {
		if err := dlq.AddDelivery(DLQEntry{DeliveryID: fmt.Sprintf("s-batch-%d-1", offset), ConsumerGroup: "g", Subscriber: "s"}, testEvents(offset, offset)); err != nil {
			t.Fatal(err)
		}
	}
	// The log has nothing more for the group.
	d.IsCompleted = func(string, int64) bool { return true }
	d.EventEligible = func(*types.Event) bool { return false }
	return d, dlq
}

func retryAll(d *Dispatcher, dlq *DeadLetterQueue) {
	for _, e := range dlq.Get() {
		d.RedeliverDeadLetter(e)
	}
}

func groupSub(id string, credits int32, stream Stream) *Subscription {
	return &Subscription{ID: id, ConsumerGroup: "g", Partition: &types.Partition{ID: 0}, Stream: stream, MaxCredits: credits}
}

// keepingStream keeps the deliveries it takes.
type keepingStream struct {
	*breakingStream
	mu    sync.Mutex
	taken []*DeliveryMessage
}

func newKeepingStream() *keepingStream {
	return &keepingStream{breakingStream: &breakingStream{mockStream: newMockStream()}}
}

func (s *keepingStream) Send(msg *DeliveryMessage) error {
	if err := s.breakingStream.Send(msg); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.taken = append(s.taken, msg)
	return nil
}

func received(s *keepingStream) []*DeliveryMessage {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.taken)
}

func TestRedelivery_OnePerCreditInOrder(t *testing.T) {
	d, dlq := redelivering(t, DefaultConfig(), 1, 2, 3, 4)
	stream := newKeepingStream()
	sub := groupSub("s", 2, stream)
	if err := d.Subscribe(sub); err != nil {
		t.Fatal(err)
	}
	retryAll(d, dlq)
	for next := int64(1); next <= 4; next++ {
		want := int(min(next+1, 4)) // what is with the consumer, and what it has acknowledged
		eventually(t, "the deliveries that the credits allow", func() bool { return len(received(stream)) == want })
		m := received(stream)[next-1]
		if m.Event.GetOffset() != next || m.Attempt != 1 {
			t.Fatalf("delivery %d is of offset %d, attempt %d", next, m.Event.GetOffset(), m.Attempt)
		}
		if _, _, _, err := d.ValidateAck(m.DeliveryID, "", next+1, true); err != nil {
			t.Fatal(err)
		}
		if err := d.HandleAck(m.DeliveryID, true, next+1); err != nil {
			t.Fatal(err)
		}
	}
	if dlq.Count() != 0 || atomic.LoadInt32(&sub.Credits) != 2 || d.getInFlight() != 0 || d.Delivering(4) {
		t.Errorf("after all: %d dead letters, %d credits, %d in flight", dlq.Count(), sub.Credits, d.getInFlight())
	}
}

// A stream that fails says nothing about the dead letter: the next consumer
// gets it.
func TestRedelivery_StreamFails(t *testing.T) {
	d, dlq := redelivering(t, DefaultConfig(), 7)
	broken := newKeepingStream()
	broken.broken.Store(true)
	if err := d.Subscribe(groupSub("broken", 5, broken)); err != nil {
		t.Fatal(err)
	}
	retryAll(d, dlq)
	time.Sleep(200 * time.Millisecond)
	if err := d.Unsubscribe("broken"); err != nil {
		t.Fatal(err)
	}
	if e := dlq.Get()[0]; !d.Redelivering(e) || d.Delivering(7) {
		t.Fatalf("after the stream failed: retrying %v, on its way %v", d.Redelivering(e), d.Delivering(7))
	}
	stream := newKeepingStream()
	if err := d.Subscribe(groupSub("s", 5, stream)); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the other consumer to get it", func() bool { return len(received(stream)) == 1 })
}

// Its consumer leaves between two attempts.
func TestRedelivery_ConsumerLeavesBetweenAttempts(t *testing.T) {
	d, dlq := redelivering(t, quickRetryConfig(time.Hour), 7)
	first := newKeepingStream()
	if err := d.Subscribe(groupSub("first", 5, first)); err != nil {
		t.Fatal(err)
	}
	retryAll(d, dlq)
	eventually(t, "the attempt to time out", func() bool {
		d.retryMu.Lock()
		defer d.retryMu.Unlock()
		return d.retryHeap.Len() == 1
	})
	if err := d.Unsubscribe("first"); err != nil {
		t.Fatal(err)
	}
	second := newKeepingStream()
	if err := d.Subscribe(groupSub("second", 5, second)); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the other consumer to get it", func() bool { return len(received(second)) == 1 })
}

// It is not acknowledged in time, as often as a delivery is repeated. It stays
// as the one dead letter it was, and nothing is recorded for the group.
func TestRedelivery_TimesOutForGood(t *testing.T) {
	d, dlq := redelivering(t, quickRetryConfig(time.Millisecond), 7)
	d.OnDeadLettered = func(string, []*types.Event) { t.Error("recorded as a new dead letter") }
	before := dlq.Get()[0]
	stream := newKeepingStream()
	sub := groupSub("s", 5, stream)
	if err := d.Subscribe(sub); err != nil {
		t.Fatal(err)
	}
	retryAll(d, dlq)
	eventually(t, "the last attempt to end", func() bool { return len(received(stream)) == 3 && !d.Redelivering(before) })
	if after := dlq.Get(); len(after) != 1 || after[0].ID() != before.ID() {
		t.Errorf("the queue has %d dead letters", len(after))
	}
	if atomic.LoadInt32(&sub.Credits) != 5 || d.Delivering(7) {
		t.Errorf("%d credits are left, on its way: %v", sub.Credits, d.Delivering(7))
	}
	// It can be asked for again.
	retryAll(d, dlq)
	eventually(t, "another attempt", func() bool { return len(received(stream)) > 3 })
}

func TestRedelivery_DeletedWhileItWaits(t *testing.T) {
	d, dlq := redelivering(t, DefaultConfig(), 1, 2)
	retryAll(d, dlq)
	first := dlq.Get()[0]
	if _, err := dlq.Delete([]string{first.ID()}); err != nil {
		t.Fatal(err)
	}
	stream := newKeepingStream()
	if err := d.Subscribe(groupSub("s", 5, stream)); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the other one", func() bool { return len(received(stream)) == 1 })
	if offset := received(stream)[0].Event.GetOffset(); offset != 2 || d.Redelivering(first) {
		t.Errorf("delivered offset %d; the deleted one is retried: %v", offset, d.Redelivering(first))
	}
}

// Only the consumers of its group that subscribe to its topic get it.
func TestRedelivery_GoesToItsGroupAndTopic(t *testing.T) {
	d, dlq := redelivering(t, DefaultConfig(), 1)
	topic := dlq.Get()[0].Event.GetTopic()
	wrongTopic, wrongGroup, right := newKeepingStream(), newKeepingStream(), newKeepingStream()
	a, b, c := groupSub("a", 5, wrongTopic), groupSub("b", 5, wrongGroup), groupSub("c", 5, right)
	a.Topic, b.ConsumerGroup, c.Topic = topic+"-other", "other", topic
	for _, sub := range []*Subscription{a, b, c} {
		if err := d.Subscribe(sub); err != nil {
			t.Fatal(err)
		}
	}
	retryAll(d, dlq)
	eventually(t, "its consumer to get it", func() bool { return len(received(right)) == 1 })
	time.Sleep(150 * time.Millisecond)
	if n := len(received(wrongTopic)) + len(received(wrongGroup)) + len(received(right)); n != 1 {
		t.Errorf("%d deliveries", n)
	}
}

func TestRedelivery_IsBounded(t *testing.T) {
	var r redeliveries
	e := &DLQEntry{ConsumerGroup: "g", Event: &types.Event{Topic: "t"}}
	for i := range maxRedeliveries {
		e.Event.Offset = int64(i)
		if added, full := r.add(e); !added || full {
			t.Fatalf("number %d: added %v, full %v", i, added, full)
		}
	}
	e.Event.Offset++
	if added, full := r.add(e); added || !full {
		t.Errorf("one too many: added %v, full %v", added, full)
	}
	e.Event.Offset = 0
	if added, full := r.add(e); added || full {
		t.Errorf("one that is there: added %v, full %v", added, full)
	}
}

func TestDeadLetterGroupOfEarlierReleases(t *testing.T) {
	for _, tc := range []struct{ subscriber, want string }{{"billing:3:worker", "billing"}, {"team:7:x:3:w:3:y", "team:7:x"}, {"unknown", "unknown"}} {
		if got := (&DLQEntry{Subscriber: tc.subscriber, PartitionID: 3}).Group(); got != tc.want {
			t.Errorf("%q: group %q, want %q", tc.subscriber, got, tc.want)
		}
	}
}
