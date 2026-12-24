package partition

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/internal/delivery"
	"github.com/jatin711-debug/cronos_db_golang/internal/lifecycle"
	"github.com/jatin711-debug/cronos_db_golang/internal/storage"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// idleStream is the stream of a consumer that is connected and does not read.
type idleStream struct {
	entered chan struct{} // a send has begun
	ended   chan struct{}
}

func newIdleStream() *idleStream {
	return &idleStream{entered: make(chan struct{}, 16), ended: make(chan struct{})}
}

func (s *idleStream) Send(*delivery.DeliveryMessage) error {
	s.entered <- struct{}{}
	<-s.ended
	return errors.New("the stream has ended")
}
func (s *idleStream) Recv() (*delivery.Control, error) { return nil, nil }
func (s *idleStream) Context() context.Context         { return context.Background() }

func within(t *testing.T, what string, do func() error) {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- do() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("%s waits for a consumer that does not read", what)
	}
}

// The delivery gate used to be held while a delivery or a replayed event was
// written to its stream. A reader that did not read then held up compaction,
// every lifecycle command, and all deliveries behind those; in a cluster
// compaction and commands wait for the gate with the append lock taken, so
// publishes stopped as well.
func TestReaderThatDoesNotReadHoldsUpNoCompactionOrCommand(t *testing.T) {
	for _, reader := range []string{"subscription", "replay"} {
		t.Run(reader, func(t *testing.T) {
			pm, p := lifecyclePartition(t, lifecycleConfig(t))
			defer pm.Close()
			due := appendMaintenanceEvent(t, p, "due", "a", time.Now().Add(-time.Second), 32)
			future := appendMaintenanceEvent(t, p, "future", "a", time.Now().Add(time.Hour), 32)
			idle := newIdleStream()
			defer close(idle.ended)
			if reader == "subscription" {
				sub := &delivery.Subscription{ID: "g:0:idle", ConsumerGroup: "g", Topic: "a", Partition: &types.Partition{ID: 0}, MaxCredits: 10, Stream: idle}
				if err := p.Dispatcher.Subscribe(sub); err != nil {
					t.Fatal(err)
				}
				defer p.Dispatcher.Unsubscribe(sub.ID) // nothing is acknowledged here; closing would wait for it
				if err := p.Dispatcher.DispatchBatch([]*types.Event{due}); err != nil {
					t.Fatal(err)
				}
			} else {
				go func() { _ = p.WithActiveEvent(due, func(*types.Event) error { return idle.Send(nil) }) }()
			}
			<-idle.entered

			within(t, "compaction", func() error {
				_, err := p.PruneWAL(context.Background(), storage.PruneOptions{AllCompleted: true})
				return err
			})
			within(t, "canceling another event", func() error {
				_, err := p.MutateEvent(context.Background(), mutation(future, "cancel", 0), lifecycle.Cancel)
				return err
			})
			reading := &collectingStream{}
			defer p.Dispatcher.Unsubscribe("h:0:reader")
			within(t, "delivery to another consumer", func() error {
				sub := &delivery.Subscription{ID: "h:0:reader", ConsumerGroup: "h", Topic: "a", Partition: &types.Partition{ID: 0}, MaxCredits: 10, Stream: reading}
				if err := p.Dispatcher.Subscribe(sub); err != nil {
					return err
				}
				return p.Dispatcher.DispatchGroup("h", []*types.Event{due})
			})
			waitUntil(t, "the other consumer to be sent the event", func() bool { return len(reading.got()) == 1 })
		})
	}
}

// An event that has been dispatched is not canceled any more, even if the
// clock is set back to before it was due: its delivery may begin at any
// moment, and none may begin after a cancellation was acknowledged.
func TestDispatchedEventCannotBeCanceled(t *testing.T) {
	pm, p := lifecyclePartition(t, lifecycleConfig(t))
	defer pm.Close()
	idle := newIdleStream()
	sub := &delivery.Subscription{ID: "g:0:idle", ConsumerGroup: "g", Topic: "a", Partition: &types.Partition{ID: 0}, MaxCredits: 10, Stream: idle}
	if err := p.Dispatcher.Subscribe(sub); err != nil {
		t.Fatal(err)
	}
	first := appendMaintenanceEvent(t, p, "first", "a", time.Now().Add(-time.Second), 32)
	if err := p.Dispatcher.DispatchBatch([]*types.Event{first}); err != nil {
		t.Fatal(err)
	}
	<-idle.entered
	// Dispatched when it was due by the clock of that moment, and waiting for
	// its stream. By the clock of now it is due in an hour.
	event := appendMaintenanceEvent(t, p, "event", "a", time.Now().Add(time.Hour), 32)
	due := &types.Event{MessageId: event.MessageId, Topic: event.Topic, Payload: event.Payload, Offset: event.Offset, Term: event.Term, ScheduleTs: time.Now().Add(-time.Second).UnixMilli()}
	if err := p.Dispatcher.DispatchBatch([]*types.Event{due}); err != nil {
		t.Fatal(err)
	}
	if _, err := p.MutateEvent(context.Background(), mutation(event, "cancel", 0), lifecycle.Cancel); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("canceling an event that is being delivered: %v", err)
	}
	// Its consumer leaves without having taken it: it can be canceled again.
	close(idle.ended)
	if err := p.Dispatcher.Unsubscribe(sub.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := p.MutateEvent(context.Background(), mutation(event, "cancel", 0), lifecycle.Cancel); err != nil {
		t.Fatal(err)
	}
}

// Canceling an event waits for a replay reader that is being sent that event,
// but not for ever, and changes nothing when it gives up.
func TestCancelGivesUpOnAReplayReaderThatDoesNotRead(t *testing.T) {
	pm, p := lifecyclePartition(t, lifecycleConfig(t))
	defer pm.Close()
	event := appendMaintenanceEvent(t, p, "event", "a", time.Now().Add(time.Hour), 32)
	idle := newIdleStream()
	sent := make(chan error, 1)
	go func() { sent <- p.WithActiveEvent(event, func(*types.Event) error { return idle.Send(nil) }) }()
	<-idle.entered

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := p.MutateEvent(ctx, mutation(event, "cancel", 0), lifecycle.Cancel); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("cancel during the send: %v", err)
	}
	if p.Wal.GetLastOffset() != event.Offset || !p.ActiveEvent(event) {
		t.Fatal("a command that gave up changed the event")
	}
	close(idle.ended)
	<-sent
	if _, err := p.MutateEvent(context.Background(), mutation(event, "cancel", 0), lifecycle.Cancel); err != nil {
		t.Fatalf("cancel once the send is over: %v", err)
	}
}
