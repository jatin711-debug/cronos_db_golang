package delivery

import (
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

type ackOnSendStream struct {
	*mockStream
	onSend func(*DeliveryMessage) error
}

func (s *ackOnSendStream) Send(msg *DeliveryMessage) error {
	return s.onSend(msg)
}

// D1: Retry paths must track active delivery BEFORE writing on the wire so an
// immediate ACK from a fast consumer is never rejected as "unknown delivery".
func TestAudit_RetryTracksBeforeSend(t *testing.T) {
	cfg := DefaultConfig()
	cfg.DefaultAckTimeout = 20 * time.Millisecond
	cfg.RetryBackoff = 10 * time.Millisecond
	cfg.MaxRetries = 3
	d := NewDispatcher(cfg)
	defer d.Close()

	var attempt atomic.Int32
	var retryAckErr atomic.Value
	retryAcked := make(chan struct{}, 1)

	stream := &ackOnSendStream{
		onSend: func(msg *DeliveryMessage) error {
			n := attempt.Add(1)
			if n == 2 {
				// Fast consumer ACKs synchronously inside Send on the retry!
				_, _, _, err := d.ValidateAck(msg.DeliveryID, "", 1, true)
				if err != nil {
					retryAckErr.Store(err)
				} else {
					_ = d.HandleAck(msg.DeliveryID, true, 1)
				}
				select {
				case retryAcked <- struct{}{}:
				default:
				}
			}
			return nil
		},
	}

	sub := makeTestSubscription("sub-fast-ack", 0, newMockStream())
	sub.Stream = stream
	if err := d.Subscribe(sub); err != nil {
		t.Fatal(err)
	}
	if err := d.DispatchBatch(testEvents(0, 0)); err != nil {
		t.Fatal(err)
	}

	select {
	case <-retryAcked:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for retry")
	}
	if v := retryAckErr.Load(); v != nil {
		t.Fatalf("ValidateAck rejected fast consumer ACK on retry: %v", v)
	}
}

// D2: Retrying a delivery whose credits were already returned by ReleaseAckedCredits
// must preserve CreditsConsumed == 0 so credits are not double-returned on completion.
func TestAudit_RetryAfterReleaseAckedCreditsDoesNotInflateCredits(t *testing.T) {
	cfg := DefaultConfig()
	cfg.DefaultAckTimeout = 25 * time.Millisecond
	cfg.RetryBackoff = 10 * time.Millisecond
	cfg.MaxRetries = 3
	d := NewDispatcher(cfg)
	defer d.Close()

	retried := make(chan string, 1)
	stream := &ackOnSendStream{
		onSend: func(msg *DeliveryMessage) error {
			if msg.Attempt == 2 {
				retried <- msg.DeliveryID
			}
			return nil
		},
	}

	sub := makeTestSubscription("sub-credits", 0, newMockStream())
	sub.Stream = stream
	sub.MaxCredits = 4
	if err := d.Subscribe(sub); err != nil {
		t.Fatal(err)
	}

	// Dispatch batch of 2 events (Credits: 4 -> 2).
	if err := d.DispatchBatch(testEvents(0, 1)); err != nil {
		t.Fatal(err)
	}
	settle(t, d)
	deliveryID := makeDeliveryIDBatch(sub.ID, 0, 2)

	// Simulate ACK received -> ReleaseAckedCredits returns 2 credits (Credits: 2 -> 4),
	// then durable commit fails so HandleAck is not called.
	d.ReleaseAckedCredits(deliveryID)
	if got := atomic.LoadInt32(&sub.Credits); got != 4 {
		t.Fatalf("expected 4 credits after ReleaseAckedCredits, got %d", got)
	}

	// Dispatch 2 more events while first delivery times out (Credits: 4 -> 2).
	if err := d.DispatchBatch(testEvents(2, 3)); err != nil {
		t.Fatal(err)
	}
	if got := atomic.LoadInt32(&sub.Credits); got != 2 {
		t.Fatalf("expected 2 credits while second batch in flight, got %d", got)
	}

	// Wait for first delivery to retry and then ACK it.
	select {
	case id := <-retried:
		if err := d.HandleAck(id, true, 2); err != nil {
			t.Fatalf("HandleAck on retry: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for retry")
	}

	// Second batch (2 events) is still in flight, so credits MUST still be 2 (not inflated to 4).
	if got := atomic.LoadInt32(&sub.Credits); got != 2 {
		t.Fatalf("credits inflated after retry completion: got %d, want 2", got)
	}
}

// D3: HandleAck NACK must NOT sleep synchronously for RetryBackoff on the caller goroutine.
func TestAudit_HandleAckNackIsNonBlocking(t *testing.T) {
	cfg := DefaultConfig()
	cfg.RetryBackoff = 5 * time.Second
	cfg.MaxRetries = 3
	d := NewDispatcher(cfg)
	defer d.Close()

	stream := newMockStream()
	sub := makeTestSubscription("sub-nack", 0, stream)
	if err := d.Subscribe(sub); err != nil {
		t.Fatal(err)
	}
	if err := d.DispatchBatch(testEvents(0, 0)); err != nil {
		t.Fatal(err)
	}
	settle(t, d)

	start := time.Now()
	if err := d.HandleAck(stream.lastMsg.DeliveryID, false, 0); err != nil {
		t.Fatalf("HandleAck NACK: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 200*time.Millisecond {
		t.Fatalf("HandleAck NACK blocked for %v (should enqueue non-blocking retry)", elapsed)
	}
	if depth := d.GetStats().RetryQueueDepth; depth != 1 {
		t.Fatalf("expected RetryQueueDepth=1 after NACK, got %d", depth)
	}
}

// D9 + D10: Worker Stop/Start/Stop does not panic, batchSize <= 0 defaults safely,
// and CircuitBreaker.IsOpen() does not mutate Open -> HalfOpen.
func TestAudit_WorkerRestartStopAndBreakerIsOpen(t *testing.T) {
	d := NewDispatcher(nil)
	defer d.Close()

	w := NewWorker(d, 0) // non-positive batchSize must default safely
	w.Start()
	w.AddReadyEvents([]*types.Event{{Offset: 0, Topic: "t", PartitionId: 0}})
	w.Stop()
	// Restart and stop again must not panic with close of closed channel.
	w.Start()
	w.Stop()

	cb := NewCircuitBreaker()
	cb.RecordFailure(0.5, 1, 10)
	if !cb.IsOpen() {
		t.Fatal("expected IsOpen() == true immediately after tripping")
	}
	time.Sleep(25 * time.Millisecond)
	if cb.IsOpen() {
		t.Fatal("expected IsOpen() == false after open duration elapsed")
	}
	if cb.State() != CircuitOpen {
		t.Fatalf("expected IsOpen() not to mutate state, got %v", cb.State())
	}

	// Ensure DLQ StartRetryWorker ignores non-positive interval and StopRetryWorker waits cleanly.
	dlq, err := NewDeadLetterQueue(t.TempDir(), 100)
	if err != nil {
		t.Fatal(err)
	}
	dlq.StartRetryWorker(0)
	dlq.StartRetryWorker(10 * time.Millisecond)
	if err := dlq.Close(); err != nil {
		t.Fatalf("dlq.Close: %v", err)
	}
	_ = errors.New("ok")
}
