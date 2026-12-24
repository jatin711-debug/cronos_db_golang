package api

import (
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

// A consumer that works through its deliveries one after the other, and has
// more of them than it gets through within the ack timeout, is slow and not
// failing. Everything behind the first few timed out while it waited for its
// turn, was sent again to the end of the same line, which made that longer, and
// was dead-lettered although the consumer had handled it, or was about to.
func TestSlowConsumerGetsEachEventOnce(t *testing.T) {
	const events, window, each = 240, 120, 10 * time.Millisecond // a window takes 1.2 s
	n := newDeliveryNode(t, func(cfg *types.Config) {
		cfg.DefaultAckTimeout = 300 * time.Millisecond
		cfg.RetryBackoff = 50 * time.Millisecond
		cfg.MaxRetries = 3
		cfg.MaxDeliveryCredits = window
	})
	batch := make([]*types.Event, events)
	for i := range batch {
		batch[i] = &types.Event{MessageId: "m" + time.Duration(i).String(), Topic: "orders", ScheduleTs: time.Now().UnixMilli(), Payload: []byte("x")}
	}
	if resp, err := n.client().PublishBatch(n.ctx, &types.PublishBatchRequest{Events: batch}); err != nil || resp.GetPublishedCount() != events {
		t.Fatalf("publish: %v %v", resp, err)
	}
	c := n.consumeWithin("billing", "worker", window)
	handled := make(map[string]int)
	repeats, refused := 0, 0
	deadline := time.Now().Add(20 * time.Second)
	for len(handled) < events && time.Now().Before(deadline) {
		d, ids := c.next()
		for _, id := range ids {
			time.Sleep(each)
			if handled[id]++; handled[id] > 1 {
				repeats++
			}
		}
		if err := c.answer(d, true); err != nil {
			refused++
		}
	}
	t.Logf("%d events, %d handled again, %d acks refused, %d dead letters", len(handled), repeats, refused, n.p.DLQ.Count())
	if len(handled) != events || repeats != 0 || refused != 0 || n.p.DLQ.Count() != 0 {
		t.Error("the consumer was slow, and was treated as failing")
	}
}
