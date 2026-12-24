package delivery

import (
	"fmt"
	"runtime"
	"sync/atomic"
	"testing"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

// Events from dispatch to acknowledgement, with streams that take a delivery
// at once and consumers that acknowledge it at once: the dispatcher's own
// work. Each group is dispatched every event.
func BenchmarkDispatchToAck(b *testing.B) {
	for _, groups := range []int{1, 4} {
		for _, batch := range []int{1, 100} {
			b.Run(fmt.Sprintf("groups=%d/batch=%d", groups, batch), func(b *testing.B) {
				d := NewDispatcher(nil)
				defer d.Close()
				const credits = 4096
				acked := make([]atomic.Int64, groups)
				slowest := func() int64 {
					least := acked[0].Load()
					for i := range acked {
						least = min(least, acked[i].Load())
					}
					return least
				}
				for i := range groups {
					sub := &Subscription{ID: fmt.Sprintf("sub-%d", i), ConsumerGroup: fmt.Sprintf("group-%d", i), Partition: &types.Partition{ID: 0}, MaxCredits: credits}
					sub.Stream = &ackingStream{mockStream: newMockStream(), ack: func(msg *DeliveryMessage) {
						events := deliveryEvents(msg)
						_ = d.HandleAck(msg.DeliveryID, true, events[len(events)-1].Offset+1)
						acked[i].Add(int64(len(events)))
					}}
					if err := d.Subscribe(sub); err != nil {
						b.Fatal(err)
					}
				}
				events := make([]*types.Event, batch)
				b.ReportAllocs()
				b.ResetTimer()
				sent := int64(0)
				for i := 0; i < b.N; i += batch {
					for j := range events {
						events[j] = &types.Event{Offset: int64(i + j), Topic: "orders"}
					}
					// Within the credits, so that nothing is held back.
					for sent+int64(batch)-slowest() > credits {
						runtime.Gosched()
					}
					if err := d.DispatchBatch(events); err != nil {
						b.Fatal(err)
					}
					sent += int64(batch)
				}
				for slowest() < sent {
					runtime.Gosched()
				}
			})
		}
	}
}

type ackingStream struct {
	*mockStream
	ack func(*DeliveryMessage)
}

func (s *ackingStream) Send(msg *DeliveryMessage) error {
	s.ack(msg)
	return nil
}
