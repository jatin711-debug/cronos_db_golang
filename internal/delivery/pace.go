package delivery

import "time"

// A consumer that is slow is not one that fails. It is sent as many events as
// its credits allow, and works through them one delivery after the other, or a
// few at a time. With more of them than it gets through within the ack timeout,
// those at the end of the line used to time out while they waited for their
// turn. They were sent again, to the end of the same line, which made it
// longer, and after the last attempt they were dead letters, although the
// consumer had handled them or was about to.
//
// Two things keep that from happening.
//
// The ack timeout of a delivery runs from when it was sent, or from the last
// acknowledgement if that was of one sent before it: its turn cannot have come
// earlier. A delivery that the consumer has passed over, or hangs on, times out
// as ever.
//
// A delivery is acknowledged as a whole, so it has no more events than the
// consumer has shown to get through in a fraction of the timeout. It starts
// with a few. Large ones only help a consumer that is fast, and that shows
// within a few acknowledgements.

const (
	// firstDeliveryEvents is how many events a delivery may have before the
	// consumer has acknowledged any.
	firstDeliveryEvents = 16
	// maxDeliveryEvents bounds one delivery's events.
	maxDeliveryEvents = 512
	// paceShare is the part of the ack timeout in which a delivery is to be
	// acknowledged, the time it waits for its turn included.
	paceShare = 4
)

// eventLimit is how many events the next delivery may have.
func (s *sender) eventLimit() int { return int(s.limit.Load()) }

// noteAnswered records that the consumer has acknowledged or refused a
// delivery. The caller holds the lock of the subscription's shard.
func (s *sender) noteAnswered(active *ActiveDelivery, now time.Time, timeout time.Duration) {
	s.answered, s.answeredAt = active.place.Load(), now
	if active.Attempt > 1 {
		return // which attempt it answers is not known, nor how long it took
	}
	limit := 2 * s.limit.Load()
	if !active.sentAt.IsZero() { // else the answer was faster than the note of the send
		if took := now.Sub(active.sentAt); took > 0 {
			fits := float64(len(deliveryEvents(active.Delivery))) * float64(timeout) / paceShare / float64(took)
			limit = int32(min(fits, float64(limit)))
		}
	}
	s.limit.Store(max(1, min(limit, maxDeliveryEvents)))
}

// noteTimedOut records that a delivery was not acknowledged in time. The caller
// holds the lock of the subscription's shard.
func (s *sender) noteTimedOut(active *ActiveDelivery) {
	s.limit.Store(max(1, min(s.limit.Load(), int32(len(deliveryEvents(active.Delivery))/2))))
}

// deadline returns when a delivery that has been sent times out, given what the
// consumer has answered since. The caller holds the lock of the subscription's
// shard.
func (s *sender) deadline(active *ActiveDelivery, timeout time.Duration) time.Time {
	from := active.sentAt
	if s.answered < active.place.Load() && s.answeredAt.After(from) {
		from = s.answeredAt
	}
	return from.Add(timeout)
}
