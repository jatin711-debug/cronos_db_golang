package delivery

import (
	"fmt"
	"sync/atomic"
	"time"
)

// tryConsumeCredit decrements one credit for a subscription if available.
func (d *Dispatcher) tryConsumeCredit(sub *Subscription) bool {
	for {
		curr := atomic.LoadInt32(&sub.Credits)
		if curr <= 0 {
			return false
		}
		if atomic.CompareAndSwapInt32(&sub.Credits, curr, curr-1) {
			return true
		}
	}
}

// releaseCredits returns n credits to a subscription (capped at MaxCredits).
func (d *Dispatcher) releaseCredits(sub *Subscription, n int32) {
	if sub == nil || n <= 0 {
		return
	}

	for {
		curr := atomic.LoadInt32(&sub.Credits)
		next := curr + n
		if next > sub.MaxCredits {
			next = sub.MaxCredits
		}
		if atomic.CompareAndSwapInt32(&sub.Credits, curr, next) {
			return
		}
	}
}

// trackDeliveryIfSubscribed registers an active delivery only if sub is still
// registered on its shard. Preserving creditsConsumed from the caller avoids
// re-inflating credits that ReleaseAckedCredits already returned.
func (d *Dispatcher) trackDeliveryIfSubscribed(delivery *DeliveryMessage, sub *Subscription, creditsConsumed int32) bool {
	if sub == nil {
		return false
	}
	now := time.Now()
	ackDeadline := now.Add(d.config.DefaultAckTimeout)

	shard := d.getShard(sub.ID)
	shard.mu.Lock()
	if shard.subscriptions[sub.ID] != sub {
		shard.mu.Unlock()
		return false
	}
	shard.activeDeliveries[delivery.DeliveryID] = &ActiveDelivery{
		Delivery:        delivery,
		Subscription:    sub,
		Attempt:         delivery.Attempt,
		CreatedTS:       now.UnixMilli(),
		AckDeadline:     ackDeadline,
		CreditsConsumed: creditsConsumed,
	}
	// Index by deadline for O(k log n) expiry. A retry re-tracks the same
	// delivery id, which updates the existing deadline in place.
	shard.expiry.add(delivery.DeliveryID, ackDeadline.UnixNano())
	shard.mu.Unlock()
	return true
}

// giveBack returns a delivery that was not acknowledged to its consumer
// group: its events are no longer on their way to anybody, and the group's
// subscribers are asked to read them from the log again.
//
// It is for a delivery that cannot be sent to its consumer again, because the
// consumer has left or its stream has failed. Neither says anything against
// the events, so neither counts towards dead-lettering them.
func (d *Dispatcher) giveBack(active *ActiveDelivery) {
	events := deliveryEvents(active.Delivery)
	group := active.Subscription.ConsumerGroup
	d.releaseCredits(active.Subscription, active.CreditsConsumed)
	d.releasePending(group, events)
	d.requestRedriveOf(group, events)
}

// tryReserveInFlight atomically reserves capacity in the global in-flight budget.
func (d *Dispatcher) tryReserveInFlight(n int64) bool {
	for {
		current := d.inFlightCount.Load()
		if d.config.MaxInFlightEvents > 0 && current+n > d.config.MaxInFlightEvents {
			return false
		}
		if d.inFlightCount.CompareAndSwap(current, current+n) {
			return true
		}
	}
}

func (d *Dispatcher) decInFlight(n int64) error {
	for {
		current := d.inFlightCount.Load()
		next := current - n
		if next < 0 {
			return fmt.Errorf("in-flight underflow: attempted to decrement %d by %d", current, n)
		}
		if d.inFlightCount.CompareAndSwap(current, next) {
			return nil
		}
	}
}

func (d *Dispatcher) getInFlight() int64 {
	return d.inFlightCount.Load()
}
