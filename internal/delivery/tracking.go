package delivery

import (
	"fmt"
	"log"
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
// registered on its shard, and returns nil if it is not. Preserving
// creditsConsumed from the caller avoids re-inflating credits that
// ReleaseAckedCredits already returned. size is the room the delivery has
// taken in the subscription's sender.
func (d *Dispatcher) trackDeliveryIfSubscribed(delivery *DeliveryMessage, sub *Subscription, creditsConsumed int32, size int64) *ActiveDelivery {
	if sub == nil {
		return nil
	}
	active := &ActiveDelivery{
		Delivery:        delivery,
		Subscription:    sub,
		Attempt:         delivery.Attempt,
		CreatedTS:       time.Now().UnixMilli(),
		CreditsConsumed: creditsConsumed,
		size:            size,
	}
	shard := d.getShard(sub.ID)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	if shard.subscriptions[sub.ID] != sub {
		return nil
	}
	shard.activeDeliveries[delivery.DeliveryID] = active
	return active
}

// awaitAck starts the ack deadline of a delivery that its stream has taken,
// unless it has been acknowledged already.
//
// The deadline used to start before the send. A delivery that waited for a
// consumer that was not reading then timed out without having left the node,
// and after enough of that its events were dead-lettered.
func (d *Dispatcher) awaitAck(active *ActiveDelivery) {
	shard := d.getShard(active.Subscription.ID)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	id := active.Delivery.DeliveryID
	if shard.activeDeliveries[id] != active {
		return
	}
	active.sentAt = time.Now()
	active.AckDeadline = active.Subscription.out.deadline(active, d.config.DefaultAckTimeout)
	shard.expiry.add(id, active.AckDeadline.UnixNano())
}

// onItsWay reports whether a delivery is still to be sent or acknowledged.
func (d *Dispatcher) onItsWay(active *ActiveDelivery) bool {
	shard := d.getShard(active.Subscription.ID)
	shard.mu.RLock()
	defer shard.mu.RUnlock()
	return shard.activeDeliveries[active.Delivery.DeliveryID] == active
}

// takeBack removes a delivery that is on its way from the deliveries in
// flight. It reports false when an ack, a timeout or the end of the
// subscription has taken it already.
func (d *Dispatcher) takeBack(active *ActiveDelivery) bool {
	shard := d.getShard(active.Subscription.ID)
	shard.mu.Lock()
	id := active.Delivery.DeliveryID
	held := shard.activeDeliveries[id] == active
	if held {
		delete(shard.activeDeliveries, id)
		shard.expiry.remove(id)
	}
	shard.mu.Unlock()
	if held {
		if err := d.decInFlight(1); err != nil {
			log.Printf("[DISPATCHER] in-flight underflow: %v", err)
		}
	}
	return held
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
	if active.Delivery.redelivered() {
		d.redeliver.putBack(active.Delivery.deadLetter)
		return
	}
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
