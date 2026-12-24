package delivery

import (
	"github.com/jatin711-debug/cronos_db_golang/internal/metrics"
	"log"
	"time"
)

func (d *Dispatcher) timeoutLoop() {
	defer d.wg.Done()

	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	stallCheck := min(time.Second, d.config.sendTimeout()/4)
	nextStallCheck := time.Now().Add(stallCheck)

	for {
		select {
		case <-ticker.C:
			now := time.Now()
			d.scanExpiredDeliveries(now)
			d.processRetries(now)
			d.redeliverDeadLetters()
			if !now.Before(nextStallCheck) {
				d.endStalled()
				nextStallCheck = now.Add(stallCheck)
			}
		case <-d.quit:
			return
		}
	}
}

func (d *Dispatcher) scanExpiredDeliveries(now time.Time) {
	nowNano := now.UnixNano()
	var toDLQ []*ActiveDelivery
	for _, shard := range d.shards {
		shard.mu.Lock()
		// Pop only the deliveries whose deadline has passed; the heap yields them
		// in deadline order and stops at the first entry still in the future.
		for {
			deliveryID, ok := shard.expiry.popExpired(nowNano)
			if !ok {
				break
			}
			active, exists := shard.activeDeliveries[deliveryID]
			if !exists {
				// Already acked/removed; the expiry entry was stale. (Removal on
				// ack normally prevents this, but stay defensive.)
				continue
			}
			out := active.Subscription.out
			if deadline := out.deadline(active, d.config.DefaultAckTimeout); deadline.After(now) {
				// The consumer has got through some of what is before it.
				active.AckDeadline = deadline
				shard.expiry.add(deliveryID, deadline.UnixNano())
				continue
			}
			out.noteTimedOut(active)
			delete(shard.activeDeliveries, deliveryID)
			if err := d.decInFlight(1); err != nil {
				log.Printf("[DISPATCHER] in-flight underflow: %v", err)
			}
			metrics.AddEventsTimedOut(partitionOf(active.Delivery))

			if active.Attempt < d.config.MaxRetries {
				// Non-blocking: push to retry heap instead of sleeping inline.
				// shard.mu -> retryMu respects the global lock order.
				backoff := time.Duration(active.Attempt) * d.config.RetryBackoff
				d.pushRetry(active, backoff)
			} else {
				toDLQ = append(toDLQ, active)
			}
		}
		shard.mu.Unlock()
	}

	// Perform DLQ fsyncs and external callbacks outside shard.mu.
	for _, active := range toDLQ {
		d.releaseCredits(active.Subscription, active.CreditsConsumed)
		d.sendToDLQ(active, "delivery timeout after max retries")
	}
}

// pushRetry queues a delivery to be sent again after backoff.
func (d *Dispatcher) pushRetry(active *ActiveDelivery, backoff time.Duration) {
	d.retryMu.Lock()
	d.retryHeap.PushEntry(NewRetryEntry(active, backoff))
	d.retryMu.Unlock()
}

// pushRetryIfSubscribed queues active for retry only if its subscription is
// still registered. Locking shard.mu before retryMu matches Unsubscribe's lock
// order so Unsubscribe cannot miss the entry.
func (d *Dispatcher) pushRetryIfSubscribed(active *ActiveDelivery, backoff time.Duration) bool {
	if active == nil || active.Subscription == nil {
		return false
	}
	shard := d.getShard(active.Subscription.ID)
	shard.mu.RLock()
	if shard.subscriptions[active.Subscription.ID] != active.Subscription {
		shard.mu.RUnlock()
		return false
	}
	d.retryMu.Lock()
	d.retryHeap.PushEntry(NewRetryEntry(active, backoff))
	d.retryMu.Unlock()
	shard.mu.RUnlock()
	return true
}

// waitingRetry returns the delivery with that ID if it has timed out, or was
// refused, and waits to be sent again.
func (d *Dispatcher) waitingRetry(deliveryID string) *ActiveDelivery {
	d.retryMu.Lock()
	defer d.retryMu.Unlock()
	return d.retryHeap.Find(deliveryID)
}

// takeRetry is waitingRetry for a delivery that is not to be sent again.
func (d *Dispatcher) takeRetry(deliveryID string) *ActiveDelivery {
	d.retryMu.Lock()
	defer d.retryMu.Unlock()
	return d.retryHeap.Take(deliveryID)
}

// handled reports whether the group has finished the events of a delivery whose
// last attempt has ended: its ack is recorded before HandleAck is called, and
// the attempt can end in between.
func (d *Dispatcher) handled(active *ActiveDelivery) bool {
	if d.IsCompleted == nil || active.Subscription == nil || active.Delivery.redelivered() {
		return false // a dead letter is complete for its group from the start
	}
	for _, event := range deliveryEvents(active.Delivery) {
		if !d.IsCompleted(active.Subscription.ConsumerGroup, event.GetOffset()) {
			return false
		}
	}
	return true
}

// processRetries dispatches any retry entries whose backoff has elapsed.
func (d *Dispatcher) processRetries(now time.Time) {
	d.retryMu.Lock()
	entries := d.retryHeap.Due(now.UnixMilli())
	d.retryMu.Unlock()
	if len(entries) == 0 {
		return
	}

	for _, entry := range entries {
		active := entry.active
		if active == nil || active.Subscription == nil {
			continue
		}
		if !d.subscribed(active.Subscription) {
			// Its consumer left between the timeout and now.
			d.giveBack(active)
			continue
		}
		if d.handled(active) {
			d.finish(active)
			continue
		}

		// Check circuit breaker before retrying
		if active.Subscription.circuitBreaker != nil && !active.Subscription.circuitBreaker.CanTry() {
			// Circuit still open — re-queue with a meaningful backoff (5s) to avoid busy-loop
			if !d.pushRetryIfSubscribed(active, 5*time.Second) {
				d.giveBack(active)
			}
			continue
		}

		if !active.Subscription.out.reserve(active.size) {
			// Its stream is behind already. This is no attempt.
			if !d.pushRetryIfSubscribed(active, time.Second) {
				d.giveBack(active)
			}
			continue
		}
		if !d.tryReserveInFlight(1) {
			// Re-queue with short backoff to try later
			active.Subscription.out.release(active.size)
			if !d.pushRetryIfSubscribed(active, time.Second) {
				d.giveBack(active)
			}
			continue
		}

		// Track before queueing the send so an immediate ACK from a fast
		// consumer always finds the delivery registered, and preserve the
		// existing CreditsConsumed so ReleaseAckedCredits is not double-counted.
		retried := d.trackDeliveryIfSubscribed(&DeliveryMessage{
			Event:      active.Delivery.Event,
			DeliveryID: active.Delivery.DeliveryID,
			Attempt:    active.Attempt + 1,
			AckTimeout: active.Delivery.AckTimeout,
			Batch:      active.Delivery.Batch,
			deadLetter: active.Delivery.deadLetter,
		}, active.Subscription, active.CreditsConsumed, active.size)
		if retried == nil {
			if err := d.decInFlight(1); err != nil {
				log.Printf("[DISPATCHER] in-flight underflow: %v", err)
			}
			d.giveBack(active)
			continue
		}
		d.queueSend(retried)
	}
}
