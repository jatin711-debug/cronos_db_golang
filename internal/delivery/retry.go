package delivery

import (
	"errors"
	"github.com/jatin711-debug/cronos_db_golang/internal/metrics"
	"log"
	"time"
)

func (d *Dispatcher) timeoutLoop() {
	defer d.wg.Done()

	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			now := time.Now()
			d.scanExpiredDeliveries(now)
			d.processRetries(now)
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

		// Check circuit breaker before retrying
		if active.Subscription.circuitBreaker != nil && !active.Subscription.circuitBreaker.CanTry() {
			// Circuit still open — re-queue with a meaningful backoff (5s) to avoid busy-loop
			if !d.pushRetryIfSubscribed(active, 5*time.Second) {
				d.giveBack(active)
			}
			continue
		}

		// Attempt redelivery without sleep
		retryDelivery := deliveryMessagePool.Get().(*DeliveryMessage)
		retryDelivery.Event = active.Delivery.Event
		retryDelivery.DeliveryID = active.Delivery.DeliveryID
		retryDelivery.Attempt = active.Attempt + 1
		retryDelivery.AckTimeout = active.Delivery.AckTimeout
		retryDelivery.Batch = active.Delivery.Batch

		if !d.tryReserveInFlight(1) {
			// Re-queue with short backoff to try later
			putDeliveryMessage(retryDelivery)
			if !d.pushRetryIfSubscribed(active, time.Second) {
				d.giveBack(active)
			}
			continue
		}

		// Track before writing to the stream so an immediate ACK from a fast
		// consumer always finds the delivery registered, and preserve the
		// existing CreditsConsumed so ReleaseAckedCredits is not double-counted.
		if !d.trackDeliveryIfSubscribed(retryDelivery, active.Subscription, active.CreditsConsumed) {
			if err := d.decInFlight(1); err != nil {
				log.Printf("[DISPATCHER] in-flight underflow: %v", err)
			}
			putDeliveryMessage(retryDelivery)
			d.giveBack(active)
			continue
		}

		if err := d.sendRetry(active.Subscription, retryDelivery); err != nil {
			shard := d.getShard(active.Subscription.ID)
			shard.mu.Lock()
			trackedActive, tracked := shard.activeDeliveries[retryDelivery.DeliveryID]
			if tracked {
				delete(shard.activeDeliveries, retryDelivery.DeliveryID)
				shard.expiry.remove(retryDelivery.DeliveryID)
			}
			shard.mu.Unlock()
			if !tracked {
				continue
			}
			if err := d.decInFlight(1); err != nil {
				log.Printf("[DISPATCHER] in-flight underflow: %v", err)
			}
			if active.Subscription.circuitBreaker != nil && !errors.Is(err, errEventIneligible) {
				active.Subscription.circuitBreaker.RecordFailure(
					d.config.CircuitBreakerFailureThreshold,
					d.config.CircuitBreakerMinAttempts,
					d.config.CircuitBreakerOpenDurationMs,
				)
			}
			// The stream failed, not the event: another subscriber of the
			// group takes it, or this one when it returns. Call giveBack before
			// returning retryDelivery to the pool (which zeroes its fields).
			d.giveBack(trackedActive)
			putDeliveryMessage(retryDelivery)
			continue
		}

		if active.Subscription.circuitBreaker != nil {
			active.Subscription.circuitBreaker.RecordSuccess()
		}
		countDelivered(retryDelivery, true)
	}
}

var errEventIneligible = errors.New("event is no longer eligible for delivery")

func (d *Dispatcher) sendRetry(sub *Subscription, message *DeliveryMessage) error {
	if d.LockEvents != nil {
		unlock := d.LockEvents()
		defer unlock()
	}
	if d.EventEligible != nil {
		for _, event := range deliveryEvents(message) {
			if !d.EventEligible(event) {
				return errEventIneligible
			}
		}
	}
	return sub.Stream.Send(message)
}
