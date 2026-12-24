package delivery

import (
	"fmt"
	"github.com/jatin711-debug/cronos_db_golang/internal/metrics"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"log"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

func parseSubIDFromDeliveryID(deliveryID string) (string, error) {
	if deliveryID == "" {
		return "", fmt.Errorf("invalid delivery ID format")
	}

	// Batch format: "<subID>-batch-<offset>-<count>"
	if batchIdx := strings.LastIndex(deliveryID, "-batch-"); batchIdx != -1 {
		suffix := deliveryID[batchIdx+len("-batch-"):]
		sep := strings.LastIndexByte(suffix, '-')
		if sep <= 0 || sep == len(suffix)-1 {
			return "", fmt.Errorf("invalid delivery ID format")
		}
		if _, err := strconv.ParseInt(suffix[:sep], 10, 64); err != nil {
			return "", fmt.Errorf("invalid delivery ID format")
		}
		if _, err := strconv.ParseInt(suffix[sep+1:], 10, 64); err != nil {
			return "", fmt.Errorf("invalid delivery ID format")
		}
		subID := deliveryID[:batchIdx]
		if subID == "" {
			return "", fmt.Errorf("invalid delivery ID format")
		}
		return subID, nil
	}

	// Single format: "<subID>-<offset>"
	idx := strings.LastIndexByte(deliveryID, '-')
	if idx <= 0 || idx == len(deliveryID)-1 {
		return "", fmt.Errorf("invalid delivery ID format")
	}
	if _, err := strconv.ParseInt(deliveryID[idx+1:], 10, 64); err != nil {
		return "", fmt.Errorf("invalid delivery ID format")
	}
	return deliveryID[:idx], nil
}

// HandleAck processes a subscriber acknowledgment. Success releases credits and
// updates NextOffset; failure schedules a retry or sends the delivery to the DLQ.
func (d *Dispatcher) HandleAck(deliveryID string, success bool, nextOffset int64) error {
	subID, err := parseSubIDFromDeliveryID(deliveryID)
	if err != nil {
		return err
	}

	shard := d.getShard(subID)
	shard.mu.Lock()
	active, exists := shard.activeDeliveries[deliveryID]
	if exists {
		delete(shard.activeDeliveries, deliveryID)
		shard.expiry.remove(deliveryID)
	} else if success {
		// It timed out, and the consumer has handled it after all.
		active = d.takeRetry(deliveryID)
	}
	if active != nil {
		active.Subscription.out.noteAnswered(active, time.Now(), d.config.DefaultAckTimeout)
	}
	shard.mu.Unlock()
	if active == nil {
		return nil
	}

	if exists {
		if err := d.decInFlight(1); err != nil {
			log.Printf("[DISPATCHER] in-flight underflow: %v", err)
		}
	}
	ackedPartition, ackedEvents := partitionOf(active.Delivery)
	metrics.AddEventsAcknowledged(ackedPartition, ackedEvents, success)

	if success {
		atomic.StoreInt64(&active.Subscription.NextOffset, nextOffset)
		if active.Subscription.circuitBreaker != nil {
			active.Subscription.circuitBreaker.RecordSuccess()
		}
		if active.Delivery.redelivered() {
			d.redelivered(active)
		}
		d.finish(active)
		return nil
	}

	if active.Subscription.circuitBreaker != nil {
		active.Subscription.circuitBreaker.RecordFailure(
			d.config.CircuitBreakerFailureThreshold,
			d.config.CircuitBreakerMinAttempts,
			d.config.CircuitBreakerOpenDurationMs,
		)
	}

	if active.Attempt < d.config.MaxRetries {
		// Queue non-blocking retry via retryHeap so the ACK stream goroutine
		// never sleeps across backoff and Unsubscribe can reclaim pending work.
		backoff := time.Duration(active.Attempt) * d.config.RetryBackoff
		if !d.pushRetryIfSubscribed(active, backoff) {
			d.giveBack(active)
		}
		return nil
	}

	d.releaseCredits(active.Subscription, active.CreditsConsumed)
	d.sendToDLQ(active, "ack failure after max retries")
	return nil
}

// finish ends a delivery that its consumer has handled.
func (d *Dispatcher) finish(active *ActiveDelivery) {
	group := active.Subscription.ConsumerGroup
	d.releasePending(group, deliveryEvents(active.Delivery))
	d.releaseCredits(active.Subscription, active.CreditsConsumed)
	d.wakeRedrive(group)
	if !active.Delivery.redelivered() { // else it was counted as a dead letter
		d.notifyDeliveryComplete(active)
	}
}

func deliveryEvents(msg *DeliveryMessage) []*types.Event {
	if msg.Event != nil {
		return []*types.Event{msg.Event}
	}
	return msg.Batch
}

// notifyDeliveryComplete invokes the OnDeliveryComplete callback with the tenant ID.
func (d *Dispatcher) notifyDeliveryComplete(active *ActiveDelivery) {
	if d.OnDeliveryComplete == nil || active == nil || active.Delivery == nil {
		return
	}
	for _, event := range deliveryEvents(active.Delivery) {
		if id := event.Meta["tenant_id"]; id != "" {
			d.OnDeliveryComplete(id)
		}
	}
}

func (d *Dispatcher) sendToDLQ(active *ActiveDelivery, reason string) {
	if active == nil || active.Delivery == nil {
		return
	}
	events := deliveryEvents(active.Delivery)
	group, subscriber := "", ""
	if active.Subscription != nil {
		group, subscriber = active.Subscription.ConsumerGroup, active.Subscription.ID
	}
	// The events stay marked in flight until their disposition is recorded, so
	// a concurrent redrive cannot hand them out again in between.
	release := func(redeliver bool) {
		if active.Subscription == nil {
			return
		}
		d.releasePending(group, events)
		if redeliver {
			d.requestRedriveOf(group, events)
		} else {
			d.wakeRedrive(group) // the caller returned this delivery's credits
		}
	}
	if active.Delivery.redelivered() {
		d.redeliver.forget(active.Delivery.deadLetter)
		log.Printf("[DISPATCHER] A dead letter of group %s failed again and stays (offset %d): %s", group, events[0].GetOffset(), reason)
		release(false)
		return
	}
	if d.handled(active) {
		release(false)
		d.notifyDeliveryComplete(active)
		return
	}
	dlq := d.dlq.Load()
	if dlq == nil {
		log.Printf("[DISPATCHER] DLQ unavailable: %s", reason)
		release(false)
		return
	}
	if err := dlq.AddDelivery(DLQEntry{
		DeliveryID:    active.Delivery.DeliveryID,
		Attempts:      active.Attempt,
		LastError:     reason,
		Subscriber:    subscriber,
		ConsumerGroup: group,
	}, events); err != nil {
		// Not dead-lettered, so not final: leave it to be delivered again.
		log.Printf("[DISPATCHER] DLQ write failed: %v", err)
		release(true)
		return
	}
	if d.OnDeadLettered != nil && active.Subscription != nil {
		d.OnDeadLettered(group, events)
	}
	metrics.AddEventsDeadLettered(partitionOf(active.Delivery))
	release(false)
	d.notifyDeliveryComplete(active)
}
