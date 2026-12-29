package delivery

import (
	"fmt"
	"log"
	"sync/atomic"
)

// Subscribe registers a subscription, initializes credits and circuit breaker,
// and indexes it under its partition for O(1) dispatch lookups.
func (d *Dispatcher) Subscribe(sub *Subscription) error {
	return d.SubscribeWithInit(sub, nil)
}

// SubscribeWithInit prepares consumer state before exposing a subscription to
// dispatch. Duplicate IDs are rejected before initialize runs. The callback
// runs under the subscription shard's registration lock and must not call back
// into the dispatcher.
func (d *Dispatcher) SubscribeWithInit(sub *Subscription, initialize func() error) error {
	shard := d.getShard(sub.ID)
	shard.mu.Lock()
	defer shard.mu.Unlock()

	if _, exists := shard.subscriptions[sub.ID]; exists {
		return fmt.Errorf("subscription %s already exists", sub.ID)
	}
	if initialize != nil {
		if err := initialize(); err != nil {
			return err
		}
	}

	if sub.MaxCredits == 0 {
		sub.MaxCredits = d.config.MaxDeliveryCredits
	}
	atomic.StoreInt32(&sub.Credits, sub.MaxCredits)

	// Initialize circuit breaker if enabled
	if sub.circuitBreaker == nil {
		sub.circuitBreaker = NewCircuitBreaker()
	}

	sub.out = newSender()

	shard.subscriptions[sub.ID] = sub

	d.partitionsMu.Lock()
	d.partitionSubs[sub.Partition.ID] = append(d.partitionSubs[sub.Partition.ID], sub)
	d.partitionsMu.Unlock()

	return nil
}

// OpenSubscriptions returns how many subscriptions each group has open now.
func (d *Dispatcher) OpenSubscriptions() map[string]int {
	d.partitionsMu.RLock()
	defer d.partitionsMu.RUnlock()
	open := make(map[string]int)
	for _, subs := range d.partitionSubs {
		for _, sub := range subs {
			open[sub.ConsumerGroup]++
		}
	}
	return open
}

// WithoutConsumers calls fn unless a consumer of group is connected, which it
// reports instead. None can subscribe until fn returns.
func (d *Dispatcher) WithoutConsumers(group string, fn func() error) (connected bool, err error) {
	for _, shard := range d.shards {
		shard.mu.Lock()
		defer shard.mu.Unlock()
		for _, sub := range shard.subscriptions {
			if sub.ConsumerGroup == group {
				return true, nil
			}
		}
	}
	return false, fn()
}

// Unsubscribe removes a subscription and abandons its in-flight deliveries,
// those that wait for its stream included.
func (d *Dispatcher) Unsubscribe(subscriptionID string) error {
	shard := d.getShard(subscriptionID)
	shard.mu.Lock()
	defer shard.mu.Unlock()

	sub, exists := shard.subscriptions[subscriptionID]
	if !exists {
		return fmt.Errorf("subscription %s not found", subscriptionID)
	}

	partitionID := sub.Partition.ID
	sub.out.close(nil)

	var abandoned OffsetRanges
	abandon := func(message *DeliveryMessage) {
		events := deliveryEvents(message)
		d.releasePending(sub.ConsumerGroup, events)
		if message.redelivered() {
			d.redeliver.putBack(message.deadLetter)
			return
		}
		abandoned.AddEvents(events...)
	}
	for deliveryID, active := range shard.activeDeliveries {
		if active.Subscription != nil && active.Subscription.ID == subscriptionID {
			if err := d.decInFlight(1); err != nil {
				log.Printf("[DISPATCHER] in-flight underflow: %v", err)
			}
			abandon(active.Delivery)
			delete(shard.activeDeliveries, deliveryID)
			shard.expiry.remove(deliveryID)
		}
	}
	// So are the deliveries that timed out and wait to be sent to it again.
	// They are in flight no longer, but their events are still marked as on
	// their way to this subscriber.
	d.retryMu.Lock()
	waiting := d.retryHeap.Remove(func(active *ActiveDelivery) bool { return active.Subscription == sub })
	d.retryMu.Unlock()
	for _, entry := range waiting {
		abandon(entry.active.Delivery)
	}
	// Unacked work goes back to the group's remaining subscribers.
	d.RequestRedriveRanges(sub.ConsumerGroup, abandoned.Take())

	delete(shard.subscriptions, subscriptionID)

	d.partitionsMu.Lock()
	if subs := d.partitionSubs[partitionID]; subs != nil {
		newSubs := make([]*Subscription, 0, len(subs))
		for _, s := range subs {
			if s.ID != subscriptionID {
				newSubs = append(newSubs, s)
			}
		}
		if len(newSubs) == 0 {
			delete(d.partitionSubs, partitionID)
		} else {
			d.partitionSubs[partitionID] = newSubs
		}
	}
	groupStillActive := false
	for _, subs := range d.partitionSubs {
		for _, s := range subs {
			if s.ConsumerGroup == sub.ConsumerGroup {
				groupStillActive = true
				break
			}
		}
		if groupStillActive {
			break
		}
	}
	d.partitionsMu.Unlock()

	if !groupStillActive {
		d.groupCursorMu.Lock()
		delete(d.groupCursor, sub.ConsumerGroup)
		d.groupCursorMu.Unlock()
	}

	return nil
}

// snapshotGroupCursors returns a snapshot of the current cursor position for
// each group ID in groupIDs. The caller mutates the returned map locally
// (per-event increment) without any locking, then commits the final positions
// back via advanceGroupCursors.
func (d *Dispatcher) snapshotGroupCursors(groupIDs []string) map[string]int {
	d.groupCursorMu.Lock()
	defer d.groupCursorMu.Unlock()
	snapshot := make(map[string]int, len(groupIDs))
	for _, gid := range groupIDs {
		snapshot[gid] = d.groupCursor[gid]
	}
	return snapshot
}

// advanceGroupCursors commits the (locally incremented) cursor positions back
// into the persistent store. Called once per batch, not per event.
func (d *Dispatcher) advanceGroupCursors(snapshots map[string]int, numSubsByGroup map[string]int) {
	if len(snapshots) == 0 {
		return
	}
	d.groupCursorMu.Lock()
	defer d.groupCursorMu.Unlock()
	for gid, pos := range snapshots {
		if numSubs, ok := numSubsByGroup[gid]; ok && numSubs > 0 {
			d.groupCursor[gid] = pos % numSubs
		} else {
			d.groupCursor[gid] = pos
		}
	}
}

func groupSubscriptionsByConsumer(allSubs []*Subscription) map[string][]*Subscription {
	consumerGroupSubs := acquireGroupSubsMap()

	// Fast path: if all subs share the same consumer group, avoid appending.
	if len(allSubs) > 0 {
		firstGroup := allSubs[0].ConsumerGroup
		allSame := true
		for i := 1; i < len(allSubs); i++ {
			if allSubs[i].ConsumerGroup != firstGroup {
				allSame = false
				break
			}
		}
		if allSame {
			consumerGroupSubs[firstGroup] = allSubs
			return consumerGroupSubs
		}
	}

	for _, sub := range allSubs {
		consumerGroupSubs[sub.ConsumerGroup] = append(consumerGroupSubs[sub.ConsumerGroup], sub)
	}
	return consumerGroupSubs
}

// pickSubscriber returns the next subscriber that can take an event of the
// given size, with a credit and the room for it taken. Without one it returns
// nil, and whether room was all that was missing.
func (d *Dispatcher) pickSubscriber(groupSubs []*Subscription, startIdx int, size int64) (picked *Subscription, full bool) {
	for i := 0; i < len(groupSubs); i++ {
		idx := (startIdx + i) % len(groupSubs)
		candidate := groupSubs[idx]
		// Skip subscribers with open circuit breakers
		if candidate.circuitBreaker != nil && !candidate.circuitBreaker.CanTry() {
			continue
		}
		if !d.tryConsumeCredit(candidate) {
			continue
		}
		if candidate.out.reserve(size) {
			return candidate, false
		}
		d.releaseCredits(candidate, 1)
		full = true
	}
	return nil, full
}

// subscribed reports whether sub is still registered.
func (d *Dispatcher) subscribed(sub *Subscription) bool {
	shard := d.getShard(sub.ID)
	shard.mu.RLock()
	current := shard.subscriptions[sub.ID]
	shard.mu.RUnlock()
	return current == sub
}
