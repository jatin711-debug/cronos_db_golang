package delivery

import (
	"cmp"
	"errors"
	"github.com/jatin711-debug/cronos_db_golang/internal/metrics"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"log"
	"math"
	"slices"
	"strconv"
	"time"
)

// Dispatch fans out a single event to one subscriber per consumer group on the
// event's partition, subject to credits, circuit breakers, and in-flight limits.
func (d *Dispatcher) Dispatch(event *types.Event) error {
	return d.DispatchBatch([]*types.Event{event})
}

// countDelivered records that a delivery was sent to its consumer: how many
// events it carried and, for a first attempt, how late each of them is.
func countDelivered(delivery *DeliveryMessage, retry bool) {
	events := deliveryEvents(delivery)
	if len(events) == 0 {
		return
	}
	partitionID := events[0].PartitionId
	metrics.AddEventsDelivered(partitionID, len(events), retry)
	if retry {
		return
	}
	now := time.Now()
	for _, event := range events {
		metrics.ObserveDeliveryLateness(partitionID, event.ScheduleTs, now)
	}
}

// partitionOf returns the partition a delivery's events belong to.
func partitionOf(delivery *DeliveryMessage) (int32, int) {
	events := deliveryEvents(delivery)
	if len(events) == 0 {
		return 0, 0
	}
	return events[0].PartitionId, len(events)
}

// DispatchBatch fans out a batch of events, grouping by partition and building
// per-subscriber batches for efficient stream sends.
func (d *Dispatcher) DispatchBatch(events []*types.Event) error {
	if len(events) == 0 {
		return nil
	}

	// Support mixed-partition batches without additional caller assumptions.
	byPartition := acquirePartitionEventMap()
	defer releasePartitionEventMap(byPartition)
	for _, ev := range events {
		byPartition[ev.GetPartitionId()] = append(byPartition[ev.GetPartitionId()], ev)
	}

	for partitionID, partitionEvents := range byPartition {
		if err := d.dispatchPartitionBatch(partitionID, partitionEvents); err != nil {
			return err
		}
	}

	return nil
}

func (d *Dispatcher) dispatchPartitionBatch(partitionID int32, events []*types.Event) error {
	_, _, err := d.dispatchGroupBatch(partitionID, events, "")
	return err
}

// DispatchGroup offers events to a single consumer group.
func (d *Dispatcher) DispatchGroup(group string, events []*types.Event) error {
	if len(events) == 0 {
		return nil
	}
	_, _, err := d.dispatchGroupBatch(events[0].PartitionId, events, group)
	return err
}

// dispatchGroupBatch assigns events to subscribers and queues them for their
// streams; it does not wait for a stream. dispatched counts events handed to a
// subscriber; blocked reports that an eligible event was held back by flow
// control. On the push path (onlyGroup empty) held-back events are queued for
// redrive; a redrive caller keeps its own position and retries instead. Events
// whose send fails later are queued for redrive in either case.
func (d *Dispatcher) dispatchGroupBatch(partitionID int32, events []*types.Event, onlyGroup string) (dispatched int, blocked bool, err error) {
	d.hooks.RLock()
	defer d.hooks.RUnlock()
	if d.closed.Load() {
		return 0, false, nil
	}
	if d.LockEvents != nil {
		unlock := d.LockEvents()
		defer unlock()
	}
	d.dispatchMu.Lock()
	defer d.dispatchMu.Unlock()
	start := time.Now()
	defer func() {
		metrics.ObserveDispatch(strconv.FormatInt(int64(partitionID), 10), time.Since(start))
	}()

	d.partitionsMu.RLock()
	allSubs := append([]*Subscription(nil), d.partitionSubs[partitionID]...)
	d.partitionsMu.RUnlock()

	if len(allSubs) == 0 {
		return 0, false, nil
	}

	// heldBack records, per group, the offsets this pass could not hand to a
	// subscriber. They are kept as separate ranges: one pass can hold back an
	// event written hours ago next to one written a moment ago, and a single
	// span over both would send the redrive through everything in between.
	var heldBack map[string]*OffsetRanges
	holdBack := func(group string, events ...*types.Event) {
		blocked = true
		if onlyGroup != "" {
			return
		}
		held := heldBack[group]
		if held == nil {
			if heldBack == nil {
				heldBack = make(map[string]*OffsetRanges, 1)
			}
			held = &OffsetRanges{}
			heldBack[group] = held
		}
		held.AddEvents(events...)
	}
	defer func() {
		for group, held := range heldBack {
			d.RequestRedriveRanges(group, held.Take())
		}
	}()

	consumerGroupSubs := groupSubscriptionsByConsumer(allSubs)
	defer releaseGroupSubsMap(consumerGroupSubs)

	// Snapshot the persistent per-group cursors ONCE for the whole batch and
	// rotate them in a lock-free local map. This reduces mutex acquisitions
	// from O(numEvents × numGroups) per batch down to 2 (snapshot + commit).
	// Cross-batch fairness is preserved because we commit the final positions
	// back to the persistent store after the loop.
	groupIDs := acquireStringSlice()
	defer releaseStringSlice(groupIDs)
	numSubsByGroup := acquireIntMap()
	defer releaseIntMap(numSubsByGroup)
	for gid, subs := range consumerGroupSubs {
		groupIDs = append(groupIDs, gid)
		numSubsByGroup[gid] = len(subs)
	}
	localCursors := d.snapshotGroupCursors(groupIDs)
	defer releaseIntMap(localCursors)

	batchesBySub := acquireBatchesBySubMap()
	defer releaseBatchesBySubMap(batchesBySub)

	deliverable := int64(math.MaxInt64)
	if d.DeliverableThrough != nil {
		deliverable = d.DeliverableThrough()
	}
	notReplicated := 0

	for _, event := range events {
		if d.EventEligible != nil && !d.EventEligible(event) {
			continue
		}
		if d.PublicEvent != nil {
			event = d.PublicEvent(event)
		}
		if event.Offset > deliverable {
			// Not on the required replicas, so not certain to stay in the log.
			notReplicated++
			for groupID := range consumerGroupSubs {
				if onlyGroup == "" || groupID == onlyGroup {
					holdBack(groupID, event)
				}
			}
			continue
		}
		size := retainedEventBytes(event)
		for groupID, groupSubs := range consumerGroupSubs {
			if onlyGroup != "" && groupID != onlyGroup {
				continue
			}
			// Validate every recipient: concurrent subscription registration may
			// briefly expose different topic scopes under the same group name.
			// The usual case is that every member matches, which needs no copy.
			for i, sub := range groupSubs {
				if sub.Topic == "" || sub.Topic == event.Topic {
					continue
				}
				eligible := append(make([]*Subscription, 0, len(groupSubs)), groupSubs[:i]...)
				for _, rest := range groupSubs[i+1:] {
					if rest.Topic == "" || rest.Topic == event.Topic {
						eligible = append(eligible, rest)
					}
				}
				groupSubs = eligible
				break
			}
			if len(groupSubs) == 0 {
				continue
			}
			if d.isPending(groupID, event.Offset) {
				continue
			}
			if d.IsCompleted != nil && d.IsCompleted(groupID, event.Offset) {
				continue
			}

			numSubs := numSubsByGroup[groupID]
			start := localCursors[groupID] % numSubs
			localCursors[groupID] = start + 1

			selectedSub, full := d.pickSubscriber(groupSubs, start, size)
			if selectedSub == nil {
				// No subscriber in this group currently has credits, or those
				// that have are behind with reading. The event is not delivered
				// on this pass; it remains durable in the WAL and is re-driven
				// from there once the group has room again.
				reason := "no_credits"
				if full {
					reason = "slow_stream"
				}
				metrics.IncDispatcherBackpressureSkip(strconv.FormatInt(int64(partitionID), 10), reason, 1)
				holdBack(groupID, event)
				continue
			}

			d.markPending(groupID, event.Offset)
			batchesBySub[selectedSub] = append(batchesBySub[selectedSub], event)
		}
	}

	if notReplicated > 0 {
		metrics.IncDispatcherBackpressureSkip(strconv.FormatInt(int64(partitionID), 10), "not_replicated", notReplicated)
	}

	// Commit the locally advanced cursor positions back to the persistent store
	// so the next batch continues round-robin from where this one left off.
	d.advanceGroupCursors(localCursors, numSubsByGroup)

	var dispatchErr error
	for sub, assigned := range batchesBySub {
		// A batch goes out in offset order. Events reach it in the order the
		// scheduler hands them over, which mixes timing-wheel slots with events
		// re-driven from the log, while an acknowledgement names the offset
		// after the batch's last event and is refused unless that is the one
		// after its highest (ValidateAck). Out of order, every acknowledgement
		// of the batch was refused, its redeliveries' too, and the
		// subscription's credits stayed taken for good.
		sortByOffset(assigned)
		for batchEvents := range slices.Chunk(assigned, sub.out.eventLimit()) {
			if err := d.deliverBatch(sub, batchEvents); err != nil {
				holdBack(sub.ConsumerGroup, batchEvents...)
				if errors.Is(err, errInFlightLimit) {
					metrics.IncDispatcherBackpressureSkip(strconv.FormatInt(int64(partitionID), 10), "in_flight_cap", len(batchEvents))
					dispatchErr = err
				}
				continue
			}
			dispatched += len(batchEvents)
		}
	}

	return dispatched, blocked, dispatchErr
}

var (
	errInFlightLimit = errors.New("in-flight limit exceeded")
	errUnsubscribed  = errors.New("the subscription has ended")
)

// deliverBatch hands events, in offset order, to a subscription as one
// delivery. A credit and the room in its sender were taken for each of them,
// and they are marked as pending; all of that is undone if it returns an error.
// The caller holds dispatchMu.
func (d *Dispatcher) deliverBatch(sub *Subscription, events []*types.Event) error {
	delivery := &DeliveryMessage{
		Batch:      events,
		DeliveryID: makeDeliveryIDBatch(sub.ID, events[0].Offset, len(events)),
		Attempt:    1,
		AckTimeout: int32(d.config.DefaultAckTimeout / time.Millisecond),
	}
	if len(events) == 1 {
		// Singleton batches are common; expose the event directly so
		// single-event consumers see it in Delivery.Event.
		delivery.Event, delivery.Batch = events[0], nil
	}
	return d.deliver(sub, delivery)
}

func (d *Dispatcher) deliver(sub *Subscription, delivery *DeliveryMessage) error {
	events := deliveryEvents(delivery)
	size := int64(0) // the room taken in the sender while assigning
	for _, event := range events {
		size += retainedEventBytes(event)
	}
	notSent := func(err error) error {
		d.releasePending(sub.ConsumerGroup, events)
		d.releaseCredits(sub, int32(len(events)))
		sub.out.release(size)
		return err
	}
	if !d.tryReserveInFlight(1) {
		return notSent(errInFlightLimit)
	}
	active := d.trackDeliveryIfSubscribed(delivery, sub, int32(len(events)), size)
	if active == nil {
		if err := d.decInFlight(1); err != nil {
			log.Printf("[DISPATCHER] in-flight underflow: %v", err)
		}
		return notSent(errUnsubscribed)
	}
	// Queued under dispatchMu: a subscription's deliveries go out in the order
	// they were dispatched.
	d.queueSend(active)
	return nil
}

// maxDeliveryIDBuf is the on-stack buffer size used to build delivery IDs
// before copying them into a real string. It is intentionally not a
// zero-allocation path: the returned string escapes (it is stored as a map key
// in activeDeliveries and passed to the DLQ), so returning a view into a stack
// buffer would be a use-after-free.
const maxDeliveryIDBuf = 128

// makeDeliveryID creates a delivery ID of the form "<subID>-<offset>".
func makeDeliveryID(subID string, offset int64) string {
	need := len(subID) + 1 + 20 // subID + '-' + max int64 digits
	if need <= maxDeliveryIDBuf {
		var buf [maxDeliveryIDBuf]byte
		n := copy(buf[:], subID)
		buf[n] = '-'
		n++
		b := strconv.AppendInt(buf[n:n], offset, 10)
		n += len(b)
		return string(buf[:n]) // one alloc; the previous unsafe.String here was unsound
	}
	b := make([]byte, 0, need)
	b = append(b, subID...)
	b = append(b, '-')
	b = strconv.AppendInt(b, offset, 10)
	return string(b)
}

// makeDeliveryIDBatch creates a batch delivery ID of the form
// "<subID>-batch-<offset>-<count>".
// sortByOffset puts events in offset order. They nearly always are already,
// which costs one pass to find out.
func sortByOffset(events []*types.Event) {
	for i := 1; i < len(events); i++ {
		if events[i].Offset < events[i-1].Offset {
			slices.SortFunc(events, func(a, b *types.Event) int { return cmp.Compare(a.Offset, b.Offset) })
			return
		}
	}
}

func makeDeliveryIDBatch(subID string, offset int64, count int) string {
	need := len(subID) + 7 + 20 + 1 + 10 // subID + "-batch-" + offset + '-' + count
	if need <= maxDeliveryIDBuf {
		var buf [maxDeliveryIDBuf]byte
		n := copy(buf[:], subID)
		n += copy(buf[n:], "-batch-")
		b := strconv.AppendInt(buf[n:n], offset, 10)
		n += len(b)
		buf[n] = '-'
		n++
		b2 := strconv.AppendInt(buf[n:n], int64(count), 10)
		n += len(b2)
		return string(buf[:n]) // one alloc; the previous unsafe.String here was unsound
	}
	b := make([]byte, 0, need)
	b = append(b, subID...)
	b = append(b, "-batch-"...)
	b = strconv.AppendInt(b, offset, 10)
	b = append(b, '-')
	b = strconv.AppendInt(b, int64(count), 10)
	return string(b)
}
