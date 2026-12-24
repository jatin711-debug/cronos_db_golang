package delivery

import (
	"encoding/hex"
	"errors"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

// An operator can have dead letters delivered again. Their events are complete
// for their group, so the log will not deliver them: they are handed to the
// group's consumers from the dead-letter queue, one to a delivery, as those
// have credits.
//
// A dead letter stays in the queue until a consumer has acknowledged it, and
// for good if it fails again. That it was asked for is kept in memory only, so
// nothing is lost when this node stops or is no longer the partition's leader,
// but the operator has to ask again.

const (
	// maxRedeliveries bounds how many dead letters of a partition can be asked
	// for at a time.
	maxRedeliveries = 100_000
	// redeliverBatch is how many are taken from the queue for one group and
	// topic before others have their turn.
	redeliverBatch = 100
)

// redelivery is a dead letter that is to be delivered again.
type redelivery struct {
	id     deadLetterID
	offset int64
	to     redeliveryTarget
}

// redeliveryTarget says whose consumers take a dead letter.
type redeliveryTarget struct {
	partition    int32
	group, topic string
}

// redeliveries are the dead letters that were asked for. Nothing else is locked
// while mu is held.
type redeliveries struct {
	mu sync.Mutex
	// asked has those that wait and those that are on their way.
	asked   map[deadLetterID]*redelivery
	waiting map[redeliveryTarget][]*redelivery
}

// redelivered reports whether the message carries a dead letter.
func (m *DeliveryMessage) redelivered() bool { return m.deadLetter != nil }

func (r *redeliveries) add(e *DLQEntry) (added, full bool) {
	asked := &redelivery{id: e.id(), offset: e.Event.GetOffset(), to: redeliveryTarget{e.PartitionID, e.Group(), e.Event.GetTopic()}}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.asked[asked.id] != nil {
		return false, false
	}
	if len(r.asked) >= maxRedeliveries {
		return false, true
	}
	if r.asked == nil {
		r.asked, r.waiting = make(map[deadLetterID]*redelivery), make(map[redeliveryTarget][]*redelivery)
	}
	r.asked[asked.id] = asked
	r.waiting[asked.to] = append(r.waiting[asked.to], asked)
	return true, false
}

// putBack has dead letters wait again that were not delivered.
func (r *redeliveries) putBack(those ...*redelivery) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, asked := range those {
		if r.asked[asked.id] == asked {
			r.waiting[asked.to] = append(r.waiting[asked.to], asked)
		}
	}
}

// forget ends the redelivery of a dead letter.
func (r *redeliveries) forget(asked *redelivery) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.asked[asked.id] == asked {
		delete(r.asked, asked.id)
	}
}

func (r *redeliveries) has(id deadLetterID) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.asked[id] != nil
}

func (r *redeliveries) clear() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.asked, r.waiting = nil, nil
}

func (r *redeliveries) targets() []redeliveryTarget {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.waiting) == 0 {
		return nil
	}
	targets := make([]redeliveryTarget, 0, len(r.waiting))
	for target := range r.waiting {
		targets = append(targets, target)
	}
	return targets
}

// take returns the one that has waited longest, nil if none does.
func (r *redeliveries) take(target redeliveryTarget) *redelivery {
	r.mu.Lock()
	defer r.mu.Unlock()
	waiting := r.waiting[target]
	if len(waiting) == 0 {
		return nil
	}
	first := waiting[0]
	waiting[0] = nil
	if len(waiting) == 1 {
		delete(r.waiting, target)
	} else {
		r.waiting[target] = waiting[1:]
	}
	return first
}

// putFirst has one wait again before all others.
func (r *redeliveries) putFirst(asked *redelivery) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.asked[asked.id] == asked {
		r.waiting[asked.to] = append([]*redelivery{asked}, r.waiting[asked.to]...)
	}
}

// RedeliverDeadLetter has a dead letter delivered to its consumer group again,
// as soon as a consumer has room for it. added is false for one that is being
// delivered again already; full says that there are as many as there may be.
func (d *Dispatcher) RedeliverDeadLetter(e *DLQEntry) (added, full bool) {
	return d.redeliver.add(e)
}

// Redelivering reports whether a dead letter waits for a consumer, or for its
// acknowledgement.
func (d *Dispatcher) Redelivering(e *DLQEntry) bool { return d.redeliver.has(e.id()) }

// StopRedeliveries forgets which dead letters were asked for. Those that are
// with a consumer can still be acknowledged.
func (d *Dispatcher) StopRedeliveries() { d.redeliver.clear() }

// redeliverDeadLetters hands the dead letters that wait to their consumers as
// far as those have room.
func (d *Dispatcher) redeliverDeadLetters() {
	targets := d.redeliver.targets()
	if len(targets) == 0 {
		return
	}
	dlq := d.dlq.Load()
	if dlq == nil {
		return
	}
	for _, target := range targets {
		var later []*redelivery
		for range redeliverBatch {
			// Without a consumer that has credits there is no need to read the
			// queue.
			if d.closed.Load() || !d.mayTake(target) {
				break
			}
			asked := d.redeliver.take(target)
			if asked == nil {
				break
			}
			if d.isPending(target.group, asked.offset) {
				// The event is on its way to the group already, as another dead
				// letter or because it was never completed.
				later = append(later, asked)
				continue
			}
			e, err := dlq.find(asked.id)
			if err != nil {
				if !errors.Is(err, ErrDeadLetterNotFound) { // else it was deleted
					log.Printf("[DISPATCHER] Dead letter of group %s cannot be delivered again (offset %d): %v", target.group, asked.offset, err)
				}
				d.redeliver.forget(asked)
				continue
			}
			if !d.dispatchDeadLetter(asked, e.Event) {
				d.redeliver.putFirst(asked)
				break
			}
		}
		d.redeliver.putBack(later...)
	}
}

// takersOf returns the consumers that a dead letter can be delivered to.
func (d *Dispatcher) takersOf(target redeliveryTarget) []*Subscription {
	d.partitionsMu.RLock()
	defer d.partitionsMu.RUnlock()
	var takers []*Subscription
	for _, sub := range d.partitionSubs[target.partition] {
		if sub.ConsumerGroup == target.group && (sub.Topic == "" || sub.Topic == target.topic) {
			takers = append(takers, sub)
		}
	}
	return takers
}

func (d *Dispatcher) mayTake(target redeliveryTarget) bool {
	for _, sub := range d.takersOf(target) {
		if atomic.LoadInt32(&sub.Credits) > 0 {
			return true
		}
	}
	return false
}

// dispatchDeadLetter assigns a dead letter to a consumer of its group and
// queues it for the consumer's stream. It reports false if none has room.
func (d *Dispatcher) dispatchDeadLetter(asked *redelivery, event *types.Event) bool {
	d.dispatchMu.Lock()
	defer d.dispatchMu.Unlock()
	takers := d.takersOf(asked.to)
	if len(takers) == 0 {
		return false
	}
	group, size := asked.to.group, retainedEventBytes(event)
	cursors := d.snapshotGroupCursors([]string{group})
	start := cursors[group] % len(takers)
	sub, _ := d.pickSubscriber(takers, start, size)
	if sub == nil {
		return false
	}
	cursors[group] = start + 1
	d.advanceGroupCursors(cursors, map[string]int{group: len(takers)})

	events := []*types.Event{event}
	d.markPending(group, asked.offset)
	notSent := func() bool {
		d.releasePending(group, events)
		d.releaseCredits(sub, 1)
		sub.out.release(size)
		return false
	}
	if !d.tryReserveInFlight(1) {
		return notSent()
	}
	active := d.trackDeliveryIfSubscribed(&DeliveryMessage{
		Event:      event,
		DeliveryID: makeDeliveryIDBatch(sub.ID, asked.offset, 1),
		Attempt:    1,
		AckTimeout: int32(d.config.DefaultAckTimeout / time.Millisecond),
		deadLetter: asked,
	}, sub, 1, size)
	if active == nil {
		if err := d.decInFlight(1); err != nil {
			log.Printf("[DISPATCHER] in-flight underflow: %v", err)
		}
		return notSent()
	}
	d.queueSend(active)
	return true
}

// redelivered removes a dead letter from the queue that a consumer has
// acknowledged.
func (d *Dispatcher) redelivered(active *ActiveDelivery) {
	asked := active.Delivery.deadLetter
	if dlq := d.dlq.Load(); dlq != nil {
		if _, err := dlq.Delete([]string{hex.EncodeToString(asked.id[:])}); err != nil {
			log.Printf("[DISPATCHER] A dead letter of group %s was delivered again and acknowledged, but stays (offset %d): %v", asked.to.group, asked.offset, err)
		}
	}
	d.redeliver.forget(asked)
}
