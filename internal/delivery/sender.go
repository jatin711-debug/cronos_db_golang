package delivery

import (
	"errors"
	"fmt"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/utils"
)

// Every subscription has a sender of its own, which writes its deliveries,
// first ones and repeats alike, to its stream in the order they were
// dispatched. Dispatching only queues them.
//
// A stream takes a message when its consumer has room for it, and a consumer
// that stops reading has none, for as long as it likes. Deliveries used to be
// written by whoever dispatched them: the partition's one worker, the one loop
// that ends overdue deliveries and sends them again, or the log reader of
// another member of the group. One consumer that did not read stopped
// delivery to every other one of the partition, and, with the delivery gate
// held across the write, its cancellations, its compaction and its publishes
// too.
//
// What waits for a stream is bounded (maxUnsentBytes), by the subscription's
// credits besides. Events beyond that are held back like events without
// credits, and read from the log again. A stream that does not take one
// message for longer than Config.SendTimeout is given up: the subscription is
// ended, and its deliveries go back to its group.

const (
	// maxUnsentBytes bounds what may wait for one subscription's stream. It
	// also bounds one message, which must stay within what a gRPC server
	// sends at once (16 MiB). A single event is taken whatever its size.
	maxUnsentBytes = 8 << 20
	// minSendTimeout is the least time a stream gets to take a message,
	// however short the ack timeout is.
	minSendTimeout = 10 * time.Second
	// sendFailurePause is how long a sender waits after its stream refused a
	// message, so that a message it always refuses is not sent in a loop.
	sendFailurePause = 250 * time.Millisecond
)

// ErrStreamStalled ends a subscription whose stream did not take a delivery
// in time.
var ErrStreamStalled = errors.New("the consumer did not take a delivery in time")

// ErrDispatcherClosed ends the subscriptions of a dispatcher that is closed.
var ErrDispatcherClosed = errors.New("delivery of this partition has stopped on this node")

// sender holds the deliveries that wait for one subscription's stream.
type sender struct {
	// unsent is the size of the deliveries dispatched to the subscription
	// that its stream has not taken yet.
	unsent atomic.Int64
	// refused says that events were held back for want of room.
	refused atomic.Bool
	// since is when the send in progress began (see monotonic), 0 when there
	// is none.
	since atomic.Int64
	// limit is how many events the next delivery may have (see pace.go).
	limit atomic.Int32
	// answered is the place of the delivery that the consumer has acknowledged
	// or refused last, at answeredAt. Guarded by the subscription's shard.
	answered   int64
	answeredAt time.Time

	// mu guards the rest. It may be taken while a shard is locked, never the
	// other way round.
	mu      sync.Mutex
	queue   []*ActiveDelivery
	queued  int64 // how many have been in queue
	running bool  // a goroutine works through queue
	closed  bool
	err     error // why the dispatcher ended the subscription; nil if it did not
	done    chan struct{}
}

func newSender() *sender {
	s := &sender{done: make(chan struct{})}
	s.limit.Store(firstDeliveryEvents)
	return s
}

// reserve makes room for an event of the given size and reports whether there
// was any.
func (s *sender) reserve(size int64) bool {
	select {
	case <-s.done:
		return false
	default:
	}
	for {
		held := s.unsent.Load()
		if held > 0 && held+size > maxUnsentBytes {
			// Room made before this was noted is not announced: look again.
			if s.refused.CompareAndSwap(false, true) {
				continue
			}
			return false
		}
		if s.unsent.CompareAndSwap(held, held+size) {
			return true
		}
	}
}

// release gives room back. It reports whether events were held back for want
// of it and are worth offering again.
func (s *sender) release(size int64) (offerAgain bool) {
	return s.unsent.Add(-size) <= maxUnsentBytes/2 && s.refused.Load() && s.refused.CompareAndSwap(true, false)
}

// close ends the sender: nothing that waits is sent any more. Whoever closes
// it takes back what was dispatched to the subscription, or has the
// subscription's owner do so. It reports false if it was closed already.
func (s *sender) close(err error) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return false
	}
	s.closed, s.err, s.queue = true, err, nil
	close(s.done)
	return true
}

// Ended is closed once the dispatcher has given up a registered subscription.
// Its owner then unsubscribes it, which gives its deliveries back to the
// group.
func (s *Subscription) Ended() <-chan struct{} { return s.out.done }

// EndReason returns why the dispatcher gave the subscription up.
func (s *Subscription) EndReason() error {
	s.out.mu.Lock()
	defer s.out.mu.Unlock()
	return s.out.err
}

// queueSend hands a tracked delivery to its subscription's sender. It does not
// wait. A closed sender drops it: the subscription's deliveries are taken
// back then, this one with them.
func (d *Dispatcher) queueSend(active *ActiveDelivery) {
	s := active.Subscription.out
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	s.queued++
	active.place.Store(s.queued)
	s.queue = append(s.queue, active)
	if !s.running {
		s.running = true
		utils.GoSafe("delivery-send", func() { d.sendQueued(active.Subscription, s) })
	}
}

// sendQueued writes the deliveries that wait for a subscription's stream, one
// after the other, and returns when none is left. There is at most one per
// subscription at a time, as a gRPC stream requires.
func (d *Dispatcher) sendQueued(sub *Subscription, s *sender) {
	finished := false
	defer func() {
		if !finished {
			// The stream panicked. Nothing else would send what waits.
			s.close(fmt.Errorf("sending to subscription %s failed", sub.ID))
		}
	}()
	for {
		s.mu.Lock()
		if len(s.queue) == 0 {
			s.queue, s.running = nil, false
			s.mu.Unlock()
			finished = true
			return
		}
		active := s.queue[0]
		s.queue[0] = nil
		s.queue = s.queue[1:]
		s.mu.Unlock()

		d.send(s, active)
		if s.release(active.size) {
			d.wakeRedrive(sub.ConsumerGroup)
		}
	}
}

// send writes one delivery to its subscription's stream.
func (d *Dispatcher) send(s *sender, active *ActiveDelivery) {
	sub, message := active.Subscription, active.Delivery
	mayStart, eligible := d.startSend(active)
	if !mayStart {
		return
	}
	if !eligible {
		if d.takeBack(active) {
			d.giveBack(active)
		}
		return
	}

	s.since.Store(monotonic())
	err := sub.Stream.Send(message)
	s.since.Store(0)

	if err != nil {
		if !d.takeBack(active) {
			return // acknowledged all the same, or the subscription has ended
		}
		if sub.circuitBreaker != nil {
			sub.circuitBreaker.RecordFailure(
				d.config.CircuitBreakerFailureThreshold,
				d.config.CircuitBreakerMinAttempts,
				d.config.CircuitBreakerOpenDurationMs,
			)
		}
		log.Printf("[DISPATCHER] Failed to send %s to %s: %v", message.DeliveryID, sub.ID, err)
		// The stream failed, not the events: another subscriber of the group
		// takes them, or this one when it returns.
		d.giveBack(active)
		pause := time.NewTimer(sendFailurePause)
		defer pause.Stop()
		select {
		case <-pause.C:
		case <-s.done:
		}
		return
	}

	d.awaitAck(active)
	if sub.circuitBreaker != nil {
		sub.circuitBreaker.RecordSuccess()
	}
	countDelivered(message, active.Attempt > 1 || message.redelivered())
}

// startSend decides whether a delivery that has reached the head of its queue
// is still to be sent, and whether its events may still be delivered.
//
// The events are looked at under the delivery gate, and the gate is let go
// before the write, which can take any time. What a lifecycle command must
// not do is take an event away once its delivery has begun, or have a
// delivery begin once the command is acknowledged. Neither needs the gate for
// longer: an event is dispatched only when it is due, a command is accepted
// only for an event that is not, and one that is on its way to a consumer is
// refused whatever the clock says (see Delivering). So the command is either
// complete before this look, which finds the event gone, or it is refused.
func (d *Dispatcher) startSend(active *ActiveDelivery) (mayStart, eligible bool) {
	// Close waits for whoever is in here, and nobody uses the partition's
	// stores after it.
	d.hooks.RLock()
	defer d.hooks.RUnlock()
	if d.closed.Load() || !d.onItsWay(active) {
		return false, false
	}
	if d.LockEvents != nil {
		unlock := d.LockEvents()
		defer unlock()
	}
	// A dead letter is delivered because it was asked for, not because the log
	// says that it is due.
	if d.EventEligible != nil && !active.Delivery.redelivered() {
		for _, event := range deliveryEvents(active.Delivery) {
			if !d.EventEligible(event) {
				return true, false
			}
		}
	}
	return true, true
}

// Delivering reports whether an event is on its way to a consumer of any
// group: dispatched, and neither acknowledged nor given back.
func (d *Dispatcher) Delivering(offset int64) bool {
	d.pendingMu.Lock()
	defer d.pendingMu.Unlock()
	for _, offsets := range d.pending {
		if _, pending := offsets[offset]; pending {
			return true
		}
	}
	return false
}

// endStalled ends the subscriptions whose stream has not taken the message
// that is being sent for longer than the send timeout.
func (d *Dispatcher) endStalled() {
	limit := d.config.sendTimeout()
	now := monotonic()
	for _, shard := range d.shards {
		shard.mu.RLock()
		for _, sub := range shard.subscriptions {
			since := sub.out.since.Load()
			if since == 0 || time.Duration(now-since) <= limit {
				continue
			}
			if sub.out.close(fmt.Errorf("%w (%s); subscribe again to go on", ErrStreamStalled, limit)) {
				log.Printf("[DISPATCHER] Subscription %s has not taken a delivery for %s and is ended", sub.ID, limit)
			}
		}
		shard.mu.RUnlock()
	}
}

// sendTimeout is how long a stream may take for one message.
func (c *Config) sendTimeout() time.Duration {
	if c.SendTimeout > 0 {
		return c.SendTimeout
	}
	return max(c.DefaultAckTimeout, minSendTimeout)
}

var processStart = time.Now()

// monotonic returns a time that only moves forward, never 0, in nanoseconds.
func monotonic() int64 { return int64(time.Since(processStart)) + 1 }
