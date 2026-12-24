// Package delivery implements sharded event dispatch to gRPC subscribers.
//
// The Dispatcher fans out ready events with per-subscription flow-control
// credits, ack timeouts, exponential retries via a min-heap, optional circuit
// breakers, and a durable dead-letter queue for exhausted deliveries. A Worker
// bridges the scheduler ready queue into DispatchBatch for high throughput.
package delivery

import (
	"context"
	"fmt"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"github.com/jatin711-debug/cronos_db_golang/pkg/utils"
	"log"
	"sync"
	"sync/atomic"
	"time"
)

// dispatchPools recycle short-lived maps and slices used on the hot dispatch
// path. Maps are cleared before reuse so the pooled instance does not retain
// stale references.
var dispatchPools = struct {
	partitionEvents sync.Pool // map[int32][]*types.Event
	groupSubs       sync.Pool // map[string][]*Subscription
	batchesBySub    sync.Pool // map[*Subscription][]*types.Event
	intMap          sync.Pool // map[string]int
	stringSlice     sync.Pool // []string
}{
	partitionEvents: sync.Pool{New: func() interface{} { return make(map[int32][]*types.Event) }},
	groupSubs:       sync.Pool{New: func() interface{} { return make(map[string][]*Subscription) }},
	batchesBySub:    sync.Pool{New: func() interface{} { return make(map[*Subscription][]*types.Event) }},
	intMap:          sync.Pool{New: func() interface{} { return make(map[string]int) }},
	stringSlice:     sync.Pool{New: func() interface{} { return make([]string, 0, 16) }},
}

func acquirePartitionEventMap() map[int32][]*types.Event {
	return dispatchPools.partitionEvents.Get().(map[int32][]*types.Event)
}

func releasePartitionEventMap(m map[int32][]*types.Event) {
	clear(m)
	dispatchPools.partitionEvents.Put(m)
}

func acquireGroupSubsMap() map[string][]*Subscription {
	return dispatchPools.groupSubs.Get().(map[string][]*Subscription)
}

func releaseGroupSubsMap(m map[string][]*Subscription) {
	clear(m)
	dispatchPools.groupSubs.Put(m)
}

func acquireBatchesBySubMap() map[*Subscription][]*types.Event {
	return dispatchPools.batchesBySub.Get().(map[*Subscription][]*types.Event)
}

func releaseBatchesBySubMap(m map[*Subscription][]*types.Event) {
	clear(m)
	dispatchPools.batchesBySub.Put(m)
}

func acquireIntMap() map[string]int {
	return dispatchPools.intMap.Get().(map[string]int)
}

func releaseIntMap(m map[string]int) {
	clear(m)
	dispatchPools.intMap.Put(m)
}

func acquireStringSlice() []string {
	return dispatchPools.stringSlice.Get().([]string)[:0]
}

func releaseStringSlice(s []string) {
	if cap(s) <= 4096 {
		dispatchPools.stringSlice.Put(s[:0])
	}
}

// Dispatcher manages event delivery to subscribers.
// Subscriptions are sharded by ID to reduce lock contention; partition-to-
// subscriber indexes enable O(1) fan-out. Credits, in-flight caps, retries,
// and circuit breakers protect slow or failing consumers.
type Dispatcher struct {
	shards     []*DispatcherShard
	shardCount int
	config     *Config
	dlq        atomic.Pointer[DeadLetterQueue]
	closed     atomic.Bool
	quit       chan struct{}
	quitOnce   sync.Once
	wg         sync.WaitGroup

	// Partition-to-subscribers index for O(1) lookup instead of scanning all shards.
	partitionsMu  sync.RWMutex
	partitionSubs map[int32][]*Subscription

	// Per-consumer-group round-robin cursor that persists across batches so
	// events are evenly distributed across subscribers. snapshotGroupCursors
	// (called once per batch) reads the current positions into a lock-free
	// local map used for the duration of the batch; advanceGroupCursors
	// writes the final positions back. This avoids acquiring the mutex once
	// per event on the hot path.
	groupCursorMu sync.Mutex
	groupCursor   map[string]int

	// In-flight limiter to protect memory under slow consumers.
	inFlightCount atomic.Int64

	// Retry heap for non-blocking delayed retries. Guarded by retryMu, which
	// may be taken while a shard is locked and never the other way round.
	retryMu   sync.Mutex
	retryHeap *RetryHeap

	// OnDeliveryComplete is called when a delivery reaches final disposition
	// (successful ack or DLQ). The tenantID is extracted from Event.Meta.
	OnDeliveryComplete func(tenantID string)
	IsCompleted        func(group string, offset int64) bool
	// DeliverableThrough, when set, returns the last log offset whose entry
	// may be handed to a consumer, -1 for none. Entries beyond it are not on
	// the replicas the partition requires, so they can still be removed from
	// the log; they are held back until it has moved past them.
	DeliverableThrough func() int64
	// Optional lifecycle gate. LockEvents is held while events are looked at
	// (EventEligible), when they are dispatched and again when their send
	// begins, and never while a stream is written to (see startSend).
	LockEvents    func() func()
	EventEligible func(*types.Event) bool
	PublicEvent   func(*types.Event) *types.Event
	// OnDeadLettered is called once a delivery's events are safely in the DLQ so
	// their final disposition can be recorded; they are then not re-driven.
	OnDeadLettered func(group string, events []*types.Event)
	dispatchMu     sync.Mutex

	// pending holds, per consumer group, the offsets handed to a subscriber
	// and not yet acked or abandoned.
	pendingMu sync.Mutex
	pending   map[string]map[int64]struct{}

	redeliver redeliveries

	redriveMu      sync.RWMutex
	redriveCursors map[*RedriveCursor]struct{}

	// hooks is held for reading by dispatches and senders while they use the
	// functions above, which reach into the partition's stores. Close takes it
	// once, so that nobody does afterwards. It is taken before every other
	// lock.
	hooks sync.RWMutex
}

// DispatcherShard holds a subset of subscriptions and their in-flight deliveries.
type DispatcherShard struct {
	mu               sync.RWMutex
	subscriptions    map[string]*Subscription
	activeDeliveries map[string]*ActiveDelivery
	// expiry indexes activeDeliveries by ack deadline so the timeout loop pops
	// only the entries that are actually due instead of scanning every active
	// delivery. A delivery joins it when its stream has taken it. Guarded by mu.
	expiry *deliveryExpiry
}

// Subscription represents a single consumer connection for a partition.
type Subscription struct {
	// ID uniquely identifies this subscription across the dispatcher.
	ID string
	// ConsumerGroup is the logical group used for round-robin fan-out.
	ConsumerGroup string
	// Topic and Subject are bound by the authenticated subscription handler.
	Topic   string
	Subject string
	// Partition is the partition this subscriber consumes from.
	Partition *types.Partition
	// NextOffset is the next expected offset after the last successful ack.
	NextOffset int64
	// Credits is the current flow-control credit balance (atomically updated).
	Credits int32
	// MaxCredits is the credit ceiling for this subscription.
	MaxCredits int32
	// Stream is the transport used to send deliveries and receive control messages.
	Stream Stream
	// CreatedTS is the subscription creation time in Unix milliseconds.
	CreatedTS int64

	// circuitBreaker protects against repeatedly sending to failed consumers.
	circuitBreaker *CircuitBreaker
	// out sends the subscription's deliveries; set when it is registered.
	out *sender
}

// Stream is the bidirectional transport used to deliver events and receive acks/credits.
type Stream interface {
	// Send delivers a message (or batch) to the subscriber.
	Send(delivery *DeliveryMessage) error
	// Recv receives the next control message (ack or credit top-up).
	Recv() (*Control, error)
	// Context returns the stream's cancellation context.
	Context() context.Context
}

// DeliveryMessage is a unit of work sent to a subscriber.
type DeliveryMessage struct {
	// Event is the single-event payload; set for non-batch deliveries (and often
	// for singleton batches for convenience).
	Event *types.Event
	// DeliveryID uniquely identifies this delivery for ack correlation.
	DeliveryID string
	// Attempt is the 1-based delivery attempt number.
	Attempt int32
	// AckTimeout is the ack deadline in milliseconds from send time: it runs
	// from when the stream has taken the message.
	AckTimeout int32
	// Batch holds multiple events for batched delivery; nil for single-event sends.
	Batch []*types.Event
	// deadLetter is set if the message carries a dead letter that is delivered
	// again.
	deadLetter *redelivery
}

// Control is a control-plane message from a subscriber (ack and/or credit).
type Control struct {
	// Ack is a delivery acknowledgment, if present.
	Ack *AckMessage
	// Credit is a flow-control credit top-up, if present.
	Credit *CreditMessage
}

// AckMessage acknowledges (or nacks) a prior delivery.
type AckMessage struct {
	// DeliveryID is the delivery being acknowledged.
	DeliveryID string
	// Success is true when the subscriber processed the delivery successfully.
	Success bool
	// Error is an optional error description when Success is false.
	Error string
	// NextOffset is the subscriber's next expected offset after this ack.
	NextOffset int64
}

// CreditMessage tops up flow-control credits for a subscription.
type CreditMessage struct {
	// Credits is the number of credits to add.
	Credits int32
}

// ActiveDelivery tracks an in-flight delivery awaiting ack or timeout.
type ActiveDelivery struct {
	// Delivery is the message that was sent to the subscriber.
	Delivery *DeliveryMessage
	// Subscription is the recipient of the delivery.
	Subscription *Subscription
	// Attempt is the current attempt number (mirrors Delivery.Attempt).
	Attempt int32
	// CreatedTS is when this attempt was tracked (Unix ms).
	CreatedTS int64
	// AckDeadline is when the delivery times out if not acked. It is zero
	// until the stream has taken the message.
	AckDeadline time.Time
	// sentAt is when the stream had taken the message, zero until then.
	sentAt time.Time
	// place is the delivery's place among those sent to its subscription.
	place atomic.Int64
	// CreditsConsumed is how many credits were taken for this delivery (batch size or 1).
	CreditsConsumed int32
	// size is what the delivery takes of the room its subscription's sender
	// has.
	size int64
}

// Config holds dispatcher tuning parameters.
type Config struct {
	// MaxRetries is the maximum delivery attempts before DLQ.
	MaxRetries int32
	// DefaultAckTimeout is how long to wait for an ack before retrying.
	DefaultAckTimeout time.Duration
	// SendTimeout is how long a stream may take for one message before its
	// subscription is ended (0 = the ack timeout, and at least 10 s).
	SendTimeout time.Duration
	// MaxDeliveryCredits is the default credit ceiling for new subscriptions.
	MaxDeliveryCredits int32
	// RetryBackoff is the base delay multiplied by attempt number between retries.
	RetryBackoff time.Duration
	// MaxInFlightEvents is the global cap on in-flight deliveries (0 = unlimited).
	MaxInFlightEvents int64

	// CircuitBreakerFailureThreshold is the failure rate (0.0–1.0) that trips the breaker.
	// A value of 1.0 effectively disables tripping under normal ratios.
	CircuitBreakerFailureThreshold float64
	// CircuitBreakerOpenDurationMs is how long the breaker stays open before half-open.
	CircuitBreakerOpenDurationMs int64
	// CircuitBreakerMinAttempts is the minimum samples before the failure rate is evaluated.
	CircuitBreakerMinAttempts int64
}

// DefaultConfig returns a Config with production-oriented defaults.
func DefaultConfig() *Config {
	return &Config{
		MaxRetries:                     5,
		DefaultAckTimeout:              30 * time.Second,
		MaxDeliveryCredits:             1000,
		RetryBackoff:                   1 * time.Second,
		MaxInFlightEvents:              100000, // Default 100K in-flight events cap
		CircuitBreakerFailureThreshold: 0.5,
		CircuitBreakerOpenDurationMs:   30000,
		CircuitBreakerMinAttempts:      10,
	}
}

const defaultShardCount = 32

// NewDispatcher creates a sharded dispatcher and starts the timeout/retry loop.
func NewDispatcher(config *Config) *Dispatcher {
	if config == nil {
		config = DefaultConfig()
	}

	shardCount := defaultShardCount
	shards := make([]*DispatcherShard, shardCount)
	for i := 0; i < shardCount; i++ {
		shards[i] = &DispatcherShard{
			subscriptions:    make(map[string]*Subscription),
			activeDeliveries: make(map[string]*ActiveDelivery),
			expiry:           newDeliveryExpiry(),
		}
	}

	d := &Dispatcher{
		shards:        shards,
		shardCount:    shardCount,
		config:        config,
		quit:          make(chan struct{}),
		partitionSubs: make(map[int32][]*Subscription),
		groupCursor:   make(map[string]int),
		retryHeap:     NewRetryHeap(),
	}

	d.wg.Add(1)
	utils.GoSafe("dispatcher-timeout", d.timeoutLoop)

	return d
}

// NewDispatcherWithDLQ creates a new dispatcher with a dead-letter queue.
func NewDispatcherWithDLQ(config *Config, dlq *DeadLetterQueue) *Dispatcher {
	d := NewDispatcher(config)
	d.SetDLQ(dlq)
	return d
}

// SetDLQ sets the dead-letter queue.
func (d *Dispatcher) SetDLQ(dlq *DeadLetterQueue) {
	d.dlq.Store(dlq)
}

// getShard returns the shard for a given key.
func (d *Dispatcher) getShard(key string) *DispatcherShard {
	var h uint32
	for i := 0; i < len(key); i++ {
		h = 31*h + uint32(key[i])
	}
	return d.shards[h%uint32(d.shardCount)]
}

// GetStats returns dispatcher statistics.
func (d *Dispatcher) GetStats() *DispatcherStats {
	stats := &DispatcherStats{}
	for _, shard := range d.shards {
		shard.mu.RLock()
		stats.ActiveSubscriptions += int64(len(shard.subscriptions))
		stats.ActiveDeliveries += int64(len(shard.activeDeliveries))

		for _, sub := range shard.subscriptions {
			credits := atomic.LoadInt32(&sub.Credits)
			stats.CreditsInUse += int64(sub.MaxCredits - credits)
			stats.CreditsAvailable += int64(credits)
			if sub.circuitBreaker != nil && sub.circuitBreaker.IsOpen() {
				stats.OpenCircuitBreakers++
			}
		}
		shard.mu.RUnlock()
	}
	d.retryMu.Lock()
	stats.RetryQueueDepth = int64(d.retryHeap.Len())
	d.retryMu.Unlock()
	if dlq := d.dlq.Load(); dlq != nil {
		stats.DLQSize = int64(dlq.Count())
	}
	return stats
}

// DispatcherStats is a point-in-time snapshot of dispatcher load.
type DispatcherStats struct {
	// ActiveSubscriptions is the number of registered subscriptions.
	ActiveSubscriptions int64
	// ActiveDeliveries is the number of in-flight deliveries awaiting ack.
	ActiveDeliveries int64
	// CreditsInUse is MaxCredits minus currently available credits, summed across subs.
	CreditsInUse int64
	// CreditsAvailable is the sum of remaining credits across all subscriptions.
	CreditsAvailable int64
	// RetryQueueDepth is the number of entries waiting in the retry heap.
	RetryQueueDepth int64
	// DLQSize is the number of entries in the dead-letter queue (0 if unset).
	DLQSize int64
	// OpenCircuitBreakers counts subscriptions whose breaker is open or half-open (CanTry false).
	OpenCircuitBreakers int64
}

// Drain waits for all active deliveries to complete or the timeout to expire.
func (d *Dispatcher) Drain(timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		stats := d.GetStats()
		if stats.ActiveDeliveries == 0 {
			return nil
		}
		time.Sleep(10 * time.Millisecond)
	}
	return fmt.Errorf("drain timeout: %d deliveries still active", d.GetStats().ActiveDeliveries)
}

// Close closes the dispatcher and cleans up all resources. Safe to call multiple times.
//
// It does not wait for sends in progress, which end with their streams, but
// nothing uses the partition's stores for a delivery once it returns.
func (d *Dispatcher) Close() {
	d.closed.Store(true)
	d.quitOnce.Do(func() { close(d.quit) })
	d.wg.Wait()
	d.hooks.Lock()
	d.hooks.Unlock() //nolint:staticcheck // waits for those inside; the others see closed

	for _, shard := range d.shards {
		shard.mu.Lock()
		for _, sub := range shard.subscriptions {
			sub.out.close(ErrDispatcherClosed)
		}
		for deliveryID := range shard.activeDeliveries {
			if err := d.decInFlight(1); err != nil {
				log.Printf("[DISPATCHER] in-flight underflow: %v", err)
			}
			delete(shard.activeDeliveries, deliveryID)
		}
		shard.expiry = newDeliveryExpiry()
		shard.subscriptions = make(map[string]*Subscription)
		shard.mu.Unlock()
	}

	d.partitionsMu.Lock()
	d.partitionSubs = make(map[int32][]*Subscription)
	d.partitionsMu.Unlock()

	d.retryMu.Lock()
	d.retryHeap = NewRetryHeap()
	d.retryMu.Unlock()

	d.pendingMu.Lock()
	d.pending = nil
	d.pendingMu.Unlock()
}
