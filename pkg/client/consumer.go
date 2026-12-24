package client

import (
	"context"
	crand "crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"github.com/jatin711-debug/cronos_db_golang/pkg/utils"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var (
	subscriptionCounter atomic.Uint64
	connectionCounter   atomic.Uint64
	// clientInstance tells this process's subscriptions from those of every
	// other. The members of a consumer group need different IDs, and consumers
	// of one program, started the same way, would otherwise all pick the same.
	clientInstance = newInstanceID()
)

func newInstanceID() string {
	var raw [6]byte
	if _, err := crand.Read(raw[:]); err != nil {
		return strconv.FormatInt(time.Now().UnixNano(), 36)
	}
	return hex.EncodeToString(raw[:])
}

// errStreamEnded is what a subscription that the server closed without an
// error reconnects with. A subscription has no end of its own: a server ends
// one when it shuts down or stops leading the partition.
var errStreamEnded = errors.New("the server ended the subscription")

// acceptSettleTime is how long a subscription stays open before the consumer
// concludes that a server which has said nothing accepted it. A refusal takes
// no longer than a round trip.
const acceptSettleTime = 250 * time.Millisecond

// assignmentTracker follows one subscription and tells the caller once when
// the server has accepted it and which partition it is assigned.
type assignmentTracker struct {
	mu       sync.Mutex
	current  Assignment
	joined   bool
	assigned bool

	acceptOnce sync.Once
	accepted   chan struct{} // closed when the server has accepted the subscription

	onJoin   func(context.Context, Assignment)
	onAssign func(context.Context, Assignment)
}

func newAssignmentTracker(initial Assignment, onAssign func(context.Context, Assignment)) *assignmentTracker {
	return &assignmentTracker{
		current:  initial,
		accepted: make(chan struct{}),
		onAssign: onAssign,
	}
}

// accept records that the server has accepted the subscription. When it
// returns, the callbacks have too, also if another goroutine made them.
func (a *assignmentTracker) accept(ctx context.Context) {
	a.acceptOnce.Do(func() {
		a.mu.Lock()
		a.joined = true
		assignment := a.current
		a.mu.Unlock()
		if a.onJoin != nil {
			a.onJoin(ctx, assignment)
		}
		if assignment.PartitionID >= 0 {
			a.notifyAssigned(ctx)
		}
		close(a.accepted)
	})
}

// state returns the assignment and what the caller has been told of it.
func (a *assignmentTracker) state() (assignment Assignment, joined, assigned bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.current, a.joined, a.assigned
}

func (a *assignmentTracker) assignment() Assignment {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.current
}

func (a *assignmentTracker) notifyAssigned(ctx context.Context) {
	a.mu.Lock()
	assignment := a.current
	changed := !a.assigned
	a.assigned = true
	a.mu.Unlock()

	if changed && a.onAssign != nil {
		a.onAssign(ctx, assignment)
	}
}

func (a *assignmentTracker) updateFromDelivery(ctx context.Context, delivery *types.Delivery) {
	if delivery == nil {
		return
	}
	partitionID, topic := deliveryPartitionTopic(delivery)
	if partitionID < 0 {
		return
	}

	a.mu.Lock()
	changed := false
	if a.current.PartitionID != partitionID {
		a.current.PartitionID = partitionID
		changed = true
	}
	if topic != "" && a.current.Topic != topic {
		a.current.Topic = topic
		changed = true
	}
	assignment := a.current
	alreadyAssigned := a.assigned
	if changed {
		a.assigned = true
	}
	a.mu.Unlock()

	if changed && a.onAssign != nil {
		a.onAssign(ctx, assignment)
		return
	}
	if !alreadyAssigned && partitionID >= 0 {
		a.notifyAssigned(ctx)
	}
}

// Consumer is a high-level subscribe runtime.
// Consumer runs a subscribe stream, dispatches deliveries to a handler, and manages acks/reconnects.
type Consumer struct {
	client  *Client        // shared metadata-aware client
	cfg     ConsumerConfig // resolved consumer settings
	handler MessageHandler // user callback invoked per delivery

	// received is set when the current connection hands over a delivery: the
	// node it goes to serves the partition.
	received atomic.Bool

	acceptSettleTime time.Duration
}

// NewConsumer creates a consumer runtime.
func NewConsumer(client *Client, cfg ConsumerConfig, handler MessageHandler) (*Consumer, error) {
	if client == nil {
		return nil, wrapError("consumer.new", ErrorKindValidation, fmt.Errorf("client is required"))
	}
	if handler == nil {
		return nil, wrapError("consumer.new", ErrorKindValidation, fmt.Errorf("handler is required"))
	}
	cfg = cfg.withDefaults()
	if cfg.MaxPayloadBytes <= 0 {
		cfg.MaxPayloadBytes = client.cfg.MaxRecvMsgSize
	}
	if err := cfg.Validate(); err != nil {
		client.observeError("consumer.new", ErrorKindValidation, err)
		return nil, wrapError("consumer.new", ErrorKindValidation, err)
	}

	return &Consumer{
		client:           client,
		cfg:              cfg,
		handler:          handler,
		acceptSettleTime: acceptSettleTime,
	}, nil
}

// Subscribe creates and runs a consumer until ctx cancellation.
func (c *Client) Subscribe(ctx context.Context, cfg ConsumerConfig, handler MessageHandler) error {
	consumer, err := NewConsumer(c, cfg, handler)
	if err != nil {
		return err
	}
	return consumer.Run(ctx)
}

// Run executes the consumer stream lifecycle with reconnect behavior. With
// PartitionID -1 it runs one such lifecycle per partition and returns when any
// of them ends.
func (c *Consumer) Run(ctx context.Context) error {
	if c.cfg.PartitionID >= 0 {
		return c.runPartition(ctx)
	}
	partitions := c.subscriptionPartitions(ctx)
	if len(partitions) == 0 {
		// Partition layout unknown (no metadata service and no static count):
		// keep the single server-assigned stream.
		return c.runPartition(ctx)
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	results := make(chan error, len(partitions))
	for _, partitionID := range partitions {
		cfg := c.cfg
		cfg.PartitionID = partitionID
		cfg.SubscriptionID = fmt.Sprintf("%s-p%d", c.cfg.SubscriptionID, partitionID)
		sub := &Consumer{client: c.client, cfg: cfg, handler: c.handler, acceptSettleTime: c.acceptSettleTime}
		utils.GoSafe("consumer-partition", func() {
			var runErr error
			defer func() {
				if r := recover(); r != nil {
					runErr = c.wrapErr("consumer.run", ErrorKindInternal, fmt.Errorf("consumer partition panic: %v", r))
				}
				results <- runErr
			}()
			runErr = sub.runPartition(ctx)
		})
	}

	// One partition ending would otherwise leave part of the topic silently
	// unconsumed, so the first to finish stops the rest.
	var result error
	for i := range partitions {
		err := <-results
		if i == 0 {
			result = err
			cancel()
		}
	}
	return result
}

// subscriptionPartitions lists every partition an unpinned consumer must
// read, from cluster metadata or the statically configured partition count.
func (c *Consumer) subscriptionPartitions(ctx context.Context) []int32 {
	infos := c.client.metadata.Partitions()
	if len(infos) == 0 {
		refreshCtx, cancel := context.WithTimeout(ctx, c.client.cfg.RequestTimeout)
		_ = c.client.ForceMetadataRefresh(refreshCtx)
		cancel()
		infos = c.client.metadata.Partitions()
	}
	if len(infos) > 0 {
		ids := make([]int32, 0, len(infos))
		for _, info := range infos {
			ids = append(ids, info.GetPartitionId())
		}
		return ids
	}
	ids := make([]int32, 0, c.client.cfg.PartitionCount)
	for id := int32(0); id < int32(c.client.cfg.PartitionCount); id++ {
		ids = append(ids, id)
	}
	return ids
}

// runPartition runs one subscribe stream (a pinned partition, or the
// server-assigned one) and reconnects it until ctx ends or attempts run out.
func (c *Consumer) runPartition(ctx context.Context) error {
	attempt := 0
	// moved is set when a stream that was delivering ended: the partition is
	// probably served elsewhere now, and the metadata says where.
	moved := false
	var lastErr error
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if c.cfg.MaxReconnectAttempts > 0 && attempt >= c.cfg.MaxReconnectAttempts {
			if lastErr == nil {
				lastErr = fmt.Errorf("max reconnect attempts reached")
			}
			return c.wrapErr("consumer.run", ErrorKindUnavailable, lastErr)
		}
		if (attempt > 0 || moved) && c.cfg.PartitionID >= 0 {
			refreshCtx, cancel := context.WithTimeout(ctx, c.client.cfg.RequestTimeout)
			_ = c.client.ForceMetadataRefresh(refreshCtx)
			cancel()
		}
		moved = false

		candidates := c.candidateAddresses(ctx)
		if len(candidates) == 0 {
			return c.wrapErr("consumer.run", ErrorKindValidation, fmt.Errorf("no candidate node addresses"))
		}

		served := false
		for _, addr := range candidates {
			c.received.Store(false)
			err := c.consumeFromNode(ctx, addr)
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if err == nil {
				err = errStreamEnded
			}
			if c.cfg.PartitionID >= 0 {
				c.client.noteRefused(c.cfg.PartitionID, addr)
			}
			lastErr = err
			if c.cfg.OnReconnect != nil {
				c.cfg.OnReconnect(ctx, attempt+1, err)
			}
			// Whatever ended the stream, the partition may be led elsewhere now.
			c.client.MarkMetadataStale()
			if c.received.Load() {
				// This node was serving the partition until now. Where the
				// partition went is not known from the old list of candidates.
				served = true
				break
			}
		}
		if served {
			attempt, moved = 0, true
			continue
		}

		attempt++
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(c.reconnectBackoff(attempt)):
		}
	}
}

func (c *Consumer) candidateAddresses(ctx context.Context) []string {
	seen := map[string]struct{}{}
	out := make([]string, 0, len(c.client.pool.Addresses())+3)

	if c.cfg.NodeAddress != "" {
		out = append(out, c.cfg.NodeAddress)
		seen[c.cfg.NodeAddress] = struct{}{}
	}
	if c.cfg.PartitionID >= 0 {
		route, err := c.client.RouteForPartitionContext(ctx, c.cfg.PartitionID)
		if err == nil {
			for _, addr := range route.CandidateAddresses {
				if _, exists := seen[addr]; exists || addr == "" {
					continue
				}
				seen[addr] = struct{}{}
				out = append(out, addr)
			}
		}
	}
	for _, addr := range c.client.pool.Addresses() {
		if _, exists := seen[addr]; exists {
			continue
		}
		seen[addr] = struct{}{}
		out = append(out, addr)
	}
	return out
}

func (c *Consumer) consumeFromNode(ctx context.Context, addr string) error {
	eventClient, err := c.client.eventClientForAddress(ctx, addr)
	if err != nil {
		return c.wrapErr("consumer.node_client", ErrorKindTransport, err)
	}

	subCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	start := time.Now()
	subscribeStream, err := eventClient.Subscribe(subCtx)
	c.client.observeRequest("event.subscribe.open", addr, start, err)
	if err != nil {
		return c.wrapErr("consumer.subscribe_stream", ErrorKindTransport, err)
	}

	start = time.Now()
	ackStream, err := eventClient.Ack(subCtx)
	c.client.observeRequest("event.ack.open", addr, start, err)
	if err != nil {
		return c.wrapErr("consumer.ack_stream", ErrorKindTransport, err)
	}

	startOffset := c.resolveStartOffset(subCtx)
	subReq := &types.SubscribeRequest{
		ConsumerGroup:  c.cfg.ConsumerGroup,
		Topic:          c.cfg.Topic,
		PartitionId:    c.cfg.PartitionID,
		StartOffset:    startOffset,
		MaxBufferSize:  c.cfg.MaxBufferSize,
		SubscriptionId: fmt.Sprintf("%s.%d", c.cfg.SubscriptionID, connectionCounter.Add(1)),
	}
	start = time.Now()
	err = subscribeStream.Send(subReq)
	c.client.observeRequest("event.subscribe.send", addr, start, err)
	if err != nil {
		return c.wrapErr("consumer.send_subscribe_request", ErrorKindTransport, err)
	}

	assignment := Assignment{
		Topic:          c.cfg.Topic,
		ConsumerGroup:  c.cfg.ConsumerGroup,
		PartitionID:    c.cfg.PartitionID,
		SubscriptionID: c.cfg.SubscriptionID,
		NodeAddress:    addr,
	}
	assignmentState := newAssignmentTracker(assignment, c.cfg.OnAssigned)
	assignmentState.onJoin = c.cfg.OnJoin

	ackQueue := make(chan ackEnvelope, c.cfg.AckQueueSize)
	deliveries := make(chan *types.Delivery, c.cfg.MaxBufferSize)

	var infraWG sync.WaitGroup
	infraWG.Add(1)
	utils.GoSafe("consumer-accept", func() {
		defer infraWG.Done()
		if c.awaitAccepted(subCtx, addr, subscribeStream) {
			assignmentState.accept(subCtx)
		}
	})
	infraWG.Add(1)
	utils.GoSafe("consumer-heartbeat", func() {
		defer infraWG.Done()
		c.heartbeatLoop(subCtx, assignmentState)
	})
	// Deliveries that cannot be acknowledged are not worth receiving: the
	// server keeps them in flight until they time out, and once they use up
	// the subscription's credits it sends nothing more. So when the ack stream
	// fails, the subscription ends with it, and the reconnect that follows
	// opens both again.
	sent := &sentAcks{}
	infraWG.Add(1)
	utils.GoSafe("consumer-ack-sender", func() {
		defer infraWG.Done()
		defer cancel()
		c.ackSender(subCtx, addr, ackStream, ackQueue, sent, func() bool { return len(deliveries) == 0 })
	})
	if c.cfg.CommitStrategy == CommitStrategyAsync {
		infraWG.Add(1)
		utils.GoSafe("consumer-ack-drain", func() {
			defer infraWG.Done()
			defer cancel()
			c.drainAckResponses(subCtx, addr, ackStream, sent)
		})
	}

	var workerWG sync.WaitGroup
	workerWG.Add(c.cfg.WorkerConcurrency)
	for i := 0; i < c.cfg.WorkerConcurrency; i++ {
		utils.GoSafe("consumer-worker", func() {
			defer workerWG.Done()
			c.worker(subCtx, deliveries, ackQueue)
		})
	}

	recvErr := c.recvLoop(subCtx, addr, subscribeStream, assignmentState, deliveries)
	// A broken stream cannot drain ACKs. Stop its infrastructure before joining it;
	// the outer reconnect loop will resume from the last confirmed checkpoint.
	// Do not close ackQueue: manual-ack callers may still hold a Delivery after
	// stream shutdown, and ackSender exits via subCtx cancellation.
	cancel()

	close(deliveries)
	workerWG.Wait()
	infraWG.Wait()

	finalAssignment, joined, assigned := assignmentState.state()
	if c.cfg.OnRevoked != nil && assigned {
		c.cfg.OnRevoked(context.Background(), finalAssignment)
	}
	if c.cfg.OnLeave != nil && joined {
		c.cfg.OnLeave(context.Background(), finalAssignment)
	}

	if recvErr == nil || recvErr == io.EOF {
		return nil
	}
	return recvErr
}

// awaitAccepted waits until the server has accepted the subscription and
// returns false when the subscription ends first.
//
// A server that accepts a subscription may say so by sending the response
// header, and otherwise sends nothing before the first delivery, which can be
// a long time away. One that refuses ends the stream at once. So a stream that
// is still open after a while was accepted, provided that the node is alive:
// one that is frozen does not refuse either. It has to answer another request
// first.
func (c *Consumer) awaitAccepted(ctx context.Context, addr string, stream grpc.BidiStreamingClient[types.SubscribeRequest, types.Delivery]) bool {
	header := make(chan bool, 1)
	utils.GoSafe("consumer-accept-header", func() {
		md, err := stream.Header()
		header <- err == nil && md != nil
	})
	timer := time.NewTimer(c.acceptSettleTime)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return false
		case accepted := <-header:
			return accepted
		case <-timer.C:
		}
		if c.nodeAnswers(ctx, addr) {
			return ctx.Err() == nil
		}
		timer.Reset(c.acceptSettleTime)
	}
}

// nodeAnswers reports whether the node at addr answers a request, whatever it
// answers.
func (c *Consumer) nodeAnswers(ctx context.Context, addr string) bool {
	partitionClient, err := c.client.partitionClientForAddress(ctx, addr)
	if err != nil {
		return false
	}
	reqCtx, cancel := c.client.requestContext(ctx)
	defer cancel()
	start := time.Now()
	_, err = partitionClient.GetPartition(reqCtx, &types.GetPartitionRequest{PartitionId: max(0, c.cfg.PartitionID)})
	c.client.observeRequest("partition.get", addr, start, err)
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded, codes.Canceled:
		return false
	}
	return true
}

func (c *Consumer) recvLoop(
	ctx context.Context,
	addr string,
	stream grpc.BidiStreamingClient[types.SubscribeRequest, types.Delivery],
	assignmentState *assignmentTracker,
	out chan<- *types.Delivery,
) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		start := time.Now()
		delivery, err := stream.Recv()
		c.client.observeRequest("event.subscribe.recv", addr, start, err)
		if err != nil {
			return err
		}
		if assignmentState != nil {
			assignmentState.accept(ctx)
			assignmentState.updateFromDelivery(ctx, delivery)
		}
		if !c.received.Swap(true) && c.cfg.PartitionID >= 0 {
			c.client.noteServed(c.cfg.PartitionID, addr)
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case out <- delivery:
			c.observeState(len(out), 0)
		}
	}
}

func (c *Consumer) worker(ctx context.Context, deliveries <-chan *types.Delivery, ackQueue chan<- ackEnvelope) {
	for delivery := range deliveries {
		if ctx.Err() != nil {
			return
		}
		c.processDelivery(ctx, delivery, deliveries, ackQueue)
	}
}

func (c *Consumer) processDelivery(ctx context.Context, delivery *types.Delivery, deliveries <-chan *types.Delivery, ackQueue chan<- ackEnvelope) {
	d := Delivery{
		Event:      delivery.GetEvent(),
		Batch:      delivery.GetBatch(),
		DeliveryID: delivery.GetDeliveryId(),
		Attempt:    delivery.GetAttempt(),
	}

	defaultAck := c.buildDefaultAck(delivery, nil)
	streamCtx := ctx
	d.acker = &deliveryAcker{
		template: defaultAck,
		sendRequest: func(ctx context.Context, env ackEnvelope) error {
			if streamCtx.Err() != nil {
				return errAckStreamClosed
			}
			// With CommitStrategySync the acknowledgement returns the
			// server's answer. It used to return once it was queued.
			if c.cfg.CommitStrategy == CommitStrategySync {
				env.done = make(chan error, 1)
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-streamCtx.Done():
				return errAckStreamClosed
			case ackQueue <- env:
				c.observeState(len(deliveries), len(ackQueue))
			}
			if env.done == nil {
				return nil
			}
			// The caller's context need not end with the stream, and an
			// acknowledgement queued after the sender stopped is never
			// answered.
			select {
			case err := <-env.done:
				return err
			case <-ctx.Done():
				return ctx.Err()
			case <-streamCtx.Done():
				select {
				case err := <-env.done:
					return err
				default:
					return errAckStreamClosed
				}
			}
		},
	}
	if c.cfg.MaxPayloadBytes > 0 && deliveryPayloadBytes(delivery) > c.cfg.MaxPayloadBytes {
		if c.cfg.AckMode == AckModeAuto {
			guardErr := fmt.Errorf("delivery payload exceeds max_payload_bytes")
			ack := c.buildDefaultAck(delivery, guardErr)
			_ = d.acker.send(ctx, ack.req)
		}
		return
	}

	var err error
	func() {
		defer func() {
			if r := recover(); r != nil {
				err = fmt.Errorf("consumer handler panic: %v", r)
				c.client.observeError("consumer.worker", ErrorKindInternal, err)
			}
		}()
		err = c.handler(ctx, d)
	}()
	if c.cfg.AckMode != AckModeAuto {
		return
	}
	if d.acker.wasSent() {
		return
	}
	ack := c.buildDefaultAck(delivery, err)
	_ = d.acker.send(ctx, ack.req)
}

func (c *Consumer) wrapErr(op string, kind ErrorKind, err error) error {
	if c != nil && c.client != nil {
		c.client.observeError(op, kind, err)
	}
	return wrapError(op, kind, err)
}

func (c *Consumer) observeState(deliveryQueueDepth int, ackQueueDepth int) {
	if c == nil || c.client == nil || c.client.cfg.Hooks == nil {
		return
	}
	if hook, ok := c.client.cfg.Hooks.(ConsumerStateHook); ok {
		hook.OnConsumerState(deliveryQueueDepth, ackQueueDepth)
	}
}

func (c *Consumer) heartbeatLoop(ctx context.Context, assignmentState *assignmentTracker) {
	if c.cfg.OnHeartbeat == nil {
		return
	}
	select {
	case <-ctx.Done():
		return
	case <-assignmentState.accepted:
	}
	ticker := time.NewTicker(c.cfg.HeartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			c.cfg.OnHeartbeat(ctx, assignmentState.assignment())
		}
	}
}

func (c *Consumer) reconnectBackoff(attempt int) time.Duration {
	base := float64(c.cfg.ReconnectBackoff) * math.Pow(2, float64(attempt-1))
	max := float64(c.cfg.MaxReconnectBackoff)
	if base > max {
		base = max
	}
	if c.cfg.ReconnectJitter > 0 {
		delta := base * c.cfg.ReconnectJitter
		base = base - delta + rand.Float64()*(2*delta)
	}
	if base < float64(time.Millisecond) {
		base = float64(time.Millisecond)
	}
	return time.Duration(base)
}

func (c *Consumer) resolveStartOffset(ctx context.Context) int64 {
	if c.cfg.StartOffset >= 0 {
		return c.cfg.StartOffset
	}
	if !c.cfg.ResumeCheckpoint || c.cfg.CheckpointStore == nil || c.cfg.PartitionID < 0 {
		return c.cfg.StartOffset
	}
	offset, err := c.cfg.CheckpointStore.LoadOffset(ctx, c.cfg.ConsumerGroup, c.cfg.Topic, c.cfg.PartitionID)
	if err != nil || offset < 0 {
		return c.cfg.StartOffset
	}
	return offset
}
