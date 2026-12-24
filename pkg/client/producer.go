package client

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/client/internal/circuitbreaker"
	"github.com/jatin711-debug/cronos_db_golang/pkg/client/internal/errs"
	"github.com/jatin711-debug/cronos_db_golang/pkg/client/internal/hedging"
	"github.com/jatin711-debug/cronos_db_golang/pkg/client/internal/retry"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"github.com/jatin711-debug/cronos_db_golang/pkg/utils"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ErrCircuitOpen indicates producer circuit breaker is open.
var ErrCircuitOpen = errors.New("producer circuit breaker is open")

// Producer implements sync and async publish APIs against a CronosDB Client.
type Producer struct {
	client      *Client        // shared metadata-aware client
	cfg         ProducerConfig // resolved producer settings
	partitioner Partitioner    // partition key → partition ID

	queue       chan asyncSendRequest // async work queue
	inFlight    chan struct{}         // semaphore of size MaxInFlight
	stopCh      chan struct{}         // closed before closeMu.Lock to unblock blocked enqueuers
	closed      atomic.Bool           // true after Close begins
	queuedBytes atomic.Int64          // current queued payload bytes
	workerCtx   context.Context       // canceled when CloseWithContext times out
	workerStop  context.CancelCauseFunc
	wg          sync.WaitGroup // waits for async workers to exit
	// closeMu guards the queue-channel lifecycle: enqueue paths take RLock, Close
	// takes the write lock before close(queue). stopCh is closed before taking
	// the write lock so blocked enqueuers release RLock without deadlocking.
	closeMu sync.RWMutex
}

// NewProducer creates a producer bound to a client.
func NewProducer(client *Client, cfg ProducerConfig) (*Producer, error) {
	if client == nil {
		return nil, wrapError("producer.new", ErrorKindValidation, fmt.Errorf("client is required"))
	}
	if cfg.AsyncQueueSize <= 0 {
		cfg.AsyncQueueSize = DefaultProducerConfig().AsyncQueueSize
	}
	if cfg.AsyncWorkers <= 0 {
		cfg.AsyncWorkers = DefaultProducerConfig().AsyncWorkers
	}
	if cfg.Partitioner == nil {
		cfg.Partitioner = defaultPartitioner{}
	}
	if cfg.RetryPolicy.MaxAttempts <= 0 {
		cfg.RetryPolicy = retry.DefaultPolicy()
	}
	if cfg.MaxInFlight <= 0 {
		cfg.MaxInFlight = DefaultProducerConfig().MaxInFlight
	}
	if cfg.Codec == nil {
		cfg.Codec = DefaultProducerConfig().Codec
	}
	if cfg.MaxPayloadBytes <= 0 {
		cfg.MaxPayloadBytes = client.cfg.MaxSendMsgSize
	}
	if cfg.CircuitBreaker.Timeout <= 0 {
		cfg.CircuitBreaker.Timeout = 5 * time.Second
	}

	workerCtx, workerStop := context.WithCancelCause(context.Background())
	p := &Producer{
		client:      client,
		cfg:         cfg,
		partitioner: cfg.Partitioner,
		queue:       make(chan asyncSendRequest, cfg.AsyncQueueSize),
		inFlight:    make(chan struct{}, cfg.MaxInFlight),
		stopCh:      make(chan struct{}),
		workerCtx:   workerCtx,
		workerStop:  workerStop,
	}
	for i := 0; i < cfg.AsyncWorkers; i++ {
		p.wg.Add(1)
		utils.GoSafe("producer-worker", p.worker)
	}
	return p, nil
}

// NewProducer creates a producer from the client.
func (c *Client) NewProducer(cfg ProducerConfig) (*Producer, error) {
	return NewProducer(c, cfg)
}

// Send publishes one message synchronously. It retries leader changes and
// unreachable nodes per RetryPolicy and then returns ErrorKindLeaderChange,
// ErrorKindUnavailable, or ErrorKindTimeout when the node did not answer within
// RequestTimeout, according to the last failure. It
// returns at once, without retrying, ErrorKindOverloaded when the node is at
// capacity or a quota or publish-rate limit is used up (the event was not
// stored), and ErrorKindValidation when the server refuses the event in its
// answer: a schema validation failure, a duplicate message ID, an oversized
// payload. Classified server write/replication failures return ErrorKindInternal.
// Older servers without error_code retain the legacy ErrorKindValidation fallback.
// After a failed write the server may hold the event; a retry with the
// same MessageID finishes it rather than publishing it twice.
func (p *Producer) Send(ctx context.Context, msg Message) (*SendResult, error) {
	if err := p.acquireInFlight(ctx); err != nil {
		return nil, p.wrapErr("producer.send", ErrorKindTimeout, err)
	}
	defer p.releaseInFlight()

	msg, err := normalizeMessage(msg, p.cfg)
	if err != nil {
		return nil, p.wrapErr("producer.send", ErrorKindValidation, err)
	}
	if err := validateMessage(msg); err != nil {
		return nil, p.wrapErr("producer.send", ErrorKindValidation, err)
	}

	var lastErr error
	for attempt := 0; attempt < p.cfg.RetryPolicy.MaxAttempts; attempt++ {
		if ctx.Err() != nil {
			return nil, p.wrapErr("producer.send", ErrorKindTimeout, ctx.Err())
		}
		if attempt > 0 {
			timer := time.NewTimer(p.cfg.RetryPolicy.Backoff(attempt))
			select {
			case <-ctx.Done():
				timer.Stop()
				return nil, p.wrapErr("producer.send", ErrorKindTimeout, ctx.Err())
			case <-timer.C:
			}
		}

		partitionID, route, err := p.resolveRouteForMessage(ctx, msg)
		if err != nil {
			lastErr = err
			continue
		}

		event := toProtoEvent(msg, partitionID)
		allowDuplicate := p.cfg.DefaultAllowDuplicate || msg.AllowDuplicate
		shouldRetry := false
		startIdx := 0

		// Hedging: on first attempt with multiple addresses, try candidates in parallel.
		if attempt == 0 && p.cfg.Hedging.Enabled && len(route.CandidateAddresses) > 1 {
			type hedgeResult struct {
				resp *types.PublishResponse
				addr string
			}
			var addrIdx atomic.Int32
			hedgeRes, hedgeErr := hedging.Do[hedgeResult](ctx, p.cfg.Hedging, func(hctx context.Context) (hedgeResult, error) {
				idx := int(addrIdx.Add(1) - 1)
				if idx >= len(route.CandidateAddresses) {
					return hedgeResult{}, fmt.Errorf("exhausted hedge candidates")
				}
				addr := route.CandidateAddresses[idx]
				resp, innerErr, breakerRejected := p.tryPublishWithBreaker(hctx, addr, event, allowDuplicate)
				if breakerRejected {
					return hedgeResult{addr: addr}, innerErr
				}
				if innerErr != nil {
					if !errs.IsOverloaded(innerErr) && hctx.Err() == nil {
						p.client.noteRefused(partitionID, addr)
					}
					if errs.IsLeaderRelated(innerErr) || errs.IsTimeout(innerErr) {
						p.client.MarkMetadataStale()
					}
					return hedgeResult{addr: addr}, innerErr
				}
				if resp == nil {
					return hedgeResult{addr: addr}, fmt.Errorf("nil publish response from %s", addr)
				}
				if !resp.GetSuccess() {
					if isLeaderRelatedMessage(resp.GetError()) {
						p.client.noteRefused(partitionID, addr)
						p.client.MarkMetadataStale()
					}
					return hedgeResult{resp: resp, addr: addr}, &hedgeRefusalError{resp: resp, addr: addr}
				}
				return hedgeResult{resp: resp, addr: addr}, nil
			})
			if hedgeErr == nil && hedgeRes.resp != nil && hedgeRes.resp.GetSuccess() {
				p.client.noteServed(partitionID, hedgeRes.addr)
				return &SendResult{
					MessageID:   msg.MessageID,
					Topic:       msg.Topic,
					PartitionID: hedgeRes.resp.GetPartitionId(),
					Offset:      hedgeRes.resp.GetOffset(),
					Term:        hedgeRes.resp.GetTerm(),
					ScheduleTS:  hedgeRes.resp.GetScheduleTs(),
					NodeAddress: hedgeRes.addr,
					LeaderID:    route.LeaderID,
				}, nil
			}
			if ctx.Err() != nil {
				return nil, p.wrapErr("producer.send", ErrorKindTimeout, ctx.Err())
			}
			var refusal *hedgeRefusalError
			if errors.As(hedgeErr, &refusal) {
				lastErr = errors.New(refusal.resp.GetError())
				if !isLeaderRelatedMessage(refusal.resp.GetError()) {
					return nil, p.wrapErr("producer.send", publishResponseKind(refusal.resp), lastErr)
				}
				p.client.MarkMetadataStale()
				shouldRetry = true
			} else if hedgeErr != nil {
				lastErr = hedgeErr
				if errs.IsOverloaded(hedgeErr) {
					return nil, p.wrapErr("producer.send", ErrorKindOverloaded, hedgeErr)
				}
				elsewhere := errs.IsLeaderRelated(hedgeErr)
				if elsewhere || errs.IsTimeout(hedgeErr) {
					p.client.MarkMetadataStale()
				}
				if elsewhere || errs.IsRetryable(hedgeErr) || errors.Is(hedgeErr, ErrCircuitOpen) {
					shouldRetry = true
				} else {
					return nil, p.wrapErr("producer.send", publishRPCErrorKind(hedgeErr), hedgeErr)
				}
			}
			// Do not re-hit candidates already attempted during hedging.
			startIdx = int(addrIdx.Load())
			if startIdx > len(route.CandidateAddresses) {
				startIdx = len(route.CandidateAddresses)
			}
		}

		// Normal sequential retry through remaining untried candidates.
		for _, addr := range route.CandidateAddresses[startIdx:] {
			if ctx.Err() != nil {
				return nil, p.wrapErr("producer.send", ErrorKindTimeout, ctx.Err())
			}
			resp, err, breakerRejected := p.tryPublishWithBreaker(ctx, addr, event, allowDuplicate)
			if breakerRejected {
				lastErr = err
				shouldRetry = true
				continue
			}
			if err != nil {
				if ctx.Err() != nil {
					return nil, p.wrapErr("producer.send", ErrorKindTimeout, ctx.Err())
				}
				lastErr = err
				if errs.IsOverloaded(err) {
					// The node that leads the partition has no room. No other
					// node can take the publish, and the caller has to know
					// that this is why.
					return nil, p.wrapErr("producer.send", ErrorKindOverloaded, err)
				}
				p.client.noteRefused(partitionID, addr)
				// A node that does not lead the partition says so, and the
				// next candidate may be the one that does. A node that does
				// not answer is about to lose the partition, if it has not
				// yet.
				elsewhere := errs.IsLeaderRelated(err)
				if elsewhere || errs.IsTimeout(err) {
					p.client.MarkMetadataStale()
				}
				if elsewhere || errs.IsRetryable(err) {
					shouldRetry = true
					continue
				}
				return nil, p.wrapErr("producer.send", publishRPCErrorKind(err), err)
			}
			if resp == nil {
				lastErr = fmt.Errorf("nil publish response from %s", addr)
				shouldRetry = true
				continue
			}
			if resp.GetSuccess() {
				p.client.noteServed(partitionID, addr)
				return &SendResult{
					MessageID:   msg.MessageID,
					Topic:       msg.Topic,
					PartitionID: resp.GetPartitionId(),
					Offset:      resp.GetOffset(),
					Term:        resp.GetTerm(),
					ScheduleTS:  resp.GetScheduleTs(),
					NodeAddress: addr,
					LeaderID:    route.LeaderID,
				}, nil
			}

			lastErr = errors.New(resp.GetError())
			if isLeaderRelatedMessage(resp.GetError()) {
				p.client.noteRefused(partitionID, addr)
				p.client.MarkMetadataStale()
				shouldRetry = true
				continue
			}
			return nil, p.wrapErr("producer.send", publishResponseKind(resp), lastErr)
		}

		if !shouldRetry {
			break
		}
	}

	if lastErr == nil {
		lastErr = fmt.Errorf("publish failed after %d attempts", p.cfg.RetryPolicy.MaxAttempts)
	}
	return nil, p.wrapErr("producer.send", exhaustedErrorKind(lastErr), lastErr)
}

// exhaustedErrorKind classifies the last failure of a request for which there
// is no node or attempt left.
func exhaustedErrorKind(err error) ErrorKind {
	switch {
	case errs.IsTimeout(err) || errors.Is(err, context.Canceled):
		return ErrorKindTimeout
	case errs.IsLeaderRelated(err):
		return ErrorKindLeaderChange
	default:
		return ErrorKindUnavailable
	}
}

type hedgeRefusalError struct {
	resp *types.PublishResponse
	addr string
}

func (e *hedgeRefusalError) Error() string {
	if e == nil || e.resp == nil {
		return "publish refused"
	}
	return e.resp.GetError()
}

func publishRPCErrorKind(err error) ErrorKind {
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return ErrorKindTimeout
	}
	switch status.Code(err) {
	case codes.DeadlineExceeded, codes.Canceled:
		return ErrorKindTimeout
	case codes.Internal, codes.DataLoss:
		return ErrorKindInternal
	case codes.Unauthenticated, codes.PermissionDenied:
		return ErrorKindAuth
	case codes.InvalidArgument, codes.OutOfRange:
		return ErrorKindValidation
	case codes.ResourceExhausted:
		return ErrorKindOverloaded
	default:
		return ErrorKindTransport
	}
}

func publishResponseKind(resp *types.PublishResponse) ErrorKind {
	switch codes.Code(resp.GetErrorCode()) {
	case codes.OK: // Older servers do not send a classification.
		return ErrorKindValidation
	case codes.Unavailable:
		return ErrorKindUnavailable
	case codes.ResourceExhausted:
		return ErrorKindOverloaded
	default:
		return publishRPCErrorKind(status.Error(codes.Code(resp.GetErrorCode()), resp.GetError()))
	}
}

// tryPublish sends a single publish request to the given address.
func (p *Producer) tryPublish(ctx context.Context, addr string, event *types.Event, allowDuplicate bool) (*types.PublishResponse, error) {
	client, err := p.client.eventClientForAddress(ctx, addr)
	if err != nil {
		return nil, err
	}
	reqCtx, cancel := p.client.requestContext(ctx)
	defer cancel()
	start := time.Now()
	resp, err := client.Publish(reqCtx, &types.PublishRequest{
		Event:          event,
		AllowDuplicate: allowDuplicate,
	})
	// Preserve the standard context cause when gRPC encodes cancellation as
	// a status error, so callers and the circuit breaker can recognize it.
	if err != nil && reqCtx.Err() != nil {
		err = reqCtx.Err()
	}
	p.client.observeRequest("event.publish", addr, start, err)
	return resp, err
}

// tryPublishWithBreaker checks the per-address circuit breaker, executes the
// publish, and records the outcome on the breaker. It returns the response,
// the raw error, and a boolean indicating whether the breaker itself rejected
// the request (so callers can classify it as a transient retryable failure).
func (p *Producer) tryPublishWithBreaker(ctx context.Context, addr string, event *types.Event, allowDuplicate bool) (*types.PublishResponse, error, bool) {
	cb := p.breakerForAddress(addr)
	if cb != nil && !cb.Allow() {
		return nil, p.breakerOpenError(addr), true
	}
	recorded := false
	if cb != nil {
		defer func() {
			if !recorded {
				cb.ReleaseProbe()
			}
		}()
	}
	resp, err := p.tryPublish(ctx, addr, event, allowDuplicate)
	if err != nil {
		// A node that answers that it does not lead the partition or has no
		// room is reachable and healthy. Counting that as a failure would lock
		// it out, while neither succeeding nor releasing the probe would wedge
		// a half-open breaker permanently.
		if cb != nil {
			switch {
			case errs.IsLeaderRelated(err) || errs.IsOverloaded(err):
				cb.RecordSuccess()
				recorded = true
			case ctx.Err() == nil && !errors.Is(err, context.Canceled):
				cb.RecordFailure()
				recorded = true
			}
		}
		return resp, err, false
	}
	if cb != nil {
		cb.RecordSuccess()
		recorded = true
	}
	return resp, nil, false
}

// SendBatch publishes a set of messages. Refusals of single events, including
// a node at capacity and a quota or rate limit, are not returned as an error:
// they are counted in BatchSendResult.ErrorCount, with the first reason in
// BatchSendResult.Error.
func (p *Producer) SendBatch(ctx context.Context, msgs []Message) (*BatchSendResult, error) {
	if len(msgs) == 0 {
		return &BatchSendResult{}, nil
	}

	type batchGroup struct {
		candidates     []string
		allowDuplicate bool
		partitionID    int32
		leaderID       string
		msgs           []Message
		events         []*types.Event
	}

	groupKey := func(partitionID int32, addr string, allowDuplicate bool) string {
		if allowDuplicate {
			return fmt.Sprintf("%d|%s|dup:1", partitionID, addr)
		}
		return fmt.Sprintf("%d|%s|dup:0", partitionID, addr)
	}

	groups := make(map[string]*batchGroup)
	result := &BatchSendResult{
		Results: make([]*SendResult, 0, len(msgs)),
	}

	for _, msg := range msgs {
		msg, err := normalizeMessage(msg, p.cfg)
		if err != nil {
			result.ErrorCount++
			result.noteError(err.Error())
			continue
		}
		if err := validateMessage(msg); err != nil {
			result.ErrorCount++
			result.noteError(err.Error())
			continue
		}

		partitionID, route, err := p.resolveRouteForMessage(ctx, msg)
		if ctx.Err() != nil {
			return result, p.wrapErr("producer.send_batch", ErrorKindTimeout, ctx.Err())
		}
		if err != nil || len(route.CandidateAddresses) == 0 {
			result.ErrorCount++
			if err == nil {
				err = fmt.Errorf("no node known for partition %d", partitionID)
			}
			result.noteError(err.Error())
			continue
		}

		addr := route.CandidateAddresses[0]
		allowDuplicate := p.cfg.DefaultAllowDuplicate || msg.AllowDuplicate
		key := groupKey(partitionID, addr, allowDuplicate)
		group, exists := groups[key]
		if !exists {
			group = &batchGroup{
				candidates:     route.CandidateAddresses,
				allowDuplicate: allowDuplicate,
				partitionID:    partitionID,
				leaderID:       route.LeaderID,
				msgs:           make([]Message, 0, 64),
				events:         make([]*types.Event, 0, 64),
			}
			groups[key] = group
		}
		group.msgs = append(group.msgs, msg)
		group.events = append(group.events, toProtoEvent(msg, partitionID))
	}

	for _, group := range groups {
		if ctx.Err() != nil {
			return result, p.wrapErr("producer.send_batch", ErrorKindTimeout, ctx.Err())
		}
		// An answer that says what became of the events is authoritative.
		// PublishBatch returns counts for logical duplicates and validation
		// failures; those results must not be converted into N single-event
		// RPCs. Retrying the whole batch here used to turn one duplicate into a
		// throughput collapse.
		resp, servedBy, fatalErr := p.publishBatchTo(ctx, group.partitionID, group.candidates, group.events, group.allowDuplicate)
		if fatalErr != nil {
			if ctx.Err() != nil {
				return result, p.wrapErr("producer.send_batch", ErrorKindTimeout, ctx.Err())
			}
			// Non-retryable error (overload, auth, invalid argument): do not
			// fan out into N single-event RPCs.
			result.ErrorCount += int32(len(group.msgs))
			result.noteError(fatalErr.Error())
			continue
		}
		if resp == nil {
			// No node took the batch. Sent one by one, its messages wait for
			// a leader and are retried.
			for _, msg := range group.msgs {
				sendRes, sendErr := p.Send(ctx, msg)
				if sendErr != nil {
					result.ErrorCount++
					result.noteError(sendErr.Error())
					continue
				}
				result.PublishedCount++
				result.Results = append(result.Results, sendRes)
			}
			continue
		}

		result.PublishedCount += resp.GetPublishedCount()
		result.DuplicateCount += resp.GetDuplicateCount()
		result.ErrorCount += resp.GetErrorCount()
		if resp.GetErrorCount() > 0 {
			result.noteError(resp.GetError())
		}

		// Offsets are only reliably assigned per message when every message in
		// the group was accepted (no duplicates or validation errors). In that
		// case the server returns a contiguous range [FirstOffset, LastOffset]
		// for the events in request order.
		allPublished := resp.GetPublishedCount() == int32(len(group.msgs))
		type batchRefKey struct {
			topic     string
			messageID string
		}
		references := make(map[batchRefKey][]*types.EventReference, len(resp.GetReferences()))
		for _, ref := range resp.GetReferences() {
			if ref.GetPartitionId() == group.partitionID {
				k := batchRefKey{topic: ref.GetTopic(), messageID: ref.GetMessageId()}
				references[k] = append(references[k], ref)
			}
		}
		popRef := func(topic, messageID string) (*types.EventReference, bool) {
			for _, k := range []batchRefKey{{topic: topic, messageID: messageID}, {topic: "", messageID: messageID}} {
				if q := references[k]; len(q) > 0 {
					ref := q[0]
					references[k] = q[1:]
					return ref, true
				}
			}
			return nil, false
		}
		var baseOffset int64
		if allPublished {
			baseOffset = resp.GetFirstOffset()
		}
		for i, msg := range group.msgs {
			sr := &SendResult{
				MessageID:   msg.MessageID,
				Topic:       msg.Topic,
				PartitionID: group.partitionID,
				NodeAddress: servedBy,
				ScheduleTS:  resolveScheduleTS(msg),
				LeaderID:    group.leaderID,
			}
			if allPublished {
				sr.Offset = baseOffset + int64(i)
			}
			if ref, ok := popRef(msg.Topic, msg.MessageID); ok {
				sr.Offset, sr.Term = ref.GetOffset(), ref.GetTerm()
			}
			result.Results = append(result.Results, sr)
		}
	}

	return result, nil
}

// publishBatchTo offers one partition's batch to the candidates in turn. It
// returns the first answer that says what became of the events and the address
// it came from; a non-nil fatalErr when a node returned a non-retryable error
// (overload, auth, validation, or caller context cancellation); or (nil, "", nil)
// when no candidate could take the batch for retryable/leadership reasons.
//
// A node that does not lead the partition refuses the batch as a whole,
// before it has looked at a single event, so the next node is asked. With
// three replicas on three nodes every node holds every partition and two of
// them answer this way.
func (p *Producer) publishBatchTo(ctx context.Context, partitionID int32, candidates []string, events []*types.Event, allowDuplicate bool) (*types.PublishBatchResponse, string, error) {
	for _, addr := range candidates {
		if ctx.Err() != nil {
			return nil, "", ctx.Err()
		}
		cb := p.breakerForAddress(addr)
		if cb != nil && !cb.Allow() {
			continue
		}
		resp, err, skip := p.publishBatchCandidate(ctx, cb, addr, events, allowDuplicate)
		if skip {
			continue
		}
		if err != nil && ctx.Err() != nil {
			return nil, "", ctx.Err()
		}

		switch {
		case err == nil && resp != nil && !refusedAsAWhole(resp):
			if resp.GetPublishedCount() > 0 {
				p.client.noteServed(partitionID, addr)
			}
			return resp, addr, nil
		case err != nil && errs.IsOverloaded(err):
			// Healthy leader is at capacity; do not forget it or fan out.
			return nil, "", err
		case err != nil && !errs.IsLeaderRelated(err) && !errs.IsRetryable(err):
			// Another node would say the same; do not fan out.
			return nil, "", err
		}
		p.client.noteRefused(partitionID, addr)
		p.client.MarkMetadataStale()
	}
	return nil, "", nil
}

func (p *Producer) publishBatchCandidate(ctx context.Context, cb *circuitbreaker.CircuitBreaker, addr string, events []*types.Event, allowDuplicate bool) (*types.PublishBatchResponse, error, bool) {
	recorded := false
	if cb != nil {
		defer func() {
			if !recorded {
				cb.ReleaseProbe()
			}
		}()
	}
	client, err := p.client.eventClientForAddress(ctx, addr)
	if err != nil {
		// A caller that stops waiting for a connection says nothing about
		// the node.
		if cb != nil && ctx.Err() == nil {
			cb.RecordFailure()
			recorded = true
		}
		return nil, err, true
	}
	if err := p.acquireInFlight(ctx); err != nil {
		return nil, err, false
	}
	reqCtx, cancel := p.client.requestContext(ctx)
	start := time.Now()
	resp, err := client.PublishBatch(reqCtx, &types.PublishBatchRequest{
		Events:           events,
		AllowDuplicate:   allowDuplicate,
		ReturnReferences: p.cfg.ReturnReferences,
	})
	if err != nil && reqCtx.Err() != nil {
		err = reqCtx.Err()
	}
	cancel()
	p.releaseInFlight()
	p.client.observeRequest("event.publish_batch", addr, start, err)

	if err != nil {
		if cb != nil {
			switch {
			case errs.IsLeaderRelated(err) || errs.IsOverloaded(err):
				cb.RecordSuccess()
				recorded = true
			case ctx.Err() == nil && !errors.Is(err, context.Canceled):
				cb.RecordFailure()
				recorded = true
			}
		}
	} else if cb != nil {
		cb.RecordSuccess()
		recorded = true
	}
	return resp, err, false
}

// refusedAsAWhole reports whether a node turned a batch away because it does
// not serve the partition, as opposed to having processed its events.
func refusedAsAWhole(resp *types.PublishBatchResponse) bool {
	return resp.GetPublishedCount() == 0 && resp.GetDuplicateCount() == 0 &&
		resp.GetErrorCount() > 0 && isLeaderRelatedMessage(resp.GetError())
}

func (p *Producer) resolveRouteForMessage(ctx context.Context, msg Message) (int32, *Route, error) {
	if msg.PartitionID != nil {
		route, err := p.client.RouteForPartitionContext(ctx, *msg.PartitionID)
		return *msg.PartitionID, route, err
	}

	key := msg.PartitionKey
	if key == "" {
		key = msg.Meta["partition_key"]
	}
	if key == "" {
		key = msg.MessageID
	}

	partitions := p.client.metadata.PartitionCount()
	if partitions <= 0 {
		partitions = p.client.cfg.PartitionCount
	}
	if partitions <= 0 {
		return 0, nil, fmt.Errorf("partition count unavailable")
	}

	partitionID, err := p.partitioner.Partition(key, partitions)
	if err != nil {
		return 0, nil, err
	}
	route, err := p.client.RouteForPartitionContext(ctx, partitionID)
	return partitionID, route, err
}

func isLeaderRelatedMessage(message string) bool {
	return errs.IsLeaderRelatedMessage(message)
}

func (p *Producer) breakerForAddress(addr string) *circuitbreaker.CircuitBreaker {
	if p.client == nil || p.client.breakerMgr == nil {
		return nil
	}
	return p.client.breakerMgr.ForAddress(addr)
}

func (p *Producer) breakerOpenError(addr string) error {
	return p.wrapErr("producer.send", ErrorKindUnavailable, fmt.Errorf("%w: %s", ErrCircuitOpen, addr))
}

func (p *Producer) wrapErr(op string, kind ErrorKind, err error) error {
	if p != nil && p.client != nil {
		p.client.observeError(op, kind, err)
	}
	return wrapError(op, kind, err)
}

func (p *Producer) observeState() {
	if p == nil || p.client == nil || p.client.cfg.Hooks == nil {
		return
	}
	if hook, ok := p.client.cfg.Hooks.(ProducerStateHook); ok {
		hook.OnProducerState(len(p.queue), p.queuedBytes.Load(), len(p.inFlight))
	}
}

func (p *Producer) acquireInFlight(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case p.inFlight <- struct{}{}:
		p.observeState()
		return nil
	}
}

func (p *Producer) releaseInFlight() {
	select {
	case <-p.inFlight:
		p.observeState()
	default:
	}
}
