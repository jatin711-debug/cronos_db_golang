package client

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/client/internal/circuitbreaker"
	"github.com/jatin711-debug/cronos_db_golang/pkg/client/internal/errs"
	"github.com/jatin711-debug/cronos_db_golang/pkg/client/internal/hedging"
	"github.com/jatin711-debug/cronos_db_golang/pkg/client/internal/retry"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"github.com/jatin711-debug/cronos_db_golang/pkg/utils"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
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
//
// The answer to a request can be lost after the server stored the event. When
// Send then tries again and hears that the message ID is a duplicate, the event
// is stored and Send succeeds, with SendResult.Offset -1 because the server does
// not say where.
func (p *Producer) Send(ctx context.Context, msg Message) (*SendResult, error) {
	return p.send(ctx, msg, &sentRequests{})
}

// send publishes one message. sent holds what is known about the requests
// already made for it.
func (p *Producer) send(ctx context.Context, msg Message, sent *sentRequests) (*SendResult, error) {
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
		if attempt > 0 && !p.backOff(ctx, attempt) {
			return nil, p.wrapErr("producer.send", ErrorKindTimeout, ctx.Err())
		}

		partitionID, route, err := p.resolveRouteForMessage(ctx, msg)
		if err != nil {
			lastErr = err
			continue
		}
		pub := &publication{
			msg:            msg,
			event:          toProtoEvent(msg, partitionID),
			partitionID:    partitionID,
			leaderID:       route.LeaderID,
			allowDuplicate: p.cfg.DefaultAllowDuplicate || msg.AllowDuplicate,
			sent:           sent,
		}
		candidates := route.CandidateAddresses
		if len(candidates) == 0 {
			break
		}

		pending := false
		if attempt == 0 && p.cfg.Hedging.Enabled && len(candidates) > 1 {
			var outcome publishOutcome
			outcome, candidates = p.publishHedged(ctx, pub, candidates)
			if outcome.final() {
				return outcome.result, outcome.err
			}
			lastErr, pending = outcome.err, outcome.verdict == publishPending
		}
		for _, addr := range candidates {
			if pending {
				// The event is with the node that said so. Another would
				// only refuse it.
				break
			}
			if ctx.Err() != nil {
				break
			}
			outcome := p.publishTo(ctx, pub, addr)
			if outcome.final() {
				return outcome.result, outcome.err
			}
			lastErr, pending = outcome.err, outcome.verdict == publishPending
		}
		if ctx.Err() != nil {
			return nil, p.wrapErr("producer.send", ErrorKindTimeout, ctx.Err())
		}
	}

	if lastErr == nil {
		lastErr = fmt.Errorf("publish failed after %d attempts", p.cfg.RetryPolicy.MaxAttempts)
	}
	return nil, p.wrapErr("producer.send", exhaustedErrorKind(lastErr), lastErr)
}

// backOff waits before the given attempt. It returns false when ctx ended.
func (p *Producer) backOff(ctx context.Context, attempt int) bool {
	timer := time.NewTimer(p.cfg.RetryPolicy.Backoff(attempt))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// publishHedged publishes to the first candidate and, while it does not answer,
// to the next ones as HedgingPolicy says. It returns the outcome and the
// candidates that were not asked.
func (p *Producer) publishHedged(ctx context.Context, pub *publication, candidates []string) (publishOutcome, []string) {
	outcomes := make([]publishOutcome, len(candidates))
	var next atomic.Int32
	outcome, err := hedging.Do(ctx, p.cfg.Hedging, func(hctx context.Context) (publishOutcome, error) {
		i := int(next.Add(1) - 1)
		if i >= len(candidates) {
			return publishOutcome{}, errNoHedgeCandidate
		}
		outcomes[i] = p.publishTo(hctx, pub, candidates[i])
		if outcomes[i].final() {
			// Nothing another node could say would change it.
			return outcomes[i], nil
		}
		return outcomes[i], outcomes[i].err
	})
	if err == nil {
		return outcome, nil
	}
	// All requests have ended without settling it. The first one went to the
	// node that should lead the partition, so its reason counts, unless
	// another holds the event.
	asked := min(int(next.Load()), len(candidates))
	outcome = outcomes[0]
	for _, other := range outcomes[1:asked] {
		if other.verdict == publishPending {
			outcome = other
		}
	}
	return outcome, candidates[asked:]
}

var errNoHedgeCandidate = errors.New("no node left to hedge to")

// publication is one message on its way to the leader of its partition.
type publication struct {
	msg            Message
	event          *types.Event
	partitionID    int32
	leaderID       string
	allowDuplicate bool
	sent           *sentRequests
}

// result is what Send returns for a stored event.
func (pub *publication) result(addr string) *SendResult {
	return &SendResult{
		MessageID:   pub.msg.MessageID,
		Topic:       pub.msg.Topic,
		PartitionID: pub.partitionID,
		Offset:      -1,
		ScheduleTS:  pub.event.GetScheduleTs(),
		NodeAddress: addr,
		LeaderID:    pub.leaderID,
	}
}

// sentRequests is what one Send or SendBatch knows about the requests it has
// made for the same events. One that got no answer may have stored them, and
// the server then calls the next one a duplicate.
type sentRequests struct {
	mu         sync.Mutex
	open       int  // requests that wait for their answer
	unanswered bool // a request ended without an answer, or with an unclear one
}

func (s *sentRequests) begin() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.open++
}

func (s *sentRequests) end(answered bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.open--
	s.unanswered = s.unanswered || !answered
}

// mayHaveStored reports whether one of the requests may have stored the events
// without the caller having heard of it.
func (s *sentRequests) mayHaveStored() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.unanswered || s.open > 0
}

// publishVerdict says what a node's answer to a publish, or the lack of one,
// means for the publish.
type publishVerdict int

const (
	publishRetry   publishVerdict = iota // another node or a later attempt may take the event
	publishPending                       // the node is still storing it for an earlier request
	publishStored                        // the event is stored
	publishRefused                       // no node will take it
)

// publishOutcome is the result of publishing to one node.
type publishOutcome struct {
	verdict publishVerdict
	result  *SendResult // set when stored
	err     error       // set otherwise; what Send returns when refused
}

func (o publishOutcome) final() bool {
	return o.verdict == publishStored || o.verdict == publishRefused
}

// publishTo publishes an event to one node and says what came of it.
func (p *Producer) publishTo(ctx context.Context, pub *publication, addr string) publishOutcome {
	refused := func(kind ErrorKind, err error) publishOutcome {
		return publishOutcome{verdict: publishRefused, err: p.wrapErr("producer.send", kind, err)}
	}

	resp, err, breakerRejected := p.tryPublishWithBreaker(ctx, addr, pub)
	if breakerRejected {
		return publishOutcome{err: err}
	}
	if err != nil {
		if ctx.Err() != nil {
			// The caller has gone, or a hedged request was faster.
			return publishOutcome{err: ctx.Err()}
		}
		if errs.IsOverloaded(err) {
			// The node that leads the partition has no room. No other
			// node can take the publish, and the caller has to know
			// that this is why.
			return refused(ErrorKindOverloaded, err)
		}
		p.client.noteRefused(pub.partitionID, addr)
		// A node that does not lead the partition says so, and the
		// next candidate may be the one that does. A node that does
		// not answer is about to lose the partition, if it has not
		// yet.
		elsewhere := errs.IsLeaderRelated(err)
		if elsewhere || errs.IsTimeout(err) {
			p.client.MarkMetadataStale()
		}
		if elsewhere || errs.IsRetryable(err) {
			return publishOutcome{err: err}
		}
		return refused(publishRPCErrorKind(err), err)
	}
	if resp == nil {
		return publishOutcome{err: fmt.Errorf("nil publish response from %s", addr)}
	}
	if resp.GetSuccess() {
		p.client.noteServed(pub.partitionID, addr)
		result := pub.result(addr)
		result.PartitionID = resp.GetPartitionId()
		result.Offset = resp.GetOffset()
		result.Term = resp.GetTerm()
		result.ScheduleTS = resp.GetScheduleTs()
		return publishOutcome{verdict: publishStored, result: result}
	}

	err = errors.New(resp.GetError())
	if isLeaderRelatedMessage(resp.GetError()) {
		p.client.noteRefused(pub.partitionID, addr)
		p.client.MarkMetadataStale()
		return publishOutcome{err: err}
	}
	// A duplicate of a request this very call made is the event it is meant to
	// publish. Without such a request it is somebody else's.
	if pub.sent.mayHaveStored() {
		switch {
		case resp.GetError() == duplicateAcceptedText:
			p.client.noteServed(pub.partitionID, addr)
			return publishOutcome{verdict: publishStored, result: pub.result(addr)}
		case duplicateInProgress(resp.GetError()):
			p.client.noteServed(pub.partitionID, addr)
			return publishOutcome{verdict: publishPending, err: err}
		}
	}
	return refused(publishResponseKind(resp), err)
}

// duplicateAcceptedText is the whole of a server's answer to a publish of a
// message ID it has accepted. Any other text about a duplicate says that the
// outcome of the earlier publish is open.
const duplicateAcceptedText = "duplicate message_id"

// duplicateInProgress reports whether a server refused a publish because an
// earlier one with the same message ID is still being made.
func duplicateInProgress(message string) bool {
	return strings.HasPrefix(message, duplicateAcceptedText) && strings.Contains(message, "still in progress")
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
func (p *Producer) tryPublish(ctx context.Context, addr string, pub *publication) (*types.PublishResponse, error) {
	client, err := p.client.eventClientForAddress(ctx, addr)
	if err != nil {
		return nil, err
	}
	reqCtx, cancel := p.client.requestContext(ctx)
	defer cancel()
	var node peer.Peer
	pub.sent.begin()
	start := time.Now()
	resp, err := client.Publish(reqCtx, &types.PublishRequest{
		Event:          pub.event,
		AllowDuplicate: pub.allowDuplicate,
	}, grpc.Peer(&node))
	// Preserve the standard context cause when gRPC encodes cancellation as
	// a status error, so callers and the circuit breaker can recognize it.
	if err != nil && reqCtx.Err() != nil {
		err = reqCtx.Err()
	}
	if err != nil {
		pub.sent.end(answeredOrNotSent(err, node))
	} else {
		// A leader that steps down while it replicates an event says so in a
		// response, with the event in its log.
		steppedDown := !resp.GetSuccess() && isLeaderRelatedMessage(resp.GetError()) &&
			(resp.GetErrorCode() == int32(codes.Internal) || resp.GetErrorCode() == int32(codes.Unavailable))
		pub.sent.end(!steppedDown)
	}
	p.client.observeRequest("event.publish", addr, start, err)
	return resp, err
}

// answeredOrNotSent reports whether a failed publish cannot have stored
// anything: the node refused it before looking at the events, or the request
// never left. gRPC names the peer of every request that got a connection.
func answeredOrNotSent(err error, node peer.Peer) bool {
	return node.Addr == nil || errs.IsLeaderRelated(err) || errs.IsOverloaded(err)
}

// tryPublishWithBreaker checks the per-address circuit breaker, executes the
// publish, and records the outcome on the breaker. It returns the response,
// the raw error, and a boolean indicating whether the breaker itself rejected
// the request (so callers can classify it as a transient retryable failure).
func (p *Producer) tryPublishWithBreaker(ctx context.Context, addr string, pub *publication) (*types.PublishResponse, error, bool) {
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
	resp, err := p.tryPublish(ctx, addr, pub)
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
// BatchSendResult.Error. An event that the server calls a duplicate after a
// request of the same SendBatch got no answer was stored by that request: it
// counts as published, as it does for Send.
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
		sent := &sentRequests{}
		resp, servedBy, fatalErr := p.publishBatchTo(ctx, group.partitionID, group.candidates, group.events, group.allowDuplicate, sent)
		// The server may still be storing the events for a request that got no
		// answer. That is not the last word on them.
		for attempt := 1; attempt < p.cfg.RetryPolicy.MaxAttempts && resp.GetPublishedCount() == 0 &&
			duplicateInProgress(resp.GetError()) && sent.mayHaveStored() && p.backOff(ctx, attempt); attempt++ {
			resp, servedBy, fatalErr = p.publishBatchTo(ctx, group.partitionID, []string{servedBy}, group.events, group.allowDuplicate, sent)
		}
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
				sendRes, sendErr := p.send(ctx, msg, &sentRequests{unanswered: sent.mayHaveStored()})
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

		if sent.mayHaveStored() && resp.GetErrorCount() == 0 {
			result.PublishedCount += resp.GetPublishedCount() + resp.GetDuplicateCount()
		} else {
			result.PublishedCount += resp.GetPublishedCount()
			result.DuplicateCount += resp.GetDuplicateCount()
		}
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
func (p *Producer) publishBatchTo(ctx context.Context, partitionID int32, candidates []string, events []*types.Event, allowDuplicate bool, sent *sentRequests) (*types.PublishBatchResponse, string, error) {
	for _, addr := range candidates {
		if ctx.Err() != nil {
			return nil, "", ctx.Err()
		}
		cb := p.breakerForAddress(addr)
		if cb != nil && !cb.Allow() {
			continue
		}
		resp, err, skip := p.publishBatchCandidate(ctx, cb, addr, events, allowDuplicate, sent)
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

func (p *Producer) publishBatchCandidate(ctx context.Context, cb *circuitbreaker.CircuitBreaker, addr string, events []*types.Event, allowDuplicate bool, sent *sentRequests) (*types.PublishBatchResponse, error, bool) {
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
	var node peer.Peer
	sent.begin()
	start := time.Now()
	resp, err := client.PublishBatch(reqCtx, &types.PublishBatchRequest{
		Events:           events,
		AllowDuplicate:   allowDuplicate,
		ReturnReferences: p.cfg.ReturnReferences,
	}, grpc.Peer(&node))
	if err != nil && reqCtx.Err() != nil {
		err = reqCtx.Err()
	}
	if err != nil {
		sent.end(answeredOrNotSent(err, node))
	} else {
		// A node that does not lead the partition refuses the batch with the
		// text of a gRPC status. The other refusals in the words of a leader
		// change come from one that stepped down with the events in its log.
		sent.end(!refusedAsAWhole(resp) || strings.HasPrefix(resp.GetError(), "rpc error:"))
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
