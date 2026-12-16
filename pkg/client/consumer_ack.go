package client

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"

	"google.golang.org/grpc"
)

type ackEnvelope struct {
	req         *types.AckRequest
	partitionID int32
	topic       string
	// done receives the server's answer to req with CommitStrategySync: nil
	// when it took the acknowledgement, or why not. It is nil otherwise.
	done chan error
}

// finish reports the outcome of the acknowledgement to whoever waits for it.
func (e ackEnvelope) finish(err error) {
	if e.done != nil {
		e.done <- err
	}
}

// sentAcks is the acknowledgements of one stream that have been sent and not
// answered yet, in the order they were sent. The server answers each one, in
// order.
type sentAcks struct {
	mu   sync.Mutex
	acks []ackEnvelope
}

func (s *sentAcks) push(e ackEnvelope) {
	s.mu.Lock()
	s.acks = append(s.acks, e)
	s.mu.Unlock()
}

func (s *sentAcks) pop() (ackEnvelope, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.acks) == 0 {
		return ackEnvelope{}, false
	}
	e := s.acks[0]
	s.acks[0] = ackEnvelope{}
	s.acks = s.acks[1:]
	return e, true
}

type deliveryAcker struct {
	mu          sync.Mutex
	sent        bool
	done        chan struct{}
	sendErr     error
	template    ackEnvelope
	sendRequest func(context.Context, ackEnvelope) error
}

func (a *deliveryAcker) wasSent() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.sent
}

func (a *deliveryAcker) send(ctx context.Context, req *types.AckRequest) error {
	if req == nil {
		return fmt.Errorf("ack request is required")
	}

	a.mu.Lock()
	if a.sent {
		done := a.done
		a.mu.Unlock()
		if done != nil {
			select {
			case <-done:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		a.mu.Lock()
		err := a.sendErr
		a.mu.Unlock()
		return err
	}
	done := make(chan struct{})
	a.sent = true
	a.done = done
	a.mu.Unlock()

	env := a.template
	env.req = req
	var err error
	defer func() {
		a.mu.Lock()
		a.sendErr = err
		a.mu.Unlock()
		close(done)
	}()
	err = a.sendRequest(ctx, env)
	return err
}

func (c *Consumer) buildDefaultAck(delivery *types.Delivery, handlerErr error) ackEnvelope {
	if delivery == nil {
		return ackEnvelope{}
	}

	// The server takes an acknowledgement for the offset after the highest
	// one delivered, and refuses any other. Servers up to v0.6.0 could send a
	// batch out of offset order, so its last event is not taken for the
	// highest.
	nextOffset := int64(0)
	for _, event := range delivery.GetBatch() {
		nextOffset = max(nextOffset, event.GetOffset()+1)
	}
	if event := delivery.GetEvent(); event != nil {
		nextOffset = max(nextOffset, event.GetOffset()+1)
	}

	partitionID, topic := deliveryPartitionTopic(delivery)
	ack := &types.AckRequest{
		DeliveryId: delivery.GetDeliveryId(),
		Success:    handlerErr == nil,
		NextOffset: nextOffset,
	}
	if handlerErr != nil {
		ack.Error = handlerErr.Error()
	}
	return ackEnvelope{
		req:         ack,
		partitionID: partitionID,
		topic:       topic,
	}
}

// ackSender sends acks as the workers produce them. Async acks are held for a
// batch only while more are on their way: while deliveries wait in the
// buffer, their acks follow shortly. Once the buffer is empty (idle reports
// true) an ack is sent at once. Holding it for the flush interval then only
// keeps the server's credits taken, and a subscription whose credit window is
// smaller than a batch could take no more than one window per interval.
func (c *Consumer) ackSender(
	ctx context.Context,
	addr string,
	stream grpc.BidiStreamingClient[types.AckRequest, types.AckResponse],
	acks <-chan ackEnvelope,
	sent *sentAcks,
	idle func() bool,
) {
	batch := make([]ackEnvelope, 0, c.cfg.AckBatchSize)
	timer := time.NewTimer(c.cfg.AckFlushInterval)
	defer timer.Stop()
	// Whoever waits for an acknowledgement that cannot be sent any more is
	// told so when the stream ends.
	defer func() {
		for _, ack := range batch {
			ack.finish(errAckStreamClosed)
		}
		for {
			select {
			case ack, ok := <-acks:
				if !ok {
					return
				}
				ack.finish(errAckStreamClosed)
			default:
				return
			}
		}
	}()

	flush := func() bool {
		for i, ack := range batch {
			if ack.req == nil {
				continue
			}
			sync := c.cfg.CommitStrategy == CommitStrategySync
			if !sync {
				// Noted before it is sent: its answer can arrive first.
				sent.push(ack)
			}
			start := time.Now()
			err := stream.Send(ack.req)
			c.client.observeRequest("event.ack.send", addr, start, err)
			if err != nil {
				ack.finish(wrapError("consumer.ack", ErrorKindTransport, err))
				batch = batch[i+1:]
				return false
			}

			if sync {
				start = time.Now()
				resp, recvErr := stream.Recv()
				c.client.observeRequest("event.ack.recv", addr, start, recvErr)
				if recvErr != nil {
					ack.finish(wrapError("consumer.ack", ErrorKindTransport, recvErr))
					batch = batch[i+1:]
					return false
				}
				ack.finish(c.ackAnswered(ctx, ack, resp))
			}
		}
		batch = batch[:0]
		c.observeState(0, len(acks))
		return true
	}

	for {
		select {
		case <-ctx.Done():
			_ = flush()
			return
		case ack, ok := <-acks:
			if !ok {
				_ = flush()
				return
			}
			if ack.req == nil {
				continue
			}
			batch = append(batch, ack)
			c.observeState(0, len(acks))
			// Someone waits for the answer, or nothing else is coming soon:
			// it is not held for a batch.
			if len(batch) >= c.cfg.AckBatchSize || ack.done != nil || (len(acks) == 0 && idle != nil && idle()) {
				if !flush() {
					return
				}
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
				timer.Reset(c.cfg.AckFlushInterval)
			}
		case <-timer.C:
			if len(batch) > 0 && !flush() {
				return
			}
			timer.Reset(c.cfg.AckFlushInterval)
		}
	}
}

func (c *Consumer) drainAckResponses(
	ctx context.Context,
	addr string,
	stream grpc.BidiStreamingClient[types.AckRequest, types.AckResponse],
	sent *sentAcks,
) {
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		start := time.Now()
		resp, err := stream.Recv()
		c.client.observeRequest("event.ack.recv", addr, start, err)
		if err != nil {
			return
		}
		ack, ok := sent.pop()
		if !ok {
			if resp != nil && !resp.GetSuccess() {
				c.ackRefused(nil, resp)
			}
			continue
		}
		_ = c.ackAnswered(ctx, ack, resp)
	}
}

// errAckStreamClosed is the outcome of an acknowledgement that was not sent,
// or not answered, before its stream ended.
var errAckStreamClosed = wrapError("consumer.ack", ErrorKindTransport, errors.New("the acknowledgement stream ended before the server answered"))

// ackAnswered handles the server's answer to an acknowledgement: it saves the
// group's progress the answer reports, or reports a refusal, which it returns.
func (c *Consumer) ackAnswered(ctx context.Context, ack ackEnvelope, resp *types.AckResponse) error {
	if resp == nil {
		return wrapError("consumer.ack", ErrorKindTransport, errors.New("empty acknowledgement response"))
	}
	if !resp.GetSuccess() {
		c.ackRefused(ack.req, resp)
		return wrapError("consumer.ack", ErrorKindValidation, fmt.Errorf("acknowledgement of %s refused: %s", ack.req.GetDeliveryId(), resp.GetError()))
	}
	c.persistCheckpoint(ctx, ack, resp.GetCommittedOffset())
	return nil
}

// ackRefused reports an acknowledgement the server did not take. The delivery
// stays in flight on the server and is delivered again when it times out, so
// nothing is lost, but a consumer whose acknowledgements are all refused stops
// receiving once its credits are used up; this is how it can find out. req is
// nil when the answer comes back without saying which request it was for.
func (c *Consumer) ackRefused(req *types.AckRequest, resp *types.AckResponse) {
	err := fmt.Errorf("acknowledgement refused: %s", resp.GetError())
	if req != nil {
		err = fmt.Errorf("acknowledgement of %s refused: %s", req.GetDeliveryId(), resp.GetError())
	}
	c.client.observeError("consumer.ack", ErrorKindValidation, err)
}

// persistCheckpoint saves the group's completion floor on a partition, as the
// server reports it in the answer to an acknowledgement: every offset below
// it is complete. A consumer that resumes from a checkpoint asks for nothing
// below it.
//
// It used to save the offset after the acknowledged delivery, as soon as the
// acknowledgement was sent, or when the server reported a floor of 0. Events
// are delivered in the order of their schedule, not of their offsets, so that
// offset was routinely past unfinished events, and the server does not
// redeliver below the offset a subscription asks to start from: they were
// skipped. A floor of 0 is a floor like any other; a negative one says that
// nothing is complete and is not saved.
func (c *Consumer) persistCheckpoint(ctx context.Context, ack ackEnvelope, floor int64) {
	if c.cfg.CheckpointStore == nil || ack.partitionID < 0 || ack.topic == "" || floor < 0 {
		return
	}
	if ack.req == nil || !ack.req.GetSuccess() {
		return
	}
	_ = c.cfg.CheckpointStore.SaveOffset(ctx, c.cfg.ConsumerGroup, ack.topic, ack.partitionID, floor)
}

func deliveryPayloadBytes(d *types.Delivery) int {
	if d == nil {
		return 0
	}
	if d.GetEvent() != nil {
		return len(d.GetEvent().GetPayload())
	}
	total := 0
	for _, event := range d.GetBatch() {
		total += len(event.GetPayload())
	}
	return total
}

func deliveryPartitionTopic(delivery *types.Delivery) (int32, string) {
	if delivery == nil {
		return -1, ""
	}
	if event := delivery.GetEvent(); event != nil {
		return event.GetPartitionId(), event.GetTopic()
	}
	if batch := delivery.GetBatch(); len(batch) > 0 {
		last := batch[len(batch)-1]
		return last.GetPartitionId(), last.GetTopic()
	}
	return parsePartitionID(delivery.GetDeliveryId()), ""
}

func parsePartitionID(deliveryID string) int32 {
	parts := strings.Split(deliveryID, ":")
	if len(parts) < 2 {
		return -1
	}
	pid, err := strconv.ParseInt(parts[1], 10, 32)
	if err != nil {
		return -1
	}
	return int32(pid)
}
