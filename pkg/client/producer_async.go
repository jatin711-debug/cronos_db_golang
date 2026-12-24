package client

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/utils"
)

// asyncSendRequest is a unit of work queued for async producer workers.
type asyncSendRequest struct {
	ctx      context.Context  // request context for cancellation
	msg      Message          // message to publish
	callback DeliveryCallback // optional completion callback
	future   *DeliveryFuture  // optional future completed on finish
	sizeHint int64            // approximate payload size for MaxQueuedBytes accounting
}

// SendAsync publishes asynchronously and returns a future.
func (p *Producer) SendAsync(msg Message, callback DeliveryCallback) (*DeliveryFuture, error) {
	return p.SendAsyncContext(context.Background(), msg, callback)
}

// SendAsyncContext publishes asynchronously and returns a future.
func (p *Producer) SendAsyncContext(ctx context.Context, msg Message, callback DeliveryCallback) (*DeliveryFuture, error) {
	if ctx == nil {
		return nil, p.wrapErr("producer.send_async", ErrorKindValidation, fmt.Errorf("context is required"))
	}
	if p.closed.Load() {
		return nil, p.wrapErr("producer.send_async", ErrorKindValidation, fmt.Errorf("producer is closed"))
	}

	msg, err := normalizeMessage(msg, p.cfg)
	if err != nil {
		return nil, p.wrapErr("producer.send_async", ErrorKindValidation, err)
	}
	if err := validateMessage(msg); err != nil {
		return nil, p.wrapErr("producer.send_async", ErrorKindValidation, err)
	}
	sizeHint := estimateMessageBytes(msg)
	if err := p.reserveQueuedBytes(ctx, sizeHint); err != nil {
		return nil, err
	}

	future := newDeliveryFuture()
	req := asyncSendRequest{
		ctx:      ctx,
		msg:      msg,
		callback: callback,
		future:   future,
		sizeHint: sizeHint,
	}

	// Hold the read lock across the enqueue so Close (which closes stopCh then
	// takes the write lock before close(queue)) cannot close the channel out
	// from under us and cannot deadlock against a blocked enqueuer.
	p.closeMu.RLock()
	defer p.closeMu.RUnlock()
	if p.closed.Load() {
		p.releaseQueuedBytes(sizeHint)
		return nil, p.wrapErr("producer.send_async", ErrorKindValidation, fmt.Errorf("producer is closed"))
	}

	if p.cfg.BlockOnQueueFull {
		select {
		case <-ctx.Done():
			p.releaseQueuedBytes(sizeHint)
			return nil, p.wrapErr("producer.send_async", ErrorKindTimeout, ctx.Err())
		case <-p.stopCh:
			p.releaseQueuedBytes(sizeHint)
			return nil, p.wrapErr("producer.send_async", ErrorKindValidation, fmt.Errorf("producer is closed"))
		case p.queue <- req:
			p.observeState()
		}
		return future, nil
	}

	select {
	case p.queue <- req:
		p.observeState()
		return future, nil
	default:
		p.releaseQueuedBytes(sizeHint)
		return nil, p.wrapErr("producer.send_async", ErrorKindUnavailable, fmt.Errorf("async queue is full"))
	}
}

// Close flushes queued async work, waits for the callbacks of async sends to
// return and stops workers. For a bounded drain, use CloseWithContext instead.
// Called from inside such a callback it would wait for itself forever: call it
// in a new goroutine there.
func (p *Producer) Close() error {
	return p.CloseWithContext(context.Background())
}

// CloseWithContext flushes queued async work and stops workers. If the context
// expires before the queue drains, in-flight sends are canceled, remaining
// queued futures are failed with ctx.Err(), and ctx.Err() is returned. Called
// from inside a callback of an async send it always waits until then.
func (p *Producer) CloseWithContext(ctx context.Context) error {
	if !p.closed.CompareAndSwap(false, true) {
		return nil
	}
	// Close stopCh BEFORE acquiring closeMu.Lock so any SendAsyncContext
	// blocked on a full queue releases closeMu.RLock immediately.
	close(p.stopCh)

	// Take the write lock so no enqueue is mid-flight before closing the queue.
	p.closeMu.Lock()
	close(p.queue)
	p.closeMu.Unlock()

	done := make(chan struct{})
	utils.GoSafe("producer-close-wait", func() {
		defer close(done)
		p.wg.Wait()
	})

	var closeErr error
	select {
	case <-done:
		p.workerStop(nil)
	case <-ctx.Done():
		closeErr = ctx.Err()
		p.workerStop(closeErr)
	}

	p.observeState()
	return closeErr
}

func (p *Producer) worker() {
	defer p.wg.Done()
	for req := range p.queue {
		p.processAsyncRequest(req)
	}
}

func (p *Producer) processAsyncRequest(req asyncSendRequest) {
	var (
		res *SendResult
		err error
	)
	released := false
	completed := false
	defer func() {
		if r := recover(); r != nil {
			panicErr := p.wrapErr("producer.worker", ErrorKindInternal, fmt.Errorf("producer worker panic: %v", r))
			if !released {
				p.releaseQueuedBytes(req.sizeHint)
				p.observeState()
			}
			if !completed && req.future != nil {
				req.future.complete(nil, panicErr)
			}
		}
	}()

	if p.workerCtx.Err() != nil {
		err = p.wrapErr("producer.send_async", ErrorKindTimeout, context.Cause(p.workerCtx))
	} else {
		sendCtx, cancel := context.WithTimeout(req.ctx, p.client.cfg.RequestTimeout)
		stopCancel := context.AfterFunc(p.workerCtx, cancel)
		res, err = p.Send(sendCtx, req.msg)
		stopCancel()
		cancel()
	}

	p.releaseQueuedBytes(req.sizeHint)
	released = true
	p.observeState()
	if req.future != nil {
		req.future.complete(res, err)
	}
	completed = true
	if req.callback != nil {
		req.callback(res, err)
	}
}

func (p *Producer) reserveQueuedBytes(ctx context.Context, n int64) error {
	if n <= 0 || p.cfg.MaxQueuedBytes <= 0 {
		return nil
	}
	if n > p.cfg.MaxQueuedBytes {
		return p.wrapErr("producer.send_async", ErrorKindValidation, fmt.Errorf("message size (%d) exceeds max_queued_bytes (%d)", n, p.cfg.MaxQueuedBytes))
	}

	tryReserve := func() bool {
		for {
			current := p.queuedBytes.Load()
			next := current + n
			if next > p.cfg.MaxQueuedBytes {
				return false
			}
			if p.queuedBytes.CompareAndSwap(current, next) {
				return true
			}
		}
	}

	if tryReserve() {
		p.observeState()
		return nil
	}
	if !p.cfg.BlockOnQueueFull {
		return p.wrapErr("producer.send_async", ErrorKindUnavailable, fmt.Errorf("async queued bytes limit exceeded"))
	}

	ticker := time.NewTicker(2 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return p.wrapErr("producer.send_async", ErrorKindTimeout, ctx.Err())
		case <-p.stopCh:
			return p.wrapErr("producer.send_async", ErrorKindValidation, fmt.Errorf("producer is closed"))
		case <-ticker.C:
			if p.closed.Load() {
				return p.wrapErr("producer.send_async", ErrorKindValidation, fmt.Errorf("producer is closed"))
			}
			if tryReserve() {
				p.observeState()
				return nil
			}
		}
	}
}

func (p *Producer) releaseQueuedBytes(n int64) {
	if n <= 0 || p.cfg.MaxQueuedBytes <= 0 {
		return
	}
	for {
		current := p.queuedBytes.Load()
		next := current - n
		if next < 0 {
			next = 0
		}
		if p.queuedBytes.CompareAndSwap(current, next) {
			p.observeState()
			return
		}
	}
}

// DeliveryFuture is returned by async sends for later awaiting.
// DeliveryFuture is completed when an async Send finishes (success or error).
// Wait blocks until completion or context cancellation and is safe to call
// repeatedly or concurrently.
type DeliveryFuture struct {
	once   sync.Once     // ensures complete runs at most once
	done   chan struct{} // closed once result and err are written
	result *SendResult
	err    error
}

func newDeliveryFuture() *DeliveryFuture {
	return &DeliveryFuture{
		done: make(chan struct{}),
	}
}

func (f *DeliveryFuture) complete(result *SendResult, err error) {
	f.once.Do(func() {
		f.result = result
		f.err = err
		close(f.done)
	})
}

// Wait blocks until async send completion or context cancellation.
func (f *DeliveryFuture) Wait(ctx context.Context) (*SendResult, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-f.done:
		return f.result, f.err
	}
}
