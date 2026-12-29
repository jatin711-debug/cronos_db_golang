package client

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/client/internal/circuitbreaker"
	"github.com/jatin711-debug/cronos_db_golang/pkg/client/internal/hedging"
	"github.com/jatin711-debug/cronos_db_golang/pkg/client/internal/retry"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type auditFuncEventServer struct {
	types.UnimplementedEventServiceServer
	publishFn      func(context.Context, *types.PublishRequest) (*types.PublishResponse, error)
	publishBatchFn func(context.Context, *types.PublishBatchRequest) (*types.PublishBatchResponse, error)
	subscribeFn    func(grpc.BidiStreamingServer[types.SubscribeRequest, types.Delivery]) error
	ackFn          func(grpc.BidiStreamingServer[types.AckRequest, types.AckResponse]) error
	replayFn       func(*types.ReplayRequest, grpc.ServerStreamingServer[types.ReplayEvent]) error
}

func (s *auditFuncEventServer) Publish(ctx context.Context, req *types.PublishRequest) (*types.PublishResponse, error) {
	if s.publishFn != nil {
		return s.publishFn(ctx, req)
	}
	return &types.PublishResponse{Success: true, PartitionId: 0, Offset: 1}, nil
}

func (s *auditFuncEventServer) PublishBatch(ctx context.Context, req *types.PublishBatchRequest) (*types.PublishBatchResponse, error) {
	if s.publishBatchFn != nil {
		return s.publishBatchFn(ctx, req)
	}
	return &types.PublishBatchResponse{Success: true, PublishedCount: int32(len(req.Events))}, nil
}

func (s *auditFuncEventServer) Subscribe(stream grpc.BidiStreamingServer[types.SubscribeRequest, types.Delivery]) error {
	if s.subscribeFn != nil {
		return s.subscribeFn(stream)
	}
	return status.Error(codes.Unimplemented, "not implemented")
}

func (s *auditFuncEventServer) Ack(stream grpc.BidiStreamingServer[types.AckRequest, types.AckResponse]) error {
	if s.ackFn != nil {
		return s.ackFn(stream)
	}
	return status.Error(codes.Unimplemented, "not implemented")
}

func (s *auditFuncEventServer) Replay(req *types.ReplayRequest, stream grpc.ServerStreamingServer[types.ReplayEvent]) error {
	if s.replayFn != nil {
		return s.replayFn(req, stream)
	}
	return status.Error(codes.Unimplemented, "not implemented")
}

type auditDynamicPartitionServer struct {
	types.UnimplementedPartitionServiceServer
	mu         sync.Mutex
	partitions []*types.PartitionInfo
}

func (s *auditDynamicPartitionServer) ListPartitions(context.Context, *types.ListPartitionsRequest) (*types.ListPartitionsResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*types.PartitionInfo, len(s.partitions))
	copy(out, s.partitions)
	return &types.ListPartitionsResponse{Partitions: out}, nil
}

func TestProducer_HedgingIgnoresFollowerSuccessFalseAndSucceedsOnLeader(t *testing.T) {
	// Node 1 responds immediately with Success=false ("not leader").
	// Node 2 (the real leader) responds after a short delay with Success=true.
	// Hedging must not let Node 1's Success=false win the race.
	var node1Calls, node2Calls atomic.Int32
	node1 := &auditFuncEventServer{
		publishFn: func(ctx context.Context, req *types.PublishRequest) (*types.PublishResponse, error) {
			node1Calls.Add(1)
			return &types.PublishResponse{Success: false, Error: "not leader for partition 0"}, nil
		},
	}
	node2 := &auditFuncEventServer{
		publishFn: func(ctx context.Context, req *types.PublishRequest) (*types.PublishResponse, error) {
			node2Calls.Add(1)
			time.Sleep(15 * time.Millisecond)
			return &types.PublishResponse{Success: true, PartitionId: 0, Offset: 77, Term: 2}, nil
		},
	}
	partSrv := &auditDynamicPartitionServer{
		partitions: []*types.PartitionInfo{{PartitionId: 0, LeaderId: "node1"}},
	}
	addr1 := startTestEventServer(t, node1, partSrv)
	addr2 := startTestEventServer(t, node2, partSrv)

	cfg := DefaultConfig(addr1, addr2)
	cfg.NodeIDToAddress = map[string]string{"node1": addr1, "node2": addr2}
	cfg.PartitionCount = 1
	cfg.Metadata.TTL = time.Minute
	cfg.CircuitBreaker = circuitbreaker.Config{}

	cl, err := Dial(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer cl.Close()

	p, err := cl.NewProducer(ProducerConfig{
		RetryPolicy: retry.Policy{MaxAttempts: 1},
		Hedging: hedging.Policy{
			Enabled:   true,
			Delay:     5 * time.Millisecond,
			MaxHedges: 1,
		},
	})
	if err != nil {
		t.Fatalf("NewProducer: %v", err)
	}
	defer p.Close()

	res, err := p.Send(context.Background(), Message{
		MessageID:  "hedge-1",
		Topic:      "orders",
		Payload:    []byte("ok"),
		ScheduleTS: time.Now().Add(time.Second).UnixMilli(),
	})
	if err != nil {
		t.Fatalf("Send with hedging failed: %v", err)
	}
	if res.Offset != 77 || res.NodeAddress != addr2 {
		t.Fatalf("unexpected hedge result: %+v (want offset 77 on %s)", res, addr2)
	}
	if node1Calls.Load() != 1 || node2Calls.Load() != 1 {
		t.Fatalf("expected 1 call per node without sequential re-hitting, got node1=%d node2=%d", node1Calls.Load(), node2Calls.Load())
	}
}

func TestProducer_PerAttemptTimeoutFailsOverWhileCallerCancelAborts(t *testing.T) {
	// Node 1 hangs until reqCtx expires (RequestTimeout=80ms).
	// Node 2 succeeds immediately.
	node1 := &auditFuncEventServer{
		publishFn: func(ctx context.Context, req *types.PublishRequest) (*types.PublishResponse, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}
	node2 := &auditFuncEventServer{
		publishFn: func(ctx context.Context, req *types.PublishRequest) (*types.PublishResponse, error) {
			return &types.PublishResponse{Success: true, PartitionId: 0, Offset: 99}, nil
		},
	}
	partSrv := &auditDynamicPartitionServer{
		partitions: []*types.PartitionInfo{{PartitionId: 0, LeaderId: "node1"}},
	}
	addr1 := startTestEventServer(t, node1, partSrv)
	addr2 := startTestEventServer(t, node2, partSrv)

	cfg := DefaultConfig(addr1, addr2)
	cfg.NodeIDToAddress = map[string]string{"node1": addr1, "node2": addr2}
	cfg.PartitionCount = 1
	cfg.RequestTimeout = 80 * time.Millisecond
	cfg.Metadata.TTL = time.Minute
	cfg.CircuitBreaker = circuitbreaker.Config{}

	cl, err := Dial(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer cl.Close()

	p, err := cl.NewProducer(ProducerConfig{
		RetryPolicy: retry.Policy{MaxAttempts: 1},
	})
	if err != nil {
		t.Fatalf("NewProducer: %v", err)
	}
	defer p.Close()

	// Caller ctx has no deadline -> per-attempt RequestTimeout fires on node1, must fail over to node2.
	res, err := p.Send(context.Background(), Message{
		MessageID:  "timeout-failover",
		Topic:      "orders",
		Payload:    []byte("ok"),
		ScheduleTS: time.Now().Add(time.Second).UnixMilli(),
	})
	if err != nil {
		t.Fatalf("expected failover after per-attempt RequestTimeout, got %v", err)
	}
	if res.NodeAddress != addr2 || res.Offset != 99 {
		t.Fatalf("unexpected result: %+v", res)
	}

	// Pre-canceled caller ctx must abort immediately with ErrorKindTimeout.
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = p.Send(canceledCtx, Message{
		MessageID:  "caller-canceled",
		Topic:      "orders",
		Payload:    []byte("ok"),
		ScheduleTS: time.Now().Add(time.Second).UnixMilli(),
	})
	var typed *Error
	if !errors.As(err, &typed) || typed.Kind != ErrorKindTimeout || !errors.Is(err, context.Canceled) {
		t.Fatalf("expected ErrorKindTimeout wrapping context.Canceled, got %v", err)
	}
}

func TestConsumer_ManualAckAfterStreamCloseNoPanicAndNoDeadlock(t *testing.T) {
	deliveryCh := make(chan Delivery, 1)
	streamClosed := make(chan struct{})

	srv := &auditFuncEventServer{
		subscribeFn: func(stream grpc.BidiStreamingServer[types.SubscribeRequest, types.Delivery]) error {
			if _, err := stream.Recv(); err != nil {
				return err
			}
			if err := stream.Send(&types.Delivery{
				DeliveryId: "d-manual-1",
				Attempt:    1,
				Event:      &types.Event{MessageId: "m1", Topic: "orders", PartitionId: 0, Offset: 10, Payload: []byte("hi")},
			}); err != nil {
				return err
			}
			// Wait until handler captures delivery, then kill the stream.
			<-streamClosed
			return status.Error(codes.Unavailable, "stream dropped")
		},
		ackFn: func(stream grpc.BidiStreamingServer[types.AckRequest, types.AckResponse]) error {
			<-stream.Context().Done()
			return stream.Context().Err()
		},
	}
	partSrv := &auditDynamicPartitionServer{
		partitions: []*types.PartitionInfo{{PartitionId: 0, LeaderId: "node1"}},
	}
	addr := startTestEventServer(t, srv, partSrv)

	cl, err := Dial(context.Background(), DefaultConfig(addr))
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer cl.Close()

	cfg := DefaultConsumerConfig("orders", "g1")
	cfg.PartitionID = 0
	cfg.AckMode = AckModeManual
	cfg.AckQueueSize = 1

	co, err := NewConsumer(cl, cfg, func(_ context.Context, d Delivery) error {
		deliveryCh <- d
		return nil
	})
	if err != nil {
		t.Fatalf("NewConsumer: %v", err)
	}

	done := make(chan error, 1)
	go func() { done <- co.consumeFromNode(context.Background(), addr) }()

	var captured Delivery
	select {
	case captured = <-deliveryCh:
	case <-time.After(2 * time.Second):
		t.Fatal("did not receive delivery")
	}

	close(streamClosed)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("consumeFromNode did not return after stream drop")
	}

	// Late manual ack after stream shutdown must NOT panic (send on closed channel) and must return errAckStreamClosed.
	ackErr := captured.AckSuccess(context.Background())
	if !errors.Is(ackErr, errAckStreamClosed) {
		t.Fatalf("expected errAckStreamClosed after stream shutdown, got %v", ackErr)
	}
}

func TestProducer_CloseWithContextUnblocksFullQueueAndCancelsWorkers(t *testing.T) {
	unblockServer := make(chan struct{})
	srv := &auditFuncEventServer{
		publishFn: func(ctx context.Context, req *types.PublishRequest) (*types.PublishResponse, error) {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-unblockServer:
				return &types.PublishResponse{Success: true, PartitionId: 0, Offset: 1}, nil
			}
		},
	}
	partSrv := &auditDynamicPartitionServer{
		partitions: []*types.PartitionInfo{{PartitionId: 0, LeaderId: "node1"}},
	}
	addr := startTestEventServer(t, srv, partSrv)

	cfg := DefaultConfig(addr)
	cfg.RequestTimeout = 10 * time.Second
	cl, err := Dial(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer cl.Close()

	p, err := cl.NewProducer(ProducerConfig{
		AsyncQueueSize:   1,
		AsyncWorkers:     1,
		BlockOnQueueFull: true,
		RetryPolicy:      retry.Policy{MaxAttempts: 1},
	})
	if err != nil {
		t.Fatalf("NewProducer: %v", err)
	}

	msg := Message{MessageID: "m", Topic: "orders", Payload: []byte("abc"), ScheduleTS: time.Now().Add(time.Second).UnixMilli()}
	// 1st is picked up by the single worker (blocks in server).
	f1, err := p.SendAsync(msg, nil)
	if err != nil {
		t.Fatalf("SendAsync 1: %v", err)
	}
	// Give worker a moment to dequeue msg 1, then fill buffer of size 1.
	time.Sleep(25 * time.Millisecond)
	f2, err := p.SendAsync(msg, nil)
	if err != nil {
		t.Fatalf("SendAsync 2: %v", err)
	}

	// 3rd call blocks on full queue holding closeMu.RLock.
	blockedErrCh := make(chan error, 1)
	go func() {
		_, err := p.SendAsyncContext(context.Background(), msg, nil)
		blockedErrCh <- err
	}()
	time.Sleep(25 * time.Millisecond)

	// CloseWithContext must NOT deadlock against the blocked SendAsyncContext,
	// and must return context.DeadlineExceeded when the drain timeout expires.
	closeCtx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	closeErr := p.CloseWithContext(closeCtx)
	if !errors.Is(closeErr, context.DeadlineExceeded) {
		t.Fatalf("expected CloseWithContext to return context.DeadlineExceeded, got %v", closeErr)
	}

	select {
	case err := <-blockedErrCh:
		if err == nil {
			t.Fatal("expected blocked SendAsyncContext to fail when producer closed")
		}
	case <-time.After(time.Second):
		t.Fatal("blocked SendAsyncContext did not unblock on CloseWithContext")
	}

	// Both f1 (in-flight) and f2 (queued) must complete promptly via workerCtx cancellation.
	waitCtx, waitCancel := context.WithTimeout(context.Background(), time.Second)
	defer waitCancel()
	if _, err := f1.Wait(waitCtx); err == nil {
		t.Fatal("expected f1 to fail on CloseWithContext timeout")
	}
	if _, err := f2.Wait(waitCtx); err == nil {
		t.Fatal("expected f2 to fail on CloseWithContext timeout")
	}
	close(unblockServer)
}

func TestClient_RouteForPartitionRefreshesStaleAndClearsServedOnLeaderChange(t *testing.T) {
	partSrv := &auditDynamicPartitionServer{
		partitions: []*types.PartitionInfo{{PartitionId: 0, LeaderId: "node1"}},
	}
	addr1 := startTestEventServer(t, &auditFuncEventServer{}, partSrv)
	addr2 := startTestEventServer(t, &auditFuncEventServer{}, partSrv)

	cfg := DefaultConfig(addr1, addr2)
	cfg.NodeIDToAddress = map[string]string{"node1": addr1, "node2": addr2}
	cfg.Metadata.TTL = time.Hour
	cfg.Metadata.RefreshInterval = time.Hour
	cl, err := Dial(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer cl.Close()

	// Pin served[0] = addr1 as if addr1 previously served partition 0.
	cl.noteServed(0, addr1)

	// Move leadership to node2 and mark metadata stale.
	partSrv.mu.Lock()
	partSrv.partitions = []*types.PartitionInfo{{PartitionId: 0, LeaderId: "node2"}}
	partSrv.mu.Unlock()
	cl.MarkMetadataStale()

	route, err := cl.RouteForPartition(0)
	if err != nil {
		t.Fatalf("RouteForPartition: %v", err)
	}
	if route.LeaderID != "node2" || route.PreferredAddress != addr2 {
		t.Fatalf("expected refreshed route to prefer node2 (%s), got leader=%s preferred=%s", addr2, route.LeaderID, route.PreferredAddress)
	}
}

func TestDeliveryAcker_ConcurrentAckWaitsForResult(t *testing.T) {
	release := make(chan struct{})
	wantErr := errors.New("server refused ack")
	acker := &deliveryAcker{
		sendRequest: func(ctx context.Context, env ackEnvelope) error {
			<-release
			return wantErr
		},
	}

	errCh1 := make(chan error, 1)
	errCh2 := make(chan error, 1)
	req := &types.AckRequest{DeliveryId: "d1", Success: true, NextOffset: 2}

	go func() { errCh1 <- acker.send(context.Background(), req) }()
	time.Sleep(15 * time.Millisecond)
	go func() { errCh2 <- acker.send(context.Background(), req) }()
	time.Sleep(15 * time.Millisecond)

	// Second caller must still be waiting while first send is in flight.
	select {
	case err := <-errCh2:
		t.Fatalf("second concurrent Ack returned early with %v before first send completed", err)
	default:
	}

	close(release)
	if err := <-errCh1; !errors.Is(err, wantErr) {
		t.Fatalf("caller 1 got %v, want %v", err, wantErr)
	}
	if err := <-errCh2; !errors.Is(err, wantErr) {
		t.Fatalf("caller 2 got %v, want %v", err, wantErr)
	}
}

func TestDelivery_AckSuccessUsesHighestOffsetInOutOfOrderBatch(t *testing.T) {
	var gotNextOffset int64
	d := Delivery{
		DeliveryID: "d-ooo",
		Batch: []*types.Event{
			{Offset: 10},
			{Offset: 5},
			{Offset: 8},
		},
		acker: &deliveryAcker{
			sendRequest: func(_ context.Context, env ackEnvelope) error {
				gotNextOffset = env.req.GetNextOffset()
				return nil
			},
		},
	}
	if err := d.AckSuccess(context.Background()); err != nil {
		t.Fatalf("AckSuccess: %v", err)
	}
	if gotNextOffset != 11 {
		t.Fatalf("expected NextOffset=11 for out-of-order batch [10,5,8], got %d", gotNextOffset)
	}
}

func TestProducer_SendBatchNonRetryableDoesNotFanOutAndMapsRefsByTopic(t *testing.T) {
	var singleCalls atomic.Int32
	var batchCalls atomic.Int32
	overloaded := atomic.Bool{}
	overloaded.Store(true)

	srv := &auditFuncEventServer{
		publishFn: func(ctx context.Context, req *types.PublishRequest) (*types.PublishResponse, error) {
			singleCalls.Add(1)
			return &types.PublishResponse{Success: true}, nil
		},
		publishBatchFn: func(ctx context.Context, req *types.PublishBatchRequest) (*types.PublishBatchResponse, error) {
			batchCalls.Add(1)
			if overloaded.Load() {
				return nil, status.Error(codes.ResourceExhausted, "partition overloaded")
			}
			refs := make([]*types.EventReference, 0, len(req.Events))
			for i, ev := range req.Events {
				refs = append(refs, &types.EventReference{
					PartitionId: 0,
					Topic:       ev.GetTopic(),
					MessageId:   ev.GetMessageId(),
					Offset:      int64(100 + i),
					Term:        int64(5 + i),
				})
			}
			return &types.PublishBatchResponse{
				Success:        true,
				PublishedCount: int32(len(req.Events)),
				FirstOffset:    100,
				LastOffset:     int64(100 + len(req.Events) - 1),
				References:     refs,
			}, nil
		},
	}
	partSrv := &auditDynamicPartitionServer{
		partitions: []*types.PartitionInfo{{PartitionId: 0, LeaderId: "node1"}},
	}
	addr := startTestEventServer(t, srv, partSrv)

	cfg := DefaultConfig(addr)
	cfg.CircuitBreaker = circuitbreaker.Config{FailureThreshold: 1, SuccessThreshold: 1, Timeout: time.Minute}
	cl, err := Dial(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer cl.Close()

	p, err := cl.NewProducer(ProducerConfig{ReturnReferences: true})
	if err != nil {
		t.Fatalf("NewProducer: %v", err)
	}
	defer p.Close()

	ts := time.Now().Add(time.Second).UnixMilli()
	msgs := []Message{
		{MessageID: "same-id", Topic: "topic-a", Payload: []byte("a"), ScheduleTS: ts},
		{MessageID: "same-id", Topic: "topic-b", Payload: []byte("b"), ScheduleTS: ts},
	}

	// 1) Overloaded batch must NOT fan out to single Publish RPCs and must NOT trip the circuit breaker.
	res, err := p.SendBatch(context.Background(), msgs)
	if err != nil {
		t.Fatalf("SendBatch overloaded returned unexpected error: %v", err)
	}
	if res.ErrorCount != 2 {
		t.Fatalf("expected ErrorCount=2, got %d", res.ErrorCount)
	}
	if singleCalls.Load() != 0 {
		t.Fatalf("SendBatch fanned out into %d single Publish RPCs on ResourceExhausted", singleCalls.Load())
	}
	if !p.breakerForAddress(addr).Allow() {
		t.Fatal("ResourceExhausted on PublishBatch should not trip circuit breaker")
	}

	// 2) Same MessageID on two topics must map distinct Offset/Term references accurately.
	overloaded.Store(false)
	res, err = p.SendBatch(context.Background(), msgs)
	if err != nil {
		t.Fatalf("SendBatch success: %v", err)
	}
	if len(res.Results) != 2 {
		t.Fatalf("expected 2 results, got %d", len(res.Results))
	}
	if res.Results[0].Topic != "topic-a" || res.Results[0].Offset != 100 || res.Results[0].Term != 5 {
		t.Fatalf("unexpected topic-a result: %+v", res.Results[0])
	}
	if res.Results[1].Topic != "topic-b" || res.Results[1].Offset != 101 || res.Results[1].Term != 6 {
		t.Fatalf("unexpected topic-b result: %+v", res.Results[1])
	}
}

func TestProducer_WorkerPanicDoesNotKillWorkerAndNormalizesClonedMeta(t *testing.T) {
	partSrv := &auditDynamicPartitionServer{
		partitions: []*types.PartitionInfo{{PartitionId: 0, LeaderId: "node1"}},
	}
	addr := startTestEventServer(t, &auditFuncEventServer{}, partSrv)

	cl, err := Dial(context.Background(), DefaultConfig(addr))
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer cl.Close()

	p, err := cl.NewProducer(ProducerConfig{AsyncWorkers: 1})
	if err != nil {
		t.Fatalf("NewProducer: %v", err)
	}
	defer p.Close()

	ts := time.Now().Add(time.Second).UnixMilli()
	// First async send panics inside callback; single worker must stay alive.
	f1, err := p.SendAsync(Message{
		MessageID:  "m-panic",
		Topic:      "orders",
		Payload:    []byte("x"),
		ScheduleTS: ts,
	}, func(*SendResult, error) {
		panic("boom in callback")
	})
	if err != nil {
		t.Fatalf("SendAsync 1: %v", err)
	}
	if _, err := f1.Wait(context.Background()); err != nil {
		t.Fatalf("f1.Wait: %v", err)
	}

	// Second async send must still be processed by the surviving worker.
	f2, err := p.SendAsync(Message{
		MessageID:  "m-after-panic",
		Topic:      "orders",
		Payload:    []byte("y"),
		ScheduleTS: ts,
	}, nil)
	if err != nil {
		t.Fatalf("SendAsync 2: %v", err)
	}
	waitCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, err := f2.Wait(waitCtx); err != nil {
		t.Fatalf("f2.Wait after callback panic failed: %v", err)
	}

	// Concurrent normalizeMessage with shared Meta map must not race or mutate caller's map.
	sharedMeta := map[string]string{"env": "prod"}
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, err := normalizeMessage(Message{
				MessageID:  fmt.Sprintf("shared-%d", i),
				Topic:      "orders",
				Value:      map[string]int{"n": i},
				ScheduleTS: ts,
				Meta:       sharedMeta,
			}, DefaultProducerConfig())
			if err != nil {
				t.Errorf("normalizeMessage: %v", err)
			}
		}(i)
	}
	wg.Wait()
	if _, leaked := sharedMeta[MetaCodecNameKey]; leaked {
		t.Fatal("normalizeMessage mutated caller's shared Meta map")
	}
}

func TestConsumer_HandlerPanicAutoNacksAndKeepsWorkerAlive(t *testing.T) {
	ackCh := make(chan *types.AckRequest, 4)
	srv := &auditFuncEventServer{
		subscribeFn: func(stream grpc.BidiStreamingServer[types.SubscribeRequest, types.Delivery]) error {
			if _, err := stream.Recv(); err != nil {
				return err
			}
			for i := 0; i < 2; i++ {
				if err := stream.Send(&types.Delivery{
					DeliveryId: fmt.Sprintf("d-%d", i),
					Attempt:    1,
					Event:      &types.Event{MessageId: fmt.Sprintf("m-%d", i), Topic: "orders", PartitionId: 0, Offset: int64(i), Payload: []byte("ok")},
				}); err != nil {
					return err
				}
			}
			<-stream.Context().Done()
			return stream.Context().Err()
		},
		ackFn: func(stream grpc.BidiStreamingServer[types.AckRequest, types.AckResponse]) error {
			for {
				req, err := stream.Recv()
				if err != nil {
					return err
				}
				ackCh <- req
				if err := stream.Send(&types.AckResponse{Success: true, CommittedOffset: req.GetNextOffset()}); err != nil {
					return err
				}
			}
		},
	}
	partSrv := &auditDynamicPartitionServer{
		partitions: []*types.PartitionInfo{{PartitionId: 0, LeaderId: "node1"}},
	}
	addr := startTestEventServer(t, srv, partSrv)

	cl, err := Dial(context.Background(), DefaultConfig(addr))
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer cl.Close()

	cfg := DefaultConsumerConfig("orders", "g1")
	cfg.PartitionID = 0
	cfg.WorkerConcurrency = 1
	cfg.AckMode = AckModeAuto

	co, err := NewConsumer(cl, cfg, func(_ context.Context, d Delivery) error {
		if d.DeliveryID == "d-0" {
			panic("handler panic on d-0")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("NewConsumer: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- co.consumeFromNode(ctx, addr) }()

	var got []*types.AckRequest
	deadline := time.After(2 * time.Second)
	for len(got) < 2 {
		select {
		case req := <-ackCh:
			got = append(got, req)
		case <-deadline:
			cancel()
			<-done
			t.Fatalf("expected 2 acks (nack for d-0 + ack for d-1), got %d", len(got))
		}
	}
	cancel()
	<-done

	if got[0].GetDeliveryId() != "d-0" || got[0].GetSuccess() {
		t.Fatalf("expected d-0 to be auto-nacked after handler panic, got %+v", got[0])
	}
	if got[1].GetDeliveryId() != "d-1" || !got[1].GetSuccess() {
		t.Fatalf("expected d-1 to succeed on surviving worker, got %+v", got[1])
	}
}

func TestProducer_OversizedAsyncFailsFastAndFutureWaitIsIdempotent(t *testing.T) {
	srv := &auditFuncEventServer{
		publishFn: func(ctx context.Context, req *types.PublishRequest) (*types.PublishResponse, error) {
			return nil, status.Error(codes.Unavailable, "down")
		},
	}
	partSrv := &auditDynamicPartitionServer{
		partitions: []*types.PartitionInfo{{PartitionId: 0, LeaderId: "node1"}},
	}
	addr := startTestEventServer(t, srv, partSrv)

	cfg := DefaultConfig(addr)
	cfg.CircuitBreaker = circuitbreaker.Config{FailureThreshold: 1, SuccessThreshold: 1, Timeout: time.Minute}
	cl, err := Dial(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer cl.Close()

	p, err := cl.NewProducer(ProducerConfig{
		MaxQueuedBytes:   32,
		BlockOnQueueFull: true,
		RetryPolicy:      retry.Policy{MaxAttempts: 1},
	})
	if err != nil {
		t.Fatalf("NewProducer: %v", err)
	}
	defer p.Close()

	// Oversized message must fail fast with ErrorKindValidation instead of spinning forever.
	_, err = p.SendAsyncContext(context.Background(), Message{
		MessageID:  "big",
		Topic:      "orders",
		Payload:    make([]byte, 128),
		ScheduleTS: time.Now().Add(time.Second).UnixMilli(),
	}, nil)
	var typed *Error
	if !errors.As(err, &typed) || typed.Kind != ErrorKindValidation {
		t.Fatalf("expected ErrorKindValidation for message > MaxQueuedBytes, got %v", err)
	}

	// Nil context and invalid message must fail upfront in SendAsyncContext.
	if _, err := p.SendAsyncContext(nil, Message{}, nil); err == nil {
		t.Fatal("expected error for nil ctx in SendAsyncContext")
	}
	if _, err := p.SendAsyncContext(context.Background(), Message{MessageID: "only-id"}, nil); err == nil {
		t.Fatal("expected validation error upfront in SendAsyncContext")
	}

	// Open breaker error must match errors.Is(err, ErrCircuitOpen).
	msg := Message{MessageID: "m-cb", Topic: "orders", Payload: []byte("a"), ScheduleTS: time.Now().Add(time.Second).UnixMilli()}
	_, _ = p.Send(context.Background(), msg) // trips breaker
	_, err = p.Send(context.Background(), msg)
	if !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("expected errors.Is(err, ErrCircuitOpen), got %v", err)
	}

	// DeliveryFuture.Wait must be idempotent across repeated calls.
	fut := newDeliveryFuture()
	wantRes := &SendResult{MessageID: "ok", Offset: 42}
	fut.complete(wantRes, nil)
	for i := 0; i < 3; i++ {
		gotRes, gotErr := fut.Wait(context.Background())
		if gotErr != nil || gotRes == nil || gotRes.Offset != 42 {
			t.Fatalf("Wait call %d got (%+v, %v), want offset 42", i+1, gotRes, gotErr)
		}
	}
}

func TestProducer_MetaPartitionKeyRouting(t *testing.T) {
	partSrv := &auditDynamicPartitionServer{
		partitions: []*types.PartitionInfo{
			{PartitionId: 0, LeaderId: "node1"},
			{PartitionId: 1, LeaderId: "node1"},
			{PartitionId: 2, LeaderId: "node1"},
			{PartitionId: 3, LeaderId: "node1"},
		},
	}
	addr := startTestEventServer(t, &auditFuncEventServer{}, partSrv)
	cl, err := Dial(context.Background(), DefaultConfig(addr))
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer cl.Close()
	p, err := cl.NewProducer(ProducerConfig{})
	if err != nil {
		t.Fatalf("NewProducer: %v", err)
	}
	defer p.Close()

	pid1, _, err := p.resolveRouteForMessage(context.Background(), Message{MessageID: "unrelated-id-1", PartitionKey: "tenant-42"})
	if err != nil {
		t.Fatalf("resolveRouteForMessage PartitionKey: %v", err)
	}
	pid2, _, err := p.resolveRouteForMessage(context.Background(), Message{MessageID: "different-id-2", Meta: map[string]string{"partition_key": "tenant-42"}})
	if err != nil {
		t.Fatalf("resolveRouteForMessage Meta[partition_key]: %v", err)
	}
	if pid1 != pid2 {
		t.Fatalf("expected Meta[partition_key] to route to same partition as PartitionKey (%d != %d)", pid1, pid2)
	}
}

func TestClient_ReplayStopsOnNonRetryableAndDoesNotDuplicateAfterDelivery(t *testing.T) {
	var node2Calls atomic.Int32
	node1Mode := atomic.Int32{} // 0 = InvalidArgument, 1 = send 1 event then Unavailable

	node1 := &auditFuncEventServer{
		replayFn: func(req *types.ReplayRequest, stream grpc.ServerStreamingServer[types.ReplayEvent]) error {
			if node1Mode.Load() == 0 {
				return status.Error(codes.InvalidArgument, "bad speed")
			}
			if err := stream.Send(&types.ReplayEvent{
				ReplayOffset: 0,
				Event:        &types.Event{MessageId: "e0", Topic: req.Topic, PartitionId: 0, Offset: 0},
			}); err != nil {
				return err
			}
			return status.Error(codes.Unavailable, "mid-stream drop")
		},
	}
	node2 := &auditFuncEventServer{
		replayFn: func(req *types.ReplayRequest, stream grpc.ServerStreamingServer[types.ReplayEvent]) error {
			node2Calls.Add(1)
			return nil
		},
	}
	partSrv := &auditDynamicPartitionServer{
		partitions: []*types.PartitionInfo{{PartitionId: 0, LeaderId: "node1"}},
	}
	addr1 := startTestEventServer(t, node1, partSrv)
	addr2 := startTestEventServer(t, node2, partSrv)

	cfg := DefaultConfig(addr1, addr2)
	cfg.NodeIDToAddress = map[string]string{"node1": addr1, "node2": addr2}
	cl, err := Dial(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer cl.Close()

	// 1) Non-retryable InvalidArgument must return ErrorKindValidation immediately without trying node2.
	err = cl.Replay(context.Background(), ReplayRequest{Topic: "orders", PartitionID: 0}, func(context.Context, ReplayEvent) error { return nil })
	var typed *Error
	if !errors.As(err, &typed) || typed.Kind != ErrorKindValidation {
		t.Fatalf("expected ErrorKindValidation on InvalidArgument, got %v", err)
	}
	if node2Calls.Load() != 0 {
		t.Fatalf("expected 0 calls to node2 on non-retryable Replay error, got %d", node2Calls.Load())
	}

	// 2) Mid-stream Unavailable AFTER delivering 1 event must NOT silently fail over and re-replay on node2.
	node1Mode.Store(1)
	delivered := 0
	err = cl.Replay(context.Background(), ReplayRequest{Topic: "orders", PartitionID: 0}, func(context.Context, ReplayEvent) error {
		delivered++
		return nil
	})
	if err == nil || delivered != 1 {
		t.Fatalf("expected error after 1 delivered event, got delivered=%d err=%v", delivered, err)
	}
	if node2Calls.Load() != 0 {
		t.Fatalf("expected 0 failover calls to node2 after delivering events, got %d", node2Calls.Load())
	}

	// 3) ReplayToLive rejects nil handler upfront without starting replay.
	err = cl.ReplayToLive(context.Background(), ReplayRequest{Topic: "orders", PartitionID: 0}, DefaultConsumerConfig("orders", "g"), nil)
	if !errors.As(err, &typed) || typed.Kind != ErrorKindValidation {
		t.Fatalf("expected ErrorKindValidation for nil handler in ReplayToLive, got %v", err)
	}
}

func TestCheckpointStore_NoDelimiterCollisionAndConfigDefaults(t *testing.T) {
	store := NewMemoryCheckpointStore()
	if err := store.SaveOffset(context.Background(), "a|b", "c", 0, 10); err != nil {
		t.Fatalf("SaveOffset 1: %v", err)
	}
	if err := store.SaveOffset(context.Background(), "a", "b|c", 0, 25); err != nil {
		t.Fatalf("SaveOffset 2: %v", err)
	}
	v1, _ := store.LoadOffset(context.Background(), "a|b", "c", 0)
	v2, _ := store.LoadOffset(context.Background(), "a", "b|c", 0)
	if v1 != 10 || v2 != 25 {
		t.Fatalf("checkpoint keys collided: got (%d, %d), want (10, 25)", v1, v2)
	}

	// Setting Metadata.TTL < 5s with zero RefreshInterval should clamp default RefreshInterval and validate cleanly.
	cfg := Config{
		BootstrapAddresses: []string{"127.0.0.1:9000"},
		Metadata:           MetadataConfig{TTL: 2 * time.Second},
	}.withDefaults()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("expected TTL=2s with zero RefreshInterval to validate cleanly, got %v", err)
	}
	if cfg.Metadata.RefreshInterval != 2*time.Second {
		t.Fatalf("expected RefreshInterval clamped to 2s, got %v", cfg.Metadata.RefreshInterval)
	}

	// Negative DialTimeout must NOT be silently overwritten and must fail Validate().
	badCfg := Config{
		BootstrapAddresses: []string{"127.0.0.1:9000"},
		DialTimeout:        -1 * time.Second,
	}.withDefaults()
	if err := badCfg.Validate(); err == nil {
		t.Fatal("expected negative DialTimeout to fail Validate()")
	}

	// ConsumerConfig with MaxReconnectBackoff < 1s and zero ReconnectBackoff validates cleanly,
	// while negative ReconnectJitter fails Validate().
	cc := ConsumerConfig{
		Topic:               "orders",
		ConsumerGroup:       "g1",
		MaxReconnectBackoff: 200 * time.Millisecond,
	}.withDefaults()
	if err := cc.Validate(); err != nil {
		t.Fatalf("expected MaxReconnectBackoff=200ms with zero ReconnectBackoff to validate, got %v", err)
	}
	badCC := DefaultConsumerConfig("orders", "g1")
	badCC.ReconnectJitter = -0.5
	if err := badCC.withDefaults().Validate(); err == nil {
		t.Fatal("expected negative ReconnectJitter to fail Validate()")
	}
}

func TestProducer_HalfOpenBreakerDoesNotWedgeOnNotLeaderOrCancel(t *testing.T) {
	var mode atomic.Int32 // 0=unavailable, 1=not-leader, 2=block-until-cancel, 3=ok
	enteredCancel := make(chan struct{}, 1)
	partSrv := &auditDynamicPartitionServer{
		partitions: []*types.PartitionInfo{{PartitionId: 0, LeaderId: "node1"}},
	}
	eventSrv := &auditFuncEventServer{
		publishFn: func(ctx context.Context, req *types.PublishRequest) (*types.PublishResponse, error) {
			switch mode.Load() {
			case 0:
				return nil, status.Error(codes.Unavailable, "node down")
			case 1:
				return nil, status.Error(codes.FailedPrecondition, "partition 0 is local but this node is not the leader")
			case 2:
				select {
				case enteredCancel <- struct{}{}:
				default:
				}
				<-ctx.Done()
				return nil, ctx.Err()
			default:
				return &types.PublishResponse{Success: true, PartitionId: 0, Offset: 1, Term: 1}, nil
			}
		},
	}
	addr := startTestEventServer(t, eventSrv, partSrv)

	cfg := DefaultConfig(addr)
	cfg.CircuitBreaker = CircuitBreakerConfig{
		FailureThreshold: 2,
		SuccessThreshold: 2,
		Timeout:          30 * time.Millisecond,
	}
	cl, err := Dial(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer cl.Close()

	p, err := cl.NewProducer(ProducerConfig{
		RetryPolicy: RetryPolicy{MaxAttempts: 1},
	})
	if err != nil {
		t.Fatalf("NewProducer: %v", err)
	}
	defer p.Close()

	msg := Message{
		MessageID:  "m-breaker-recover",
		Topic:      "orders",
		Payload:    []byte("x"),
		ScheduleTS: time.Now().Add(time.Minute).UnixMilli(),
	}

	// Trip the breaker open.
	mode.Store(0)
	_, _ = p.Send(context.Background(), msg)
	_, _ = p.Send(context.Background(), msg)
	if p.breakerForAddress(addr).Allow() {
		t.Fatal("expected circuit breaker to be open after 2 Unavailable errors")
	}

	// Wait for half-open, then hit a caller-canceled RPC: must release the probe slot.
	time.Sleep(45 * time.Millisecond)
	mode.Store(2)
	cancelCtx, cancel := context.WithCancel(context.Background())
	go func() {
		<-enteredCancel
		cancel()
	}()
	_, _ = p.Send(cancelCtx, msg)
	cancel()

	// Next two half-open probes hit "not leader" (healthy node): must close the
	// breaker instead of leaking halfOpenInFlight and wedging forever.
	mode.Store(1)
	_, _ = p.Send(context.Background(), msg)
	_, _ = p.Send(context.Background(), msg)

	// Once the node takes leadership, publishes must succeed immediately.
	mode.Store(3)
	res, err := p.Send(context.Background(), msg)
	if err != nil || res == nil || res.Offset != 1 {
		t.Fatalf("expected publish to succeed after half-open recovery, got res=%+v err=%v", res, err)
	}
}
