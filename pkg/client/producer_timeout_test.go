package client

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

// neverAnswers takes publishes and says nothing, as a frozen node does.
func neverAnswers() *auditFuncEventServer {
	return &auditFuncEventServer{publishFn: func(ctx context.Context, _ *types.PublishRequest) (*types.PublishResponse, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}}
}

// A node that does not answer has not said that it does not lead. The caller
// hears that time ran out, and the node's circuit breaker counts a failure.
func TestProducer_ReportsANodeThatDoesNotAnswerAsATimeout(t *testing.T) {
	addr := startTestEventServer(t, neverAnswers(), &testPartitionServer{})
	cfg := DefaultConfig(addr)
	cfg.RequestTimeout = 100 * time.Millisecond
	cfg.CircuitBreaker = CircuitBreakerConfig{FailureThreshold: 1, SuccessThreshold: 1, Timeout: time.Hour}
	cl, err := Dial(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	producer, err := cl.NewProducer(ProducerConfig{RetryPolicy: RetryPolicy{MaxAttempts: 1}})
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()

	msg := Message{MessageID: "m", Topic: "orders", Payload: []byte("x"), ScheduleAt: time.Now().Add(time.Minute)}
	_, err = producer.Send(context.Background(), msg)
	var typed *Error
	if !errors.As(err, &typed) || typed.Kind != ErrorKindTimeout {
		t.Fatalf("got %v, want an error of kind %q", err, ErrorKindTimeout)
	}
	if producer.breakerForAddress(addr).Allow() {
		t.Fatal("the breaker took the timeout for an answer and stayed closed")
	}
}

// A leader that stops answering is about to be replaced, so the next attempt
// asks the cluster who leads instead of going back to the same node.
func TestProducer_LooksForANewLeaderAfterATimeout(t *testing.T) {
	successor := &clusterNode{name: "n2"}
	successor.leads.Store(true)
	meta := &discoveryServer{leader: "n1", addresses: map[string]string{}}
	successorAddr := startTestEventServer(t, successor, meta)
	leader := &auditFuncEventServer{publishFn: func(ctx context.Context, _ *types.PublishRequest) (*types.PublishResponse, error) {
		// The cluster elects another node while this one is frozen.
		meta.mu.Lock()
		meta.leader = "n2"
		meta.addresses["n2"] = successorAddr
		meta.mu.Unlock()
		<-ctx.Done()
		return nil, ctx.Err()
	}}
	leaderAddr := startTestEventServer(t, leader, meta)
	meta.addresses["n1"] = leaderAddr

	cfg := DefaultConfig(leaderAddr)
	cfg.RequestTimeout = 500 * time.Millisecond
	cfg.Metadata = MetadataConfig{TTL: time.Hour, RefreshInterval: time.Hour}
	cl, err := Dial(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	producer, err := cl.NewProducer(ProducerConfig{RetryPolicy: RetryPolicy{MaxAttempts: 2, MinBackoff: time.Millisecond, MaxBackoff: time.Millisecond}})
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()

	partition := int32(0)
	result, err := producer.Send(context.Background(), Message{MessageID: "m", Topic: "orders", Payload: []byte("x"), PartitionID: &partition, ScheduleAt: time.Now().Add(time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	if result.NodeAddress != successorAddr {
		t.Fatalf("published through %s, want the new leader %s", result.NodeAddress, successorAddr)
	}
}
