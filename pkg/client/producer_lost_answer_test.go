package client

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

// What a server says to a publish of an ID it has seen before.
var (
	acceptedBefore  = &types.PublishResponse{ErrorCode: int32(codes.InvalidArgument), Error: "duplicate message_id"}
	stillInProgress = &types.PublishResponse{ErrorCode: int32(codes.InvalidArgument), Error: "duplicate message_id: an earlier publish with this ID is still in progress"}
	// steppedDown is what a leader answers that lost the partition while it
	// replicated the event, which is in its log.
	steppedDown = &types.PublishResponse{ErrorCode: int32(codes.Internal), Error: "replication leader stopped; retry against the partition leader"}

	errAnswerLost = status.Error(codes.Unavailable, "error reading from server: EOF")
	errNotLeader  = status.Error(codes.FailedPrecondition, "partition 0 is local but this node is not the leader; retry against the partition leader")
)

// scriptedNode gives its answers one after the other, and the last one again.
type scriptedNode struct {
	types.UnimplementedEventServiceServer
	mu      sync.Mutex
	answers []any // *types.PublishResponse, *types.PublishBatchResponse or error
	calls   int
}

func (n *scriptedNode) next() any {
	n.mu.Lock()
	defer n.mu.Unlock()
	answer := n.answers[min(n.calls, len(n.answers)-1)]
	n.calls++
	return answer
}

func (n *scriptedNode) asked() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.calls
}

func (n *scriptedNode) Publish(context.Context, *types.PublishRequest) (*types.PublishResponse, error) {
	switch answer := n.next().(type) {
	case *types.PublishResponse:
		return answer, nil
	case error:
		return nil, answer
	default:
		return nil, status.Error(codes.Internal, "the script has no answer to a single publish here")
	}
}

func (n *scriptedNode) PublishBatch(context.Context, *types.PublishBatchRequest) (*types.PublishBatchResponse, error) {
	switch answer := n.next().(type) {
	case *types.PublishBatchResponse:
		return answer, nil
	case error:
		return nil, answer
	default:
		return nil, status.Error(codes.Internal, "the script has no answer to a batch here")
	}
}

// scriptedProducer returns a producer for a cluster of the given nodes, which
// it asks in that order.
func scriptedProducer(t *testing.T, nodes ...*scriptedNode) *Producer {
	t.Helper()
	var addresses []string
	for _, node := range nodes {
		addresses = append(addresses, startTestEventServer(t, node, &testPartitionServer{}))
	}
	cfg := DefaultConfig(addresses...)
	cfg.CircuitBreaker = CircuitBreakerConfig{}
	cl, err := Dial(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	cl.pool.AwaitBootstrap(context.Background(), 10*time.Second)
	producer, err := cl.NewProducer(ProducerConfig{RetryPolicy: RetryPolicy{MaxAttempts: 4, MinBackoff: time.Millisecond, MaxBackoff: time.Millisecond}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = producer.Close()
		_ = cl.Close()
	})
	return producer
}

func messageTo(partition int32, id string) Message {
	return Message{MessageID: id, Topic: "orders", Payload: []byte(id), PartitionID: &partition, ScheduleTS: time.Now().Add(time.Hour).UnixMilli()}
}

// The answer to a publish is lost after the server stored the event. The
// producer's own retry hears that the ID is a duplicate, which means that the
// publish succeeded.
func TestProducer_RetryAfterALostAnswerSucceeds(t *testing.T) {
	for _, test := range []struct {
		name  string
		nodes []*scriptedNode
		calls int
	}{
		{"same node", []*scriptedNode{{answers: []any{errAnswerLost, acceptedBefore}}}, 2},
		{"next node", []*scriptedNode{{answers: []any{errAnswerLost}}, {answers: []any{acceptedBefore}}}, 2},
		{"leader steps down while it replicates", []*scriptedNode{{answers: []any{steppedDown}}, {answers: []any{acceptedBefore}}}, 2},
		{"still being stored at first", []*scriptedNode{{answers: []any{errAnswerLost, stillInProgress, stillInProgress, acceptedBefore}}}, 4},
	} {
		t.Run(test.name, func(t *testing.T) {
			producer := scriptedProducer(t, test.nodes...)
			msg := messageTo(0, "m")
			result, err := producer.Send(context.Background(), msg)
			if err != nil {
				t.Fatalf("the event is stored and Send says %v", err)
			}
			if result.MessageID != "m" || result.Topic != "orders" || result.PartitionID != 0 || result.ScheduleTS != msg.ScheduleTS {
				t.Errorf("result %+v does not describe the message", result)
			}
			if result.Offset != -1 || result.Term != 0 {
				t.Errorf("result names offset %d of term %d, which the server did not say", result.Offset, result.Term)
			}
			calls := 0
			for _, node := range test.nodes {
				calls += node.asked()
			}
			if calls != test.calls {
				t.Errorf("%d requests, want %d", calls, test.calls)
			}
		})
	}
}

// A duplicate that no request of this Send can have caused belongs to another
// publish, and the caller hears of it as before.
func TestProducer_DuplicateOfAnotherPublishIsRefused(t *testing.T) {
	for _, test := range []struct {
		name  string
		nodes []*scriptedNode
	}{
		{"first request", []*scriptedNode{{answers: []any{acceptedBefore}}}},
		{"another publish in progress", []*scriptedNode{{answers: []any{stillInProgress, acceptedBefore}}}},
		{"after a node that does not lead", []*scriptedNode{{answers: []any{errNotLeader}}, {answers: []any{acceptedBefore}}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			producer := scriptedProducer(t, test.nodes...)
			result, err := producer.Send(context.Background(), messageTo(0, "m"))
			var typed *Error
			if !errors.As(err, &typed) || typed.Kind != ErrorKindValidation {
				t.Fatalf("got %+v, %v, want an error of kind %q", result, err, ErrorKindValidation)
			}
			if got := test.nodes[len(test.nodes)-1].asked(); got != 1 {
				t.Errorf("the node was asked %d times, want once", got)
			}
		})
	}
}

// A request that never reached a node cannot have stored anything either.
func TestProducer_DuplicateAfterAnUnreachableNodeIsRefused(t *testing.T) {
	down := grpc.NewServer()
	downNode := &scriptedNode{answers: []any{errAnswerLost}}
	downAddr := serveTestEvents(t, down, downNode, &testPartitionServer{})
	leader := &scriptedNode{answers: []any{acceptedBefore}}
	leaderAddr := startTestEventServer(t, leader, &testPartitionServer{})
	cl, err := Dial(context.Background(), DefaultConfig(downAddr, leaderAddr))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	producer, err := cl.NewProducer(DefaultProducerConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()

	down.Stop()
	// Wait until the client has noticed on every connection to the node.
	for unsent := 0; unsent < 2*cl.cfg.ConnectionsPerNode; {
		service, err := cl.pool.EventClient(downAddr)
		if err != nil {
			t.Fatal(err)
		}
		var node peer.Peer
		if _, err := service.Publish(context.Background(), &types.PublishRequest{}, grpc.Peer(&node)); err != nil && node.Addr == nil {
			unsent++
		} else {
			unsent = 0
		}
	}

	_, err = producer.Send(context.Background(), messageTo(0, "m"))
	var typed *Error
	if !errors.As(err, &typed) || typed.Kind != ErrorKindValidation {
		t.Fatalf("got %v, want an error of kind %q", err, ErrorKindValidation)
	}
}

// An event that is still being stored when the retries run out may or may not
// end up stored. The caller must not take it for refused.
func TestProducer_OwnPublishStillInProgressIsUnavailable(t *testing.T) {
	node := &scriptedNode{answers: []any{errAnswerLost, stillInProgress}}
	producer := scriptedProducer(t, node)
	_, err := producer.Send(context.Background(), messageTo(0, "m"))
	var typed *Error
	if !errors.As(err, &typed) || typed.Kind != ErrorKindUnavailable {
		t.Fatalf("got %v, want an error of kind %q", err, ErrorKindUnavailable)
	}
	if got := node.asked(); got != 4 {
		t.Errorf("the node was asked %d times, want all 4 attempts", got)
	}
}

// A batch whose answer is lost counts as published however the retry finds
// out: message by message, or from the next node as a batch.
func TestProducer_BatchRetriedAfterALostAnswerIsPublished(t *testing.T) {
	duplicates := &types.PublishBatchResponse{Success: true, DuplicateCount: 2}
	inProgress := &types.PublishBatchResponse{DuplicateCount: 2, ErrorCount: 2, Error: stillInProgress.Error}
	for _, test := range []struct {
		name  string
		nodes []*scriptedNode
	}{
		{"message by message", []*scriptedNode{{answers: []any{errAnswerLost, acceptedBefore}}}},
		{"next node", []*scriptedNode{{answers: []any{errAnswerLost}}, {answers: []any{duplicates}}}},
		{"still being stored at first", []*scriptedNode{{answers: []any{errAnswerLost}}, {answers: []any{inProgress, inProgress, duplicates}}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			producer := scriptedProducer(t, test.nodes...)
			result, err := producer.SendBatch(context.Background(), []Message{messageTo(0, "m-1"), messageTo(0, "m-2")})
			if err != nil {
				t.Fatal(err)
			}
			if result.PublishedCount != 2 || result.DuplicateCount != 0 || result.ErrorCount != 0 || result.Error != "" {
				t.Fatalf("published=%d duplicates=%d errors=%d (%s), want 2 published",
					result.PublishedCount, result.DuplicateCount, result.ErrorCount, result.Error)
			}
			if len(result.Results) != 2 {
				t.Fatalf("%d results, want 2", len(result.Results))
			}
			for _, r := range result.Results {
				if r.Offset != -1 {
					t.Errorf("result of %s names offset %d, which the server did not say", r.MessageID, r.Offset)
				}
			}
		})
	}

	// The lost request stored neither, or both would be duplicates.
	t.Run("one is a duplicate of another publish", func(t *testing.T) {
		mixed := &types.PublishBatchResponse{Success: true, PublishedCount: 1, DuplicateCount: 1}
		producer := scriptedProducer(t, &scriptedNode{answers: []any{errAnswerLost}}, &scriptedNode{answers: []any{mixed}})
		result, err := producer.SendBatch(context.Background(), []Message{messageTo(0, "m-1"), messageTo(0, "m-2")})
		if err != nil {
			t.Fatal(err)
		}
		if result.PublishedCount != 1 || result.DuplicateCount != 1 || result.ErrorCount != 0 {
			t.Fatalf("published=%d duplicates=%d errors=%d, want one of each of the first two", result.PublishedCount, result.DuplicateCount, result.ErrorCount)
		}
	})

	t.Run("duplicates of another publish stay duplicates", func(t *testing.T) {
		producer := scriptedProducer(t, &scriptedNode{answers: []any{duplicates}})
		result, err := producer.SendBatch(context.Background(), []Message{messageTo(0, "m-1"), messageTo(0, "m-2")})
		if err != nil {
			t.Fatal(err)
		}
		if result.PublishedCount != 0 || result.DuplicateCount != 2 || result.ErrorCount != 0 {
			t.Fatalf("published=%d duplicates=%d errors=%d, want 2 duplicates", result.PublishedCount, result.DuplicateCount, result.ErrorCount)
		}
	})
}
