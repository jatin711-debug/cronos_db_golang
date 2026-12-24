package client

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

// A publish to a leader that the client has to connect to first ends with the
// caller's deadline, not with DialTimeout.
func TestSend_CallersDeadlineCoversConnectingToTheLeader(t *testing.T) {
	leader := silentAddress(t)
	meta := &discoveryServer{leader: "n2", addresses: map[string]string{"n2": leader}}
	seed := startTestEventServer(t, &clusterNode{name: "n1"}, meta)
	cfg := DefaultConfig(seed)
	cfg.DialTimeout = time.Minute
	cl, err := Dial(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	producer, err := cl.NewProducer(DefaultProducerConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	within(t, 10*time.Second, "Send", func() {
		_, err = producer.Send(ctx, Message{MessageID: "m", Topic: "orders", Payload: []byte("x"), ScheduleAt: time.Now().Add(time.Minute)})
	})
	var typed *Error
	if !errors.As(err, &typed) || typed.Kind != ErrorKindTimeout {
		t.Fatalf("got %v, want a timeout", err)
	}
}

// holdingPartitionServer answers metadata requests until it is told to hold
// them.
type holdingPartitionServer struct {
	testPartitionServer
	mu   sync.Mutex
	held bool
}

func (s *holdingPartitionServer) ListPartitions(ctx context.Context, req *types.ListPartitionsRequest) (*types.ListPartitionsResponse, error) {
	s.mu.Lock()
	held := s.held
	s.mu.Unlock()
	if held {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return s.testPartitionServer.ListPartitions(ctx, req)
}

func (s *holdingPartitionServer) hold() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.held = true
}

// Waiting for the metadata ends with the caller's context too, in everything
// that needs a route.
func TestRouting_CallersDeadlineCoversTheMetadataRefresh(t *testing.T) {
	meta := &holdingPartitionServer{}
	cfg := DefaultConfig(startTestEventServer(t, &auditFuncEventServer{}, meta))
	cfg.RequestTimeout = time.Minute
	cl, err := Dial(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	producer, err := cl.NewProducer(DefaultProducerConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	meta.hold()

	partition := int32(0)
	msg := Message{MessageID: "m", Topic: "orders", Payload: []byte("x"), PartitionID: &partition, ScheduleAt: time.Now().Add(time.Minute)}
	ref := EventReference{Topic: "orders", MessageID: "m"}
	for name, call := range map[string]func(context.Context) error{
		"RouteForPartitionContext": func(ctx context.Context) error { _, err := cl.RouteForPartitionContext(ctx, 0); return err },
		"RouteForKeyContext":       func(ctx context.Context) error { _, err := cl.RouteForKeyContext(ctx, "k"); return err },
		"Send":                     func(ctx context.Context) error { _, err := producer.Send(ctx, msg); return err },
		"SendBatch":                func(ctx context.Context) error { _, err := producer.SendBatch(ctx, []Message{msg}); return err },
		"Replay":                   func(ctx context.Context) error { return cl.Replay(ctx, ReplayRequest{Topic: "orders"}, nil) },
		"SeekLatest":               func(ctx context.Context) error { _, err := cl.SeekLatest(ctx, 0); return err },
		"GetEventState":            func(ctx context.Context) error { _, err := cl.GetEventState(ctx, ref); return err },
	} {
		t.Run(name, func(t *testing.T) {
			cl.MarkMetadataStale()
			ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
			defer cancel()
			var err error
			within(t, 10*time.Second, name, func() { err = call(ctx) })
			var typed *Error
			if !errors.As(err, &typed) || typed.Kind != ErrorKindTimeout {
				t.Fatalf("got %v, want a timeout", err)
			}
		})
	}
}
