package client

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// dialForCapabilities returns a client that was once connected to every
// address. A node of the cluster may be gone or frozen by the time its
// capabilities are asked for.
func dialForCapabilities(t *testing.T, addresses ...string) *Client {
	t.Helper()
	cfg := DefaultConfig(addresses...)
	cfg.DialTimeout = time.Second
	cl, err := Dial(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cl.Close() })
	cl.pool.AwaitBootstrap(context.Background(), 10*time.Second)
	return cl
}

// failingPartitions answers ListPartitions until the client has dialed, and
// fails it with err from then on.
type failingPartitions struct {
	testPartitionServer
	fails atomic.Bool
	err   error
}

func (s *failingPartitions) ListPartitions(ctx context.Context, req *types.ListPartitionsRequest) (*types.ListPartitionsResponse, error) {
	if s.fails.Load() {
		return nil, s.err
	}
	return s.testPartitionServer.ListPartitions(ctx, req)
}

// One node that does not answer says nothing about what the cluster supports.
func TestDetectCapabilities_AsksTheNextNode(t *testing.T) {
	complete := &auditFuncEventServer{
		subscribeFn: func(grpc.BidiStreamingServer[types.SubscribeRequest, types.Delivery]) error { return nil },
		ackFn:       func(grpc.BidiStreamingServer[types.AckRequest, types.AckResponse]) error { return nil },
		replayFn:    func(*types.ReplayRequest, grpc.ServerStreamingServer[types.ReplayEvent]) error { return nil },
	}
	all := Capabilities{MetadataAPI: true, ReplayAPI: true, Subscribe: true, Ack: true}
	for name, noAnswer := range map[string]error{
		"node is down":   status.Error(codes.Unavailable, "error reading from server: EOF"),
		"node is frozen": status.Error(codes.DeadlineExceeded, "context deadline exceeded"),
	} {
		t.Run(name, func(t *testing.T) {
			partitions := &failingPartitions{err: noAnswer}
			first := startTestEventServer(t, &clusterNode{}, partitions)
			second := startTestEventServer(t, complete, &testPartitionServer{})
			cl := dialForCapabilities(t, first, second)
			partitions.fails.Store(true)
			if caps, err := cl.DetectCapabilities(context.Background()); err != nil || caps != all {
				t.Errorf("got %+v, %v, want %+v", caps, err, all)
			}
		})
	}
}

// When no node answers there is nothing to say about capabilities, which is
// not the same as a cluster that has none.
func TestDetectCapabilities_NoNodeAnswers(t *testing.T) {
	for _, test := range []struct {
		name     string
		noAnswer error
		kind     ErrorKind
	}{
		{"nodes are down", status.Error(codes.Unavailable, "error reading from server: EOF"), ErrorKindUnavailable},
		{"nodes are frozen", status.Error(codes.DeadlineExceeded, "context deadline exceeded"), ErrorKindTimeout},
	} {
		t.Run(test.name, func(t *testing.T) {
			partitions := &failingPartitions{err: test.noAnswer}
			cl := dialForCapabilities(t, startTestEventServer(t, &clusterNode{}, partitions))
			partitions.fails.Store(true)
			for call, err := range map[string]error{
				"DetectCapabilities":  func() error { _, err := cl.DetectCapabilities(context.Background()); return err }(),
				"RequireCapabilities": cl.RequireCapabilities(context.Background(), CapabilitySubscribe),
			} {
				var typed *Error
				if !errors.As(err, &typed) || typed.Kind != test.kind {
					t.Errorf("%s: got %v, want an error of kind %q", call, err, test.kind)
				}
			}
		})
	}
}

// An answer counts whatever it is, except that the method does not exist.
func TestDetectCapabilities_TellsMissingFromRefused(t *testing.T) {
	refused := status.Error(codes.PermissionDenied, "not allowed")
	elsewhere := status.Error(codes.Unavailable, "partition 0 has no leader; retry against the partition leader")
	partitions := &failingPartitions{err: refused}
	cl := dialForCapabilities(t, startTestEventServer(t, &auditFuncEventServer{
		subscribeFn: func(grpc.BidiStreamingServer[types.SubscribeRequest, types.Delivery]) error { return refused },
		replayFn:    func(*types.ReplayRequest, grpc.ServerStreamingServer[types.ReplayEvent]) error { return elsewhere },
	}, partitions))
	partitions.fails.Store(true)
	caps, err := cl.DetectCapabilities(context.Background())
	if want := (Capabilities{MetadataAPI: true, ReplayAPI: true, Subscribe: true}); err != nil || caps != want {
		t.Errorf("got %+v, %v, want %+v", caps, err, want)
	}
	var typed *Error
	if err := cl.RequireCapabilities(context.Background(), CapabilityAck); !errors.As(err, &typed) || typed.Kind != ErrorKindValidation {
		t.Errorf("got %v for a method the server does not have, want an error of kind %q", err, ErrorKindValidation)
	}
}
