package client

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"google.golang.org/grpc"
)

type testPartitionServer struct {
	types.UnimplementedPartitionServiceServer
	firstOffset int64
	lastOffset  int64
}

func (s *testPartitionServer) ListPartitions(context.Context, *types.ListPartitionsRequest) (*types.ListPartitionsResponse, error) {
	return &types.ListPartitionsResponse{
		Partitions: []*types.PartitionInfo{
			{
				PartitionId: 0,
				Topic:       "test-topic",
				LeaderId:    "node1",
				LastOffset:  s.lastOffset,
			},
		},
	}, nil
}

func (s *testPartitionServer) GetPartition(context.Context, *types.GetPartitionRequest) (*types.PartitionInfo, error) {
	return &types.PartitionInfo{
		PartitionId: 0,
		Topic:       "test-topic",
		LeaderId:    "node1",
		LastOffset:  s.lastOffset,
	}, nil
}

func (s *testPartitionServer) GetWALStatus(context.Context, *types.GetWALStatusRequest) (*types.WALStatus, error) {
	return &types.WALStatus{
		PartitionId: 0,
		FirstOffset: s.firstOffset,
		LastOffset:  s.lastOffset,
	}, nil
}

func startTestPartitionServer(t *testing.T, srv types.PartitionServiceServer) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	s := grpc.NewServer()
	types.RegisterPartitionServiceServer(s, srv)
	go func() {
		if err := s.Serve(lis); err != nil {
			t.Logf("test server serve error: %v", err)
		}
	}()
	t.Cleanup(func() {
		s.Stop()
		_ = lis.Close()
	})
	return lis.Addr().String()
}

func TestSeekEarliest(t *testing.T) {
	addr := startTestPartitionServer(t, &testPartitionServer{firstOffset: 10, lastOffset: 100})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	client, err := Dial(ctx, Config{
		BootstrapAddresses: []string{addr},
		NodeIDToAddress:    map[string]string{"node1": addr},
		PartitionCount:     1,
		DialTimeout:        2 * time.Second,
		RequestTimeout:     2 * time.Second,
		Metadata: MetadataConfig{
			TTL: 5 * time.Minute,
		},
		Security: SecurityConfig{Insecure: true},
	})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer client.Close()

	offset, err := client.SeekEarliest(ctx, 0)
	if err != nil {
		t.Fatalf("SeekEarliest: %v", err)
	}
	if offset != 10 {
		t.Fatalf("expected first offset 10, got %d", offset)
	}
}

func TestSeekLatest(t *testing.T) {
	addr := startTestPartitionServer(t, &testPartitionServer{firstOffset: 0, lastOffset: 100})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	client, err := Dial(ctx, Config{
		BootstrapAddresses: []string{addr},
		NodeIDToAddress:    map[string]string{"node1": addr},
		PartitionCount:     1,
		DialTimeout:        2 * time.Second,
		RequestTimeout:     2 * time.Second,
		Metadata: MetadataConfig{
			TTL: 5 * time.Minute,
		},
		Security: SecurityConfig{Insecure: true},
	})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer client.Close()

	offset, err := client.SeekLatest(ctx, 0)
	if err != nil {
		t.Fatalf("SeekLatest: %v", err)
	}
	if offset != 101 {
		t.Fatalf("expected latest offset 101, got %d", offset)
	}
}

func TestReplayRequestCount(t *testing.T) {
	for _, tc := range []struct {
		name string
		req  ReplayRequest
		want int64
	}{
		{"count alone", ReplayRequest{Topic: "t", Count: 100}, 100},
		{"count from a later offset", ReplayRequest{Topic: "t", StartOffset: 5, Count: 100}, 100},
		{"range", ReplayRequest{Topic: "t", StartOffset: 5, EndOffset: 14}, 10},
		{"range wins over count", ReplayRequest{Topic: "t", StartOffset: 5, EndOffset: 14, Count: 100}, 10},
		{"one event at an offset", ReplayRequest{Topic: "t", StartOffset: 7, EndOffset: 7}, 1},
		{"one event at offset 0", ReplayRequest{Topic: "t"}, 1},
	} {
		if got := tc.req.toProto().Count; got != tc.want {
			t.Errorf("%s: count %d, want %d", tc.name, got, tc.want)
		}
	}
}

// partitionInfoServer answers GetPartition with info.
type partitionInfoServer struct {
	testPartitionServer
	info *types.PartitionInfo
}

func (s *partitionInfoServer) GetPartition(context.Context, *types.GetPartitionRequest) (*types.PartitionInfo, error) {
	return s.info, nil
}

// A node that does not hold the partition answers with the state of the log
// left empty. That is not a log which ends at offset 0.
func TestSeekLatest_AsksANodeThatHoldsThePartition(t *testing.T) {
	elsewhere := &types.PartitionInfo{Topic: "test-topic", LeaderId: "node1"}
	holding := func(last, highWatermark int64) *types.PartitionInfo {
		return &types.PartitionInfo{Topic: "test-topic", LeaderId: "node1", LastOffset: last, HighWatermark: highWatermark, SegmentCount: 1}
	}
	for _, test := range []struct {
		name  string
		nodes []*types.PartitionInfo
		want  int64 // -1 for an error
	}{
		{"next node holds it", []*types.PartitionInfo{elsewhere, holding(41, 41)}, 42},
		{"empty log", []*types.PartitionInfo{elsewhere, holding(-1, -1)}, 0},
		{"log with one event", []*types.PartitionInfo{holding(0, 0), elsewhere}, 1},
		{"no node holds it", []*types.PartitionInfo{elsewhere, elsewhere}, -1},
	} {
		t.Run(test.name, func(t *testing.T) {
			var addresses []string
			for _, info := range test.nodes {
				addresses = append(addresses, startTestPartitionServer(t, &partitionInfoServer{info: info}))
			}
			client, err := Dial(context.Background(), DefaultConfig(addresses...))
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			client.pool.AwaitBootstrap(context.Background(), 10*time.Second)
			offset, err := client.SeekLatest(context.Background(), 0)
			if test.want < 0 {
				if err == nil {
					t.Fatalf("offset %d of a partition that no node holds, want an error", offset)
				}
				return
			}
			if err != nil || offset != test.want {
				t.Fatalf("got offset %d, %v, want %d", offset, err, test.want)
			}
		})
	}
}
