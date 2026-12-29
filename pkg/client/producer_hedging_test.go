package client

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// countingDiscovery is a discoveryServer that counts the requests.
type countingDiscovery struct {
	discoveryServer
	calls atomic.Int32
}

func (s *countingDiscovery) ListPartitions(ctx context.Context, req *types.ListPartitionsRequest) (*types.ListPartitionsResponse, error) {
	s.calls.Add(1)
	return s.discoveryServer.ListPartitions(ctx, req)
}

// hedgingCluster starts a leader and a follower and returns a producer that
// hedges. The client loads the metadata only when something is wrong with it.
func hedgingCluster(t *testing.T, leader, follower types.EventServiceServer, hedging HedgingPolicy) (producer *Producer, cl *Client, meta *countingDiscovery, leaderAddr, followerAddr string) {
	t.Helper()
	meta = &countingDiscovery{discoveryServer: discoveryServer{leader: "leader"}}
	leaderAddr = startTestEventServer(t, leader, meta)
	followerAddr = startTestEventServer(t, follower, meta)
	meta.addresses = map[string]string{"leader": leaderAddr, "follower": followerAddr}
	cfg := DefaultConfig(leaderAddr, followerAddr)
	cfg.RequestTimeout = time.Minute
	cfg.Metadata = MetadataConfig{TTL: time.Hour, RefreshInterval: time.Hour}
	cl, err := Dial(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	cl.pool.AwaitBootstrap(context.Background(), 10*time.Second)
	producer, err = cl.NewProducer(ProducerConfig{
		RetryPolicy: RetryPolicy{MaxAttempts: 2, MinBackoff: time.Millisecond, MaxBackoff: time.Millisecond},
		Hedging:     hedging,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = producer.Close()
		_ = cl.Close()
	})
	return producer, cl, meta, leaderAddr, followerAddr
}

// While the leader answers, only slowly, a follower's refusal of a hedged
// publish is no news: it does not make the client load the metadata again, and
// the follower is not asked again with every publish.
func TestProducer_HedgingAgainstASlowLeaderCostsLittle(t *testing.T) {
	const sends = 20
	var followerCalls atomic.Int32
	follower := &auditFuncEventServer{publishFn: func(context.Context, *types.PublishRequest) (*types.PublishResponse, error) {
		followerCalls.Add(1)
		return nil, errNotLeader
	}}
	refused := make(chan struct{})
	leader := &auditFuncEventServer{publishFn: func(context.Context, *types.PublishRequest) (*types.PublishResponse, error) {
		select {
		case <-refused:
			time.Sleep(20 * time.Millisecond)
		case <-time.After(20 * time.Second):
		}
		return &types.PublishResponse{Success: true, Offset: 7}, nil
	}}
	producer, cl, meta, leaderAddr, followerAddr := hedgingCluster(t, leader, follower, HedgingPolicy{Enabled: true, Delay: time.Millisecond, MaxHedges: 1})
	cl.declineMemory = time.Hour
	// The leader answers the first publish when the client has the follower's
	// refusal.
	go func() {
		defer close(refused)
		for deadline := time.Now().Add(10 * time.Second); cl.declineLeft(0, followerAddr) <= 0 && time.Now().Before(deadline); {
			time.Sleep(time.Millisecond)
		}
	}()
	loaded := meta.calls.Load()

	for i := range sends {
		result, err := producer.Send(context.Background(), messageTo(0, fmt.Sprint("m-", i)))
		if err != nil {
			t.Fatal(err)
		}
		if result.NodeAddress != leaderAddr {
			t.Fatalf("published through %s, want the leader %s", result.NodeAddress, leaderAddr)
		}
	}
	if got := meta.calls.Load() - loaded; got != 0 {
		t.Errorf("the metadata was loaded %d times for %d publishes to the right leader", got, sends)
	}
	if got := followerCalls.Load(); got != 1 {
		t.Errorf("the follower was asked %d times, want once until its answer is out of date", got)
	}
}

// The leader freezes. A hedged publish reaches the node that takes over, also
// when that node had said shortly before that it does not lead.
func TestProducer_HedgedPublishReachesTheSuccessorOfAFrozenLeader(t *testing.T) {
	successor := &clusterNode{name: "successor"}
	successor.leads.Store(true)
	producer, cl, _, _, successorAddr := hedgingCluster(t, neverAnswers(), successor, HedgingPolicy{Enabled: true, Delay: time.Millisecond, MaxHedges: 1})
	cl.declineMemory = 50 * time.Millisecond
	cl.noteDeclined(0, successorAddr)

	within(t, 20*time.Second, "Send", func() {
		result, err := producer.Send(context.Background(), messageTo(0, "m"))
		if err != nil {
			t.Error(err)
		} else if result.NodeAddress != successorAddr {
			t.Errorf("published through %s, want the successor %s", result.NodeAddress, successorAddr)
		}
	})
	if got := successor.publishCalls.Load(); got != 1 {
		t.Errorf("the successor was asked %d times, want once", got)
	}
}

// That the partition is led by another node than the metadata says is news,
// hedging or not, whether the former leader says so or the new one takes the
// publish.
func TestProducer_HedgingLoadsTheMetadataWhenTheLeaderHasMoved(t *testing.T) {
	for _, test := range []struct {
		name   string
		former types.EventServiceServer
	}{
		{"former leader refuses", &clusterNode{name: "former"}},
		{"former leader is frozen", neverAnswers()},
	} {
		t.Run(test.name, func(t *testing.T) {
			successor := &clusterNode{name: "successor"}
			successor.leads.Store(true)
			producer, _, meta, _, _ := hedgingCluster(t, test.former, successor, HedgingPolicy{Enabled: true, Delay: 10 * time.Millisecond, MaxHedges: 1})
			loaded := meta.calls.Load()
			if _, err := producer.Send(context.Background(), messageTo(0, "m")); err != nil {
				t.Fatal(err)
			}
			for deadline := time.Now().Add(10 * time.Second); meta.calls.Load() == loaded; time.Sleep(time.Millisecond) {
				if time.Now().After(deadline) {
					t.Fatal("the metadata was not loaded after another node than its leader took a publish")
				}
			}
		})
	}
}

// What the leader says about an event settles it. No other node is asked, and
// nobody waits for the time to do so.
func TestProducer_LeadersRefusalEndsHedging(t *testing.T) {
	full := &auditFuncEventServer{publishFn: func(context.Context, *types.PublishRequest) (*types.PublishResponse, error) {
		return nil, status.Error(codes.ResourceExhausted, "partition 0 is at capacity; retry with backoff")
	}}
	follower := &clusterNode{name: "follower"}
	producer, _, _, _, _ := hedgingCluster(t, full, follower, HedgingPolicy{Enabled: true, Delay: time.Minute, MaxHedges: 1})
	within(t, 20*time.Second, "Send", func() {
		_, err := producer.Send(context.Background(), messageTo(0, "m"))
		var typed *Error
		if !errors.As(err, &typed) || typed.Kind != ErrorKindOverloaded {
			t.Errorf("got %v, want an error of kind %q", err, ErrorKindOverloaded)
		}
	})
	if got := follower.publishCalls.Load(); got != 0 {
		t.Errorf("a follower was asked %d times after the leader had refused the event", got)
	}
}

// A follower can refuse an event before it looks at who leads the partition: its
// own rate limit is used up, or it has an older schema. The leader, which is only
// slow, stores the event, and Send says so.
func TestProducer_FollowersRefusalDoesNotEndHedging(t *testing.T) {
	for name, refusal := range map[string]func() (*types.PublishResponse, error){
		"rate limit": func() (*types.PublishResponse, error) {
			return nil, status.Error(codes.ResourceExhausted, "topic rate limit exceeded for subject=a topic=orders")
		},
		"schema": func() (*types.PublishResponse, error) {
			return &types.PublishResponse{ErrorCode: int32(codes.InvalidArgument), Error: "schema validation failed: x"}, nil
		},
	} {
		t.Run(name, func(t *testing.T) {
			refused := make(chan struct{})
			follower := &auditFuncEventServer{publishFn: func(context.Context, *types.PublishRequest) (*types.PublishResponse, error) {
				defer close(refused)
				return refusal()
			}}
			leader := &auditFuncEventServer{publishFn: func(ctx context.Context, _ *types.PublishRequest) (*types.PublishResponse, error) {
				<-refused
				select {
				case <-ctx.Done(): // Send has given up on the leader
					return nil, ctx.Err()
				case <-time.After(200 * time.Millisecond):
					return &types.PublishResponse{Success: true, Offset: 7}, nil
				}
			}}
			producer, _, _, leaderAddr, _ := hedgingCluster(t, leader, follower, HedgingPolicy{Enabled: true, Delay: time.Millisecond, MaxHedges: 1})
			within(t, 20*time.Second, "Send", func() {
				result, err := producer.Send(context.Background(), messageTo(0, "m"))
				if err != nil {
					t.Errorf("the leader stores the event and Send says %v", err)
				} else if result.NodeAddress != leaderAddr || result.Offset != 7 {
					t.Errorf("result %+v, want offset 7 from the leader", result)
				}
			})
		})
	}
}

// The node that has taken over from a frozen leader refuses the event. Nobody
// waits for the frozen one.
func TestProducer_SuccessorsRefusalEndsHedging(t *testing.T) {
	full := &auditFuncEventServer{publishFn: func(context.Context, *types.PublishRequest) (*types.PublishResponse, error) {
		return nil, status.Error(codes.ResourceExhausted, "partition 0 is at capacity; retry with backoff")
	}}
	producer, cl, meta, _, _ := hedgingCluster(t, neverAnswers(), full, HedgingPolicy{Enabled: true, Delay: 200 * time.Millisecond, MaxHedges: 1})
	within(t, 20*time.Second, "Send", func() {
		sent := make(chan error, 1)
		go func() {
			_, err := producer.Send(context.Background(), messageTo(0, "m"))
			sent <- err
		}()
		time.Sleep(50 * time.Millisecond) // the first request is on its way
		meta.mu.Lock()
		meta.leader = "follower"
		meta.mu.Unlock()
		if err := cl.ForceMetadataRefresh(context.Background()); err != nil {
			t.Error(err)
		}
		err := <-sent
		var typed *Error
		if !errors.As(err, &typed) || typed.Kind != ErrorKindOverloaded {
			t.Errorf("got %v, want an error of kind %q", err, ErrorKindOverloaded)
		}
	})
}

// The ID belongs to somebody else's event. A slow leader says so while a hedged
// request is still open, which cannot have stored this one.
func TestProducer_DuplicateOfAnotherPublishIsRefusedWhileHedging(t *testing.T) {
	hedged := make(chan struct{})
	follower := &auditFuncEventServer{publishFn: func(ctx context.Context, _ *types.PublishRequest) (*types.PublishResponse, error) {
		close(hedged)
		<-ctx.Done()
		return nil, ctx.Err()
	}}
	leader := &auditFuncEventServer{publishFn: func(context.Context, *types.PublishRequest) (*types.PublishResponse, error) {
		<-hedged
		return acceptedBefore, nil
	}}
	producer, _, _, _, _ := hedgingCluster(t, leader, follower, HedgingPolicy{Enabled: true, Delay: time.Millisecond, MaxHedges: 1})
	within(t, 20*time.Second, "Send", func() {
		result, err := producer.Send(context.Background(), messageTo(0, "m"))
		var typed *Error
		if !errors.As(err, &typed) || typed.Kind != ErrorKindValidation {
			t.Errorf("got %+v, %v, want an error of kind %q", result, err, ErrorKindValidation)
		}
	})
}

// Hedged requests go to the leader the metadata names by now first, and to a
// node that has just declined only once the first request has failed.
func TestHedgeTargets_Order(t *testing.T) {
	_, cl, meta, first, declined := hedgingCluster(t, &clusterNode{}, &clusterNode{}, HedgingPolicy{})
	cl.declineMemory = time.Hour
	candidates := []string{first, declined, "other:1"}
	targets := newHedgeTargets(cl, 0, candidates)

	meta.mu.Lock()
	meta.leader, meta.addresses["elected"] = "elected", "elected:1"
	meta.mu.Unlock()
	if err := cl.ForceMetadataRefresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	cl.noteDeclined(0, declined)

	var got []string
	next := func(ctx context.Context) bool {
		addr, ok := targets.next(ctx)
		if ok {
			got = append(got, addr)
		}
		return ok
	}
	next(context.Background())
	next(context.Background())
	if want := []string{"elected:1", "other:1"}; !slices.Equal(got, want) {
		t.Fatalf("hedged to %v, want %v", got, want)
	}
	ended, cancel := context.WithCancel(context.Background())
	cancel()
	if next(ended) {
		t.Fatalf("hedged to %s, which has just said that it does not lead", got[len(got)-1])
	}
	if rest := targets.rest(); !slices.Equal(rest, []string{declined}) {
		t.Fatalf("%v count as not asked, want %s", rest, declined)
	}
	targets.firstFailed()
	if !next(context.Background()) || got[len(got)-1] != declined {
		t.Fatalf("hedged to %v after the first request failed, want %s at the end", got, declined)
	}
	if next(context.Background()) || len(targets.rest()) != 0 {
		t.Fatalf("hedged to %v, want each node once", got)
	}
}
