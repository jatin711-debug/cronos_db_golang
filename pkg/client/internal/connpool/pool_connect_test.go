package connpool

import (
	"context"
	"errors"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

// network stands in for the nodes a pool can reach. Every address leads to the
// same server, except those that are down.
type network struct {
	lis *bufconn.Listener

	mu     sync.Mutex
	silent map[string]bool // never answers a connection attempt
	refuse map[string]bool // refuses it at once
}

func startNetwork(t *testing.T) *network {
	t.Helper()
	n := &network{lis: bufconn.Listen(1 << 16), silent: map[string]bool{}, refuse: map[string]bool{}}
	srv := grpc.NewServer()
	go func() { _ = srv.Serve(n.lis) }()
	t.Cleanup(srv.Stop)
	return n
}

func (n *network) set(down map[string]bool, addr string, value bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	down[addr] = value
}

func (n *network) dial(ctx context.Context, addr string) (net.Conn, error) {
	n.mu.Lock()
	silent, refuse := n.silent[addr], n.refuse[addr]
	n.mu.Unlock()
	if refuse {
		return nil, errors.New("connection refused")
	}
	if silent {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return n.lis.DialContext(ctx)
}

func (n *network) config() Config {
	return Config{
		ConnectionsPerNode: 2,
		DialTimeout:        5 * time.Second,
		DialOptions: []grpc.DialOption{
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithContextDialer(n.dial),
		},
	}
}

// The pool can be used as soon as one node answers, whatever the others do and
// wherever they are in the list.
func TestNew_ReturnsWithTheFirstNodeThatAnswers(t *testing.T) {
	for _, nodes := range [][]string{{"silent:1", "live:1"}, {"live:1", "silent:1"}, {"refuses:1", "live:1"}} {
		t.Run(strings.Join(nodes, ","), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				n := startNetwork(t)
				n.silent["silent:1"], n.refuse["refuses:1"] = true, true

				start := time.Now()
				pool, err := New(t.Context(), nodes, n.config())
				if err != nil {
					t.Fatal(err)
				}
				defer pool.Close()
				if waited := time.Since(start); waited != 0 {
					t.Errorf("waited %v for the node that does not answer", waited)
				}
				if got := pool.Addresses(); !slices.Equal(got, []string{"live:1"}) {
					t.Errorf("connected to %v, want only the node that answers", got)
				}
				if got := pool.Connecting(); len(got) != 1 || got[0] == "live:1" {
					t.Errorf("still connecting to %v, want the other node", got)
				}
			})
		})
	}
}

// A bootstrap node that is down when the pool is created joins it once it is
// back, in the place it has in the configuration.
func TestNew_ConnectsToANodeThatComesBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := startNetwork(t)
		n.refuse["late:1"] = true
		pool, err := New(t.Context(), []string{"late:1", "live:1"}, n.config())
		if err != nil {
			t.Fatal(err)
		}
		defer pool.Close()

		time.Sleep(time.Minute)
		if got := pool.Addresses(); !slices.Equal(got, []string{"live:1"}) {
			t.Fatalf("connected to %v while late:1 is down", got)
		}
		if got := pool.Connecting(); len(got) != 0 {
			t.Fatalf("%v count as being connected to after their first attempt failed", got)
		}
		n.set(n.refuse, "late:1", false)
		time.Sleep(bootstrapRetryMax + n.config().DialTimeout)
		if got := pool.Addresses(); !slices.Equal(got, []string{"late:1", "live:1"}) {
			t.Fatalf("connected to %v after late:1 came back, want it in its configured place", got)
		}
	})
}

func TestNew_SaysWhyNoNodeCouldBeReached(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := startNetwork(t)
		n.refuse["a:1"], n.refuse["b:1"] = true, true
		start := time.Now()
		_, err := New(t.Context(), []string{"a:1", "b:1"}, n.config())
		if status.Code(err) != codes.Unavailable || !strings.Contains(err.Error(), "connection refused") {
			t.Fatalf("got %v, want Unavailable and the reason", err)
		}
		if waited := time.Since(start); waited != n.config().DialTimeout {
			t.Errorf("gave up after %v, want one dial timeout for all nodes and connections", waited)
		}
	})
}

// Whoever waits for a node leaves when its context ends. The attempt goes on,
// and the next caller finds the node connected.
func TestAddNode_ContextBoundsTheWaitNotTheAttempt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := startNetwork(t)
		pool, err := New(t.Context(), []string{"live:1"}, n.config())
		if err != nil {
			t.Fatal(err)
		}
		defer pool.Close()
		n.set(n.refuse, "slow:1", true)

		start := time.Now()
		ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
		defer cancel()
		if err := pool.AddNode(ctx, "slow:1"); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("got %v, want the caller's deadline", err)
		}
		if waited := time.Since(start); waited != 100*time.Millisecond {
			t.Fatalf("waited %v past a deadline of 100ms", waited)
		}
		n.set(n.refuse, "slow:1", false)
		time.Sleep(n.config().DialTimeout)
		if got := pool.Addresses(); !slices.Contains(got, "slow:1") {
			t.Fatalf("connected to %v: the attempt ended with its first caller", got)
		}
	})
}

// A name server that does not answer for one host does not keep the pool from
// the others, and that host is still dialed, by name.
func TestNew_UnresolvedHostDoesNotHoldUpTheOthers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := startNetwork(t)
		cfg := n.config()
		cfg.ResolveDNS = true
		cfg.LookupIP = func(ctx context.Context, host string) ([]net.IPAddr, error) {
			if host == "unresolved" {
				<-ctx.Done()
				return nil, ctx.Err()
			}
			return []net.IPAddr{{IP: net.IPv4(10, 0, 0, 1)}, {IP: net.IPv4(10, 0, 0, 2)}}, nil
		}
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		pool, err := New(ctx, []string{"unresolved:1", "node:1"}, cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer pool.Close()
		pool.AwaitBootstrap(ctx, time.Second)
		if got, want := pool.Addresses(), []string{"unresolved:1", "10.0.0.1:1", "10.0.0.2:1"}; !slices.Equal(got, want) {
			t.Fatalf("connected to %v, want %v", got, want)
		}
	})
}
