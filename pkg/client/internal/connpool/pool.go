package connpool

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"github.com/jatin711-debug/cronos_db_golang/pkg/utils"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ErrNodeNotFound is returned when the requested address is not present in the pool.
var ErrNodeNotFound = errors.New("node not found in pool")

var errPoolClosed = errors.New("pool is closed")

const (
	// lookupTimeout bounds how long resolving one bootstrap host name may hold
	// up the others. A name that takes longer is dialed as it is, and resolved
	// by the dial.
	lookupTimeout = 2 * time.Second
	// A bootstrap node that could not be reached is tried again after
	// bootstrapRetryMin, and then at growing intervals up to bootstrapRetryMax,
	// until it answers or the pool is closed.
	bootstrapRetryMin = time.Second
	bootstrapRetryMax = 10 * time.Second
)

// Config controls pool dialing behavior.
type Config struct {
	// ConnectionsPerNode is how many ClientConns to keep open per node address.
	ConnectionsPerNode int
	// DialTimeout bounds one attempt to connect to a node.
	DialTimeout time.Duration
	// ResolveDNS expands bootstrap hostnames to multiple addresses when true.
	ResolveDNS bool
	// LookupIP resolves a bootstrap host name; nil uses net.DefaultResolver.
	LookupIP func(ctx context.Context, host string) ([]net.IPAddr, error)
	// DialOptions are passed to grpc.NewClient / Dial for every connection.
	DialOptions []grpc.DialOption
}

// nodeState holds the connection set for a single node address.
type nodeState struct {
	conns []*grpc.ClientConn // pooled connections for this address
	next  atomic.Uint64      // round-robin cursor for connection selection
}

// dial is one attempt to connect to a node. Everyone who needs the node while
// it runs waits for the same one.
type dial struct {
	done chan struct{} // closed once a connection is up or the attempt failed
	err  error         // why no connection came up; set before done is closed
}

// Pool maintains per-node gRPC connection pools and typed service clients.
type Pool struct {
	cfg Config // dial and pool sizing settings

	ctx    context.Context    // ends with Close; every dial runs under it
	cancel context.CancelFunc // ends ctx
	wg     sync.WaitGroup     // waits for dials and bootstrap retries

	mu    sync.RWMutex          // guards the fields below
	nodes map[string]*nodeState // address → connection set
	// order lists the connected nodes: the bootstrap nodes as they were
	// configured, whichever of them answered first, then the others as they
	// were added.
	order      []string
	bootstrap  map[string]int      // bootstrap address → position in the configured list
	connecting map[string]struct{} // bootstrap nodes whose first attempt still runs
	settled    chan struct{}       // closed when connecting is empty
	dialing    map[string]*dial    // in-flight dials by address
	closed     bool                // true after Close; no dial starts any more
}

// New creates a pool and connects to all bootstrap nodes at once. It returns as
// soon as one of them is connected: the others go on connecting in the
// background, and one that does not answer is tried again until it does or the
// pool is closed. When none can be reached New returns why.
func New(ctx context.Context, bootstrap []string, cfg Config) (*Pool, error) {
	if cfg.ConnectionsPerNode <= 0 {
		return nil, fmt.Errorf("connections_per_node must be > 0")
	}
	if cfg.DialTimeout <= 0 {
		return nil, fmt.Errorf("dial_timeout must be > 0")
	}
	if len(cfg.DialOptions) == 0 {
		return nil, fmt.Errorf("at least one dial option is required")
	}
	if cfg.LookupIP == nil {
		cfg.LookupIP = net.DefaultResolver.LookupIPAddr
	}

	p := &Pool{
		cfg:        cfg,
		nodes:      make(map[string]*nodeState),
		order:      make([]string, 0),
		bootstrap:  make(map[string]int),
		connecting: make(map[string]struct{}),
		settled:    make(chan struct{}),
		dialing:    make(map[string]*dial),
	}

	expanded := p.expandBootstrap(ctx, bootstrap)
	if len(expanded) == 0 {
		return nil, fmt.Errorf("no nodes available")
	}
	p.ctx, p.cancel = context.WithCancel(context.Background())
	for i, addr := range expanded {
		p.bootstrap[addr] = i
		p.connecting[addr] = struct{}{}
	}
	first := make(chan error, len(expanded))
	p.wg.Add(len(expanded))
	for _, addr := range expanded {
		utils.GoSafe("connect-bootstrap-node", func() {
			defer p.wg.Done()
			p.connectBootstrap(addr, first)
		})
	}

	var lastErr error
	for range expanded {
		select {
		case err := <-first:
			if err == nil {
				return p, nil
			}
			lastErr = err
		case <-ctx.Done():
			_ = p.Close()
			return nil, ctx.Err()
		}
	}
	_ = p.Close()
	return nil, lastErr
}

// connectBootstrap connects to one bootstrap node and keeps at it until it is
// connected or the pool is closed. The outcome of the first attempt goes to
// first.
func (p *Pool) connectBootstrap(addr string, first chan<- error) {
	err := p.AddNode(p.ctx, addr)
	p.mu.Lock()
	delete(p.connecting, addr)
	if len(p.connecting) == 0 {
		close(p.settled)
	}
	p.mu.Unlock()
	first <- err

	for wait := bootstrapRetryMin; err != nil; wait = min(2*wait, bootstrapRetryMax) {
		timer := time.NewTimer(wait)
		select {
		case <-p.ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		err = p.AddNode(p.ctx, addr)
	}
}

// AwaitBootstrap waits until the first attempt to connect to each bootstrap
// node is over, for at most the given time.
func (p *Pool) AwaitBootstrap(ctx context.Context, atMost time.Duration) {
	timer := time.NewTimer(atMost)
	defer timer.Stop()
	select {
	case <-p.settled:
	case <-timer.C:
	case <-ctx.Done():
	}
}

// expandBootstrap lists the addresses to connect to, in the configured order
// and without repeats. Host names are resolved at the same time, so that one
// that does not resolve does not hold up the rest for long.
func (p *Pool) expandBootstrap(ctx context.Context, bootstrap []string) []string {
	resolved := make([][]string, len(bootstrap))
	var wg sync.WaitGroup
	for i, raw := range bootstrap {
		addr := strings.TrimSpace(raw)
		if addr == "" {
			continue
		}
		resolved[i] = []string{addr}
		if !p.cfg.ResolveDNS {
			continue
		}
		host, port, err := net.SplitHostPort(addr)
		if err != nil || net.ParseIP(host) != nil {
			continue
		}
		wg.Add(1)
		utils.GoSafe("resolve-bootstrap-node", func() {
			defer wg.Done()
			lookupCtx, cancel := context.WithTimeout(ctx, lookupTimeout)
			defer cancel()
			ips, err := p.cfg.LookupIP(lookupCtx, host)
			if err != nil || len(ips) == 0 {
				return
			}
			addrs := make([]string, 0, len(ips))
			for _, ip := range ips {
				addrs = append(addrs, net.JoinHostPort(ip.IP.String(), port))
			}
			resolved[i] = addrs
		})
	}
	wg.Wait()

	seen := make(map[string]struct{}, len(bootstrap))
	result := make([]string, 0, len(bootstrap))
	for _, addrs := range resolved {
		for _, addr := range addrs {
			if _, exists := seen[addr]; exists {
				continue
			}
			seen[addr] = struct{}{}
			result = append(result, addr)
		}
	}
	return result
}

// AddNode connects to a node, unless the pool has it already, and returns once
// it can be used. ctx bounds only the wait: the attempt itself belongs to the
// pool, is shared by everyone who asks for the node meanwhile, and goes on for
// up to DialTimeout for those who ask next. A node that cannot be reached is
// reported with the status Unavailable.
func (p *Pool) AddNode(ctx context.Context, addr string) error {
	addr = strings.TrimSpace(addr)
	if addr == "" {
		return fmt.Errorf("node address is empty")
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return errPoolClosed
	}
	if _, exists := p.nodes[addr]; exists {
		p.mu.Unlock()
		return nil
	}
	d, inFlight := p.dialing[addr]
	if !inFlight {
		d = &dial{done: make(chan struct{})}
		p.dialing[addr] = d
		p.wg.Add(1)
		utils.GoSafe("dial-node", func() {
			defer p.wg.Done()
			p.dialNode(addr, d)
		})
	}
	p.mu.Unlock()

	select {
	case <-d.done:
		return d.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// dialNode opens the connections to a node, all at once. The node can be used
// from the first that comes up; the others join it as they do.
func (p *Pool) dialNode(addr string, d *dial) {
	ctx, cancel := context.WithTimeout(p.ctx, p.cfg.DialTimeout)
	defer cancel()

	type outcome struct {
		conn *grpc.ClientConn
		err  error
	}
	outcomes := make(chan outcome, p.cfg.ConnectionsPerNode)
	for i := 0; i < p.cfg.ConnectionsPerNode; i++ {
		utils.GoSafe("dial-node-connection", func() {
			opts := append([]grpc.DialOption{}, p.cfg.DialOptions...)
			// Block until the connection is up, and say why it is not.
			opts = append(opts, grpc.WithBlock(), grpc.WithReturnConnectionError())
			conn, err := grpc.DialContext(ctx, addr, opts...)
			outcomes <- outcome{conn: conn, err: err}
		})
	}

	var state *nodeState
	var lastErr error
	for i := 0; i < p.cfg.ConnectionsPerNode; i++ {
		o := <-outcomes
		if o.err != nil {
			lastErr = o.err
			continue
		}
		p.mu.Lock()
		switch {
		case p.closed:
			lastErr = errPoolClosed
		case state == nil:
			state = &nodeState{conns: []*grpc.ClientConn{o.conn}}
			p.nodes[addr] = state
			p.insertInOrder(addr)
			p.finish(addr, d, nil)
			o.conn = nil
		case p.nodes[addr] == state:
			state.conns = append(state.conns, o.conn)
			o.conn = nil
		}
		p.mu.Unlock()
		if o.conn != nil {
			// The pool was closed or the node removed in the meantime.
			_ = o.conn.Close()
		}
	}
	if state != nil {
		return
	}

	p.mu.Lock()
	if p.closed {
		p.finish(addr, d, errPoolClosed)
	} else {
		p.finish(addr, d, status.Errorf(codes.Unavailable, "connect to node %s: %v", addr, lastErr))
	}
	p.mu.Unlock()
}

// finish ends a dial and lets those who wait for it go on. The caller holds mu.
func (p *Pool) finish(addr string, d *dial, err error) {
	delete(p.dialing, addr)
	d.err = err
	close(d.done)
}

// insertInOrder adds a connected node to order. The caller holds mu.
func (p *Pool) insertInOrder(addr string) {
	rank := func(addr string) int {
		if i, ok := p.bootstrap[addr]; ok {
			return i
		}
		return len(p.bootstrap)
	}
	at := len(p.order)
	for at > 0 && rank(p.order[at-1]) > rank(addr) {
		at--
	}
	p.order = slices.Insert(p.order, at, addr)
}

// IsBootstrap reports whether addr is one of the addresses the pool was
// created with.
func (p *Pool) IsBootstrap(addr string) bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	_, ok := p.bootstrap[addr]
	return ok
}

// Connecting returns the bootstrap nodes that the pool has not heard from yet:
// the first attempt to connect to them still runs.
func (p *Pool) Connecting() []string {
	p.mu.RLock()
	defer p.mu.RUnlock()

	out := make([]string, 0, len(p.connecting))
	for addr := range p.connecting {
		if _, connected := p.nodes[addr]; !connected {
			out = append(out, addr)
		}
	}
	slices.SortFunc(out, func(a, b string) int { return p.bootstrap[a] - p.bootstrap[b] })
	return out
}

// Addresses returns the connected nodes.
func (p *Pool) Addresses() []string {
	p.mu.RLock()
	defer p.mu.RUnlock()

	out := make([]string, len(p.order))
	copy(out, p.order)
	return out
}

// RemoveNode retires a discovered endpoint. Existing streams are cancelled so
// their normal reconnect path can follow the current metadata.
func (p *Pool) RemoveNode(addr string) {
	p.mu.Lock()
	state := p.nodes[addr]
	delete(p.nodes, addr)
	for i, known := range p.order {
		if known == addr {
			p.order = append(p.order[:i], p.order[i+1:]...)
			break
		}
	}
	p.mu.Unlock()
	if state != nil {
		for _, conn := range state.conns {
			_ = conn.Close()
		}
	}
}

func (p *Pool) getConn(addr string) (*grpc.ClientConn, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()

	if p.closed {
		return nil, errPoolClosed
	}
	state, exists := p.nodes[addr]
	if !exists || len(state.conns) == 0 {
		return nil, fmt.Errorf("%w: %s", ErrNodeNotFound, addr)
	}
	idx := state.next.Add(1)
	return state.conns[idx%uint64(len(state.conns))], nil
}

// PartitionClient returns a partition service client for a specific node address.
func (p *Pool) PartitionClient(addr string) (types.PartitionServiceClient, error) {
	conn, err := p.getConn(addr)
	if err != nil {
		return nil, err
	}
	return types.NewPartitionServiceClient(conn), nil
}

// EventClient returns an event service client for a specific node address.
func (p *Pool) EventClient(addr string) (types.EventServiceClient, error) {
	conn, err := p.getConn(addr)
	if err != nil {
		return nil, err
	}
	return types.NewEventServiceClient(conn), nil
}

// Close closes all pooled connections and stops connecting to nodes.
func (p *Pool) Close() error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	nodes := p.nodes
	p.nodes = map[string]*nodeState{}
	p.order = nil
	p.mu.Unlock()

	p.cancel()
	var firstErr error
	for _, state := range nodes {
		for _, conn := range state.conns {
			if err := conn.Close(); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	}
	p.wg.Wait()
	return firstErr
}
