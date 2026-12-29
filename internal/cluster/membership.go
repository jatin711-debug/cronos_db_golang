package cluster

import (
	"context"
	"fmt"
	"log"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// MembershipService defines the interface for cluster membership implementations
// (custom TCP gossip or HashiCorp Memberlist).
type MembershipService interface {
	// Start begins membership listeners and join/heartbeat loops.
	Start(ctx context.Context) error
	// Stop shuts down membership and releases network resources.
	Stop()
	// Join adds or updates a node in the membership view.
	Join(node *Node) error
	// Leave removes a node from the membership view.
	Leave(nodeID string) error
	// GetNode returns a node by ID.
	GetNode(nodeID string) (*Node, error)
	// GetNodes returns all known nodes.
	GetNodes() []*Node
	// GetAliveNodes returns nodes currently considered alive.
	GetAliveNodes() []*Node
	// GetLocalNode returns this process's local node descriptor.
	GetLocalNode() *Node
	// GetClusterState returns a snapshot of cluster membership state.
	GetClusterState() *ClusterState
	// Events returns a channel of membership change events.
	Events() <-chan MemberEvent
	// OnJoin registers a callback invoked when a node joins.
	OnJoin(cb func(node *Node))
	// OnLeave registers a callback invoked when a node leaves.
	OnLeave(cb func(node *Node))
}

// Membership manages cluster membership and node discovery via a custom TCP
// gossip protocol with heartbeats and failure detection.
type Membership struct {
	mu          sync.RWMutex
	config      *ClusterConfig
	localNode   *Node
	nodes       map[string]*Node
	state       *ClusterState
	eventCh     chan MemberEvent
	stopCh      chan struct{}
	stopOnce    sync.Once
	ctx         context.Context
	listener    net.Listener
	gossipConns map[string]*gossipConn // Persistent connections for heartbeats
	connMu      sync.Mutex             // Protects gossipConns, unreachable, and stopped
	stopped     bool

	// Callbacks
	onJoin   func(node *Node)
	onLeave  func(node *Node)
	onUpdate func(node *Node)

	// droppedEvents counts membership events dropped due to a full event channel.
	droppedEvents atomic.Uint64

	// heartbeatRound counts heartbeat rounds, to pace how often nodes counted
	// as dead are tried.
	heartbeatRound atomic.Uint64
	// unreachable names the nodes the last heartbeat could not be sent to, so
	// that the failure is logged once. Guarded by connMu.
	unreachable map[string]bool
	// lastDetect is when the failure detector last ran. Guarded by mu.
	lastDetect time.Time
	// refusedLogged is when a caller that failed the TLS handshake was last
	// logged, in Unix nanoseconds. Such callers can come every second.
	refusedLogged atomic.Int64
	// clusterFormed says whether this node belongs to a cluster, for nodes
	// that ask before they create one. Guarded by mu.
	clusterFormed func() bool
	// leaving is set once this node has told the others that it stops. It
	// sends no heartbeats from then on.
	leaving atomic.Bool
	// leftAt is, per node that said it leaves, when that was by its own clock,
	// in Unix milliseconds. Guarded by mu. See handleLeaving.
	leftAt map[string]int64
}

// SetClusterFormed sets what this node answers when another asks whether a
// cluster exists.
func (m *Membership) SetClusterFormed(formed func() bool) {
	m.mu.Lock()
	m.clusterFormed = formed
	m.mu.Unlock()
}

// deadProbeRounds is how many heartbeat rounds pass between attempts to reach
// a node that is counted as dead.
const deadProbeRounds = 5

// gossipConn is a connection heartbeats are sent on, and when it was opened.
type gossipConn struct {
	mu     sync.Mutex // serializes writes and closes on conn
	conn   net.Conn
	opened time.Time
}

// A heartbeat connection is kept and used again, but only on evidence that it
// works. Writing to it is no evidence: a write succeeds when the bytes are in
// this machine's buffer. When the network between two nodes drops everything,
// each goes on writing heartbeats into a connection that carries nothing, and
// when the network returns that connection does not: the system resends what
// is waiting in it at longer and longer intervals, up to minutes apart. Two
// nodes stayed dead to each other for as long as that took.
//
// So a connection is used again only while the node at its other end is
// being heard from, and for a limited time. Hearing from a node says that
// the path works in its direction at least; the time limit covers a path that
// carries nothing in this direction only.
const (
	// heardWithinRounds is how many heartbeat intervals may have passed since
	// a node was last heard from for its connection to be used again.
	heardWithinRounds = 3
	// gossipConnRounds is how many heartbeat intervals a connection is used.
	gossipConnRounds = 10
)

// MemberEvent represents a membership change event delivered on Events().
type MemberEvent struct {
	// Type is the kind of membership change.
	Type EventType
	// Node is the node affected by the event.
	Node *Node
	// Time is when the event was observed locally.
	Time time.Time
}

// EventType represents the type of membership event.
type EventType int

const (
	// EventTypeJoin indicates a node joined the cluster view.
	EventTypeJoin EventType = iota
	// EventTypeLeave indicates a node left the cluster gracefully.
	EventTypeLeave
	// EventTypeUpdate indicates an existing node's metadata was updated.
	EventTypeUpdate
	// EventTypeFailed indicates a node failed or became suspect.
	EventTypeFailed
)

// String returns a human-readable name for the event type.
func (e EventType) String() string {
	switch e {
	case EventTypeJoin:
		return "join"
	case EventTypeLeave:
		return "leave"
	case EventTypeUpdate:
		return "update"
	case EventTypeFailed:
		return "failed"
	default:
		return "unknown"
	}
}

// NewMembership creates a new membership manager
func NewMembership(config *ClusterConfig) (*Membership, error) {
	localNode := &Node{
		ID:           config.NodeID,
		Address:      config.GRPCAddr,
		ClientAddr:   config.ClientAddr,
		Capabilities: normalizeCapabilities(config.Capabilities),
		GossipAddr:   config.BindAddr, // Gossip address for heartbeats
		HTTPAddr:     config.HTTPAddr,
		RaftAddr:     config.RaftAddr,
		State:        NodeStateAlive,
		Role:         NodeRoleFollower,
		Meta:         make(map[string]string),
		JoinedAt:     time.Now(),
		UpdatedAt:    time.Now(),
		Rack:         config.Rack,
		Zone:         config.Zone,
		Region:       config.Region,
	}

	m := &Membership{
		config:      config,
		localNode:   localNode,
		nodes:       make(map[string]*Node),
		gossipConns: make(map[string]*gossipConn),
		unreachable: make(map[string]bool),
		leftAt:      make(map[string]int64),
		state: &ClusterState{
			ClusterID:  config.ClusterID,
			Nodes:      make(map[string]*Node),
			Partitions: make(map[int32]*PartitionInfo),
			UpdatedAt:  time.Now(),
		},
		eventCh: make(chan MemberEvent, 100),
		stopCh:  make(chan struct{}),
	}

	// Add self to nodes
	m.nodes[localNode.ID] = localNode
	m.state.Nodes[localNode.ID] = localNode

	return m, nil
}

// Start starts the membership manager
func (m *Membership) Start(ctx context.Context) error {
	log.Printf("[MEMBERSHIP] Starting membership manager for node %s", m.localNode.ID)
	m.connMu.Lock()
	m.ctx = ctx
	m.connMu.Unlock()

	// Start gossip listener
	listener, err := listenPeers(m.config.BindAddr, m.config.ServerTLS)
	if err != nil {
		return fmt.Errorf("start gossip listener on %s: %w", m.config.BindAddr, err)
	}
	m.listener = listener
	if m.config.ServerTLS != nil {
		log.Printf("[MEMBERSHIP] Gossip listener started on %s (mutual TLS)", m.config.BindAddr)
	} else {
		log.Printf("[MEMBERSHIP] Gossip listener started on %s", m.config.BindAddr)
	}

	// Accept incoming connections
	go m.acceptLoop(ctx)

	// Start heartbeat sender
	go m.heartbeatLoop(ctx)

	// Start failure detector
	go m.failureDetectorLoop(ctx)

	// Join seed nodes
	if len(m.config.SeedNodes) > 0 {
		go m.joinSeedNodes(ctx)
	}

	return nil
}

// Stop stops the membership manager. Safe to call multiple times.
func (m *Membership) Stop() {
	m.stopOnce.Do(func() { close(m.stopCh) })
	if m.listener != nil {
		m.listener.Close()
	}
	// Mark stopped and close all persistent gossip connections so late dials
	// cannot leak sockets into gossipConns after Stop returns.
	m.connMu.Lock()
	m.stopped = true
	for addr, kept := range m.gossipConns {
		kept.mu.Lock()
		kept.conn.Close()
		kept.mu.Unlock()
		delete(m.gossipConns, addr)
	}
	m.connMu.Unlock()
}

// dialCtx returns the membership lifecycle context, or context.Background() if Start was not called.
func (m *Membership) dialCtx() context.Context {
	m.connMu.Lock()
	ctx := m.ctx
	m.connMu.Unlock()
	if ctx != nil {
		return ctx
	}
	return context.Background()
}

// Join adds a node to the cluster
func (m *Membership) Join(node *Node) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	node = node.clone()
	delete(m.leftAt, node.ID)
	if known, exists := m.nodes[node.ID]; exists {
		// Update existing node
		back := known.State != NodeStateAlive && node.State == NodeStateAlive
		raftChanged := node.RaftAddr != "" && node.RaftAddr != known.RaftAddr
		capsExpanded := len(node.Capabilities) > len(known.Capabilities)
		m.nodes[node.ID] = node
		m.state.Nodes[node.ID] = node
		if back {
			// It was counted as failed and has announced itself again. Those
			// who were told that it failed are told that it is back, or they
			// go on without it: the router took it out of the ring.
			log.Printf("[MEMBERSHIP] Node %s is back", node.ID)
			m.emitEvent(EventTypeJoin, node.clone())
		} else {
			m.emitEvent(EventTypeUpdate, node.clone())
		}
		if m.onJoin != nil && (raftChanged || capsExpanded) {
			go m.onJoin(node.clone())
		}
		return nil
	}

	node.JoinedAt = time.Now()
	node.UpdatedAt = time.Now()
	node.State = NodeStateAlive

	m.nodes[node.ID] = node
	m.state.Nodes[node.ID] = node
	m.state.UpdatedAt = time.Now()

	log.Printf("[MEMBERSHIP] Node %s joined the cluster", node.ID)
	m.emitEvent(EventTypeJoin, node.clone())

	if m.onJoin != nil {
		go m.onJoin(node.clone())
	}

	return nil
}

// Leave removes a node from the cluster
func (m *Membership) Leave(nodeID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	node, exists := m.nodes[nodeID]
	if !exists {
		return fmt.Errorf("node %s not found", nodeID)
	}

	left := node.clone()
	left.State = NodeStateLeft
	left.UpdatedAt = time.Now()
	delete(m.nodes, nodeID)
	delete(m.leftAt, nodeID)
	delete(m.state.Nodes, nodeID)
	m.state.UpdatedAt = time.Now()

	log.Printf("[MEMBERSHIP] Node %s left the cluster", nodeID)
	m.emitEvent(EventTypeLeave, left)

	if m.onLeave != nil {
		go m.onLeave(left)
	}

	return nil
}

// MarkDead marks a node as dead
func (m *Membership) MarkDead(nodeID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	node, exists := m.nodes[nodeID]
	if !exists {
		return fmt.Errorf("node %s not found", nodeID)
	}

	dead := node.clone()
	dead.State = NodeStateDead
	dead.UpdatedAt = time.Now()
	m.nodes[nodeID] = dead
	m.state.Nodes[nodeID] = dead

	log.Printf("[MEMBERSHIP] Node %s marked as dead", nodeID)
	m.emitEvent(EventTypeFailed, dead)

	return nil
}

// GetNode returns a node by ID. Internal mutations copy-on-write so returned
// *Node records are immutable snapshots.
func (m *Membership) GetNode(nodeID string) (*Node, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	node, exists := m.nodes[nodeID]
	if !exists {
		return nil, fmt.Errorf("node %s not found", nodeID)
	}

	return node, nil
}

// GetNodes returns all nodes (copy-on-write immutable snapshots).
func (m *Membership) GetNodes() []*Node {
	m.mu.RLock()
	defer m.mu.RUnlock()

	nodes := make([]*Node, 0, len(m.nodes))
	for _, node := range m.nodes {
		nodes = append(nodes, node)
	}
	return nodes
}

// GetAliveNodes returns all alive nodes (copy-on-write immutable snapshots).
func (m *Membership) GetAliveNodes() []*Node {
	m.mu.RLock()
	defer m.mu.RUnlock()

	nodes := make([]*Node, 0)
	for _, node := range m.nodes {
		if node.State == NodeStateAlive {
			nodes = append(nodes, node)
		}
	}
	return nodes
}

// GetLocalNode returns the local node.
func (m *Membership) GetLocalNode() *Node {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.localNode
}

// GetClusterState returns a deep copy of the current cluster state.
func (m *Membership) GetClusterState() *ClusterState {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.state.clone()
}

// SetLeader sets the cluster leader
func (m *Membership) SetLeader(nodeID string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.state.LeaderID = nodeID
	m.state.UpdatedAt = time.Now()

	// Copy-on-write node role updates so concurrent readers never observe in-place writes.
	for id, node := range m.nodes {
		wantRole := NodeRoleFollower
		if id == nodeID {
			wantRole = NodeRoleLeader
		}
		if node.Role != wantRole {
			updated := node.clone()
			updated.Role = wantRole
			m.nodes[id] = updated
			m.state.Nodes[id] = updated
			if id == m.localNode.ID {
				m.localNode = updated
			}
		}
	}

	log.Printf("[MEMBERSHIP] Leader set to %s", nodeID)
}

// IsLeader returns true if local node is the leader
func (m *Membership) IsLeader() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.state.LeaderID == m.localNode.ID
}

// GetLeader returns the current leader node.
func (m *Membership) GetLeader() *Node {
	m.mu.RLock()
	defer m.mu.RUnlock()

	if m.state.LeaderID == "" {
		return nil
	}
	return m.nodes[m.state.LeaderID]
}

// Events returns the event channel
func (m *Membership) Events() <-chan MemberEvent {
	return m.eventCh
}

// OnJoin sets the callback for join events
func (m *Membership) OnJoin(fn func(node *Node)) {
	m.mu.Lock()
	m.onJoin = fn
	m.mu.Unlock()
}

// OnLeave sets the callback for leave events
func (m *Membership) OnLeave(fn func(node *Node)) {
	m.mu.Lock()
	m.onLeave = fn
	m.mu.Unlock()
}

// OnUpdate sets the callback for update events
func (m *Membership) OnUpdate(fn func(node *Node)) {
	m.mu.Lock()
	m.onUpdate = fn
	m.mu.Unlock()
}

// emitEvent emits a membership event. The channel is bounded; on overflow the
// event is dropped rather than blocking gossip processing. Dropped events are
// counted and logged so the divergence is visible — the Router's periodic
// reconcileRing re-syncs its ring from the authoritative alive-node set, making
// dropped events self-healing rather than permanently divergent.
func (m *Membership) emitEvent(eventType EventType, node *Node) {
	select {
	case m.eventCh <- MemberEvent{
		Type: eventType,
		Node: node,
		Time: time.Now(),
	}:
	default:
		dropped := m.droppedEvents.Add(1)
		log.Printf("[MEMBERSHIP] event channel full, dropped %s event for %s (total dropped=%d; ring self-heals on reconcile)",
			eventType, node.ID, dropped)
	}
}

// Heartbeat represents a heartbeat message exchanged between nodes.
type Heartbeat struct {
	// NodeID is the sending node's identifier.
	NodeID string `json:"node_id"`
	// Address is the sending node's gRPC address.
	Address string `json:"address"`
	// Timestamp is the sender wall-clock time (unix millis or nanos depending on path).
	Timestamp int64 `json:"timestamp"`
	// State is the sender's self-reported membership state.
	State NodeState `json:"state"`
}

// JoinRequest represents a request from a node to join the cluster.
type JoinRequest struct {
	// NodeID is the joining node's identifier.
	NodeID string `json:"node_id"`
	// Address is the joining node's gRPC address.
	Address string `json:"address"`
	// HTTPAddr is the joining node's HTTP address.
	HTTPAddr string `json:"http_addr"`
	// RaftAddr is the joining node's Raft address.
	RaftAddr string `json:"raft_addr"`
}

// JoinResponse represents the result of a join attempt.
type JoinResponse struct {
	// Success is true when the join was accepted.
	Success bool `json:"success"`
	// Error describes why the join was rejected, if any.
	Error string `json:"error,omitempty"`
	// ClusterState is the cluster snapshot returned to the joiner on success.
	ClusterState *ClusterState `json:"cluster_state,omitempty"`
}
