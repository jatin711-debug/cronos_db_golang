package cluster

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"sync"
	"time"

	"github.com/hashicorp/memberlist"
)

// MemberlistMembership is a MembershipService implementation backed by HashiCorp
// Memberlist (SWIM). It provides production-grade failure detection with lower
// overhead than the custom TCP heartbeat Membership implementation.
type MemberlistMembership struct {
	config    *ClusterConfig
	list      *memberlist.Memberlist
	localNode *Node
	nodes     map[string]*Node
	nodesMu   sync.RWMutex
	onJoinCb  func(node *Node)
	onLeaveCb func(node *Node)
	started   bool
	wg        sync.WaitGroup
	eventCh   chan MemberEvent
	quit      chan struct{}
}

// NewMemberlistMembership creates a new membership using HashiCorp Memberlist.
func NewMemberlistMembership(config *ClusterConfig) (*MemberlistMembership, error) {
	localNode := &Node{
		ID:           config.NodeID,
		Address:      config.GRPCAddr,
		ClientAddr:   config.ClientAddr,
		Capabilities: normalizeCapabilities(config.Capabilities),
		GossipAddr:   config.BindAddr,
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

	mm := &MemberlistMembership{
		config:    config,
		localNode: localNode,
		nodes:     make(map[string]*Node),
		eventCh:   make(chan MemberEvent, 100),
		quit:      make(chan struct{}),
	}
	mm.nodes[localNode.ID] = localNode

	return mm, nil
}

// Start initializes memberlist and joins the cluster.
func (mm *MemberlistMembership) Start(ctx context.Context) error {
	mm.nodesMu.Lock()
	if mm.started {
		mm.nodesMu.Unlock()
		return fmt.Errorf("already started")
	}
	mm.nodesMu.Unlock()

	conf := memberlist.DefaultLANConfig()
	conf.Name = mm.config.NodeID
	conf.BindAddr = mm.bindHost()
	conf.BindPort = mm.bindPort()
	conf.AdvertiseAddr = mm.advertiseHost()
	conf.AdvertisePort = mm.advertisePort()
	conf.ProbeInterval = mm.config.HeartbeatInterval
	conf.ProbeTimeout = mm.config.FailureTimeout
	conf.SuspicionMult = 3
	conf.Delegate = &mlDelegate{mm: mm}
	conf.Events = &mlEventDelegate{mm: mm}

	list, err := memberlist.Create(conf)
	if err != nil {
		return fmt.Errorf("create memberlist: %w", err)
	}
	mm.nodesMu.Lock()
	mm.list = list
	mm.started = true
	mm.nodesMu.Unlock()

	// Join existing cluster if seeds provided
	if len(mm.config.SeedNodes) > 0 {
		n, err := list.Join(mm.config.SeedNodes)
		if err != nil {
			log.Printf("[MEMBERSHIP] Failed to join all seeds: %v (joined %d)", err, n)
		} else {
			log.Printf("[MEMBERSHIP] Joined %d seed nodes", n)
		}
	}

	log.Printf("[MEMBERSHIP] Memberlist started on %s:%d", conf.BindAddr, conf.BindPort)
	return nil
}

// Stop gracefully leaves the cluster and shuts down memberlist.
func (mm *MemberlistMembership) Stop() {
	mm.nodesMu.Lock()
	if !mm.started {
		mm.nodesMu.Unlock()
		return
	}
	mm.started = false
	list := mm.list
	quit := mm.quit
	mm.nodesMu.Unlock()

	close(quit)
	if list != nil {
		if err := list.Leave(5 * time.Second); err != nil {
			log.Printf("[MEMBERSHIP] Leave error: %v", err)
		}
		if err := list.Shutdown(); err != nil {
			log.Printf("[MEMBERSHIP] Shutdown error: %v", err)
		}
	}
	mm.wg.Wait()
}

// AnnounceLeaving tells the other nodes that this one is about to stop.
func (mm *MemberlistMembership) AnnounceLeaving(ctx context.Context) {
	mm.nodesMu.RLock()
	list := mm.list
	mm.nodesMu.RUnlock()
	if list == nil {
		return
	}
	timeout := leavingSendTimeout
	if deadline, ok := ctx.Deadline(); ok {
		timeout = min(timeout, max(time.Until(deadline), time.Millisecond))
	}
	if err := list.Leave(timeout); err != nil {
		log.Printf("[MEMBERSHIP] Leave error: %v", err)
	}
}

// Join is a no-op for memberlist (discovery is automatic via gossip).
func (mm *MemberlistMembership) Join(node *Node) error {
	// Memberlist auto-discovers via gossip; manual join not needed.
	return nil
}

// Leave removes a node from the cluster view.
func (mm *MemberlistMembership) Leave(nodeID string) error {
	mm.nodesMu.Lock()
	delete(mm.nodes, nodeID)
	mm.nodesMu.Unlock()
	return nil
}

// GetNodes returns clones of all known nodes.
func (mm *MemberlistMembership) GetNodes() []*Node {
	mm.nodesMu.RLock()
	defer mm.nodesMu.RUnlock()

	nodes := make([]*Node, 0, len(mm.nodes))
	for _, n := range mm.nodes {
		nodes = append(nodes, n.clone())
	}
	return nodes
}

// GetAliveNodes returns clones of alive nodes.
func (mm *MemberlistMembership) GetAliveNodes() []*Node {
	mm.nodesMu.RLock()
	defer mm.nodesMu.RUnlock()

	var alive []*Node
	for _, n := range mm.nodes {
		if n.State == NodeStateAlive || n.State == NodeStateSuspect {
			alive = append(alive, n.clone())
		}
	}
	return alive
}

// GetLocalNode returns a clone of the local node.
func (mm *MemberlistMembership) GetLocalNode() *Node {
	mm.nodesMu.RLock()
	defer mm.nodesMu.RUnlock()
	return mm.localNode.clone()
}

// GetNode returns a cloned node by ID.
func (mm *MemberlistMembership) GetNode(nodeID string) (*Node, error) {
	mm.nodesMu.RLock()
	defer mm.nodesMu.RUnlock()
	node, ok := mm.nodes[nodeID]
	if !ok {
		return nil, fmt.Errorf("node %s not found", nodeID)
	}
	return node.clone(), nil
}

// Events returns a channel of membership events.
func (mm *MemberlistMembership) Events() <-chan MemberEvent {
	return mm.eventCh
}

// GetClusterState returns a deep copy of the cluster state.
func (mm *MemberlistMembership) GetClusterState() *ClusterState {
	mm.nodesMu.RLock()
	defer mm.nodesMu.RUnlock()

	nodesCopy := make(map[string]*Node, len(mm.nodes))
	for k, v := range mm.nodes {
		nodesCopy[k] = v.clone()
	}

	return &ClusterState{
		ClusterID: mm.config.ClusterID,
		Nodes:     nodesCopy,
		UpdatedAt: time.Now(),
	}
}

// OnJoin registers a callback for node join events.
func (mm *MemberlistMembership) OnJoin(cb func(node *Node)) {
	mm.nodesMu.Lock()
	mm.onJoinCb = cb
	mm.nodesMu.Unlock()
}

// OnLeave registers a callback for node leave events.
func (mm *MemberlistMembership) OnLeave(cb func(node *Node)) {
	mm.nodesMu.Lock()
	mm.onLeaveCb = cb
	mm.nodesMu.Unlock()
}

// --- internal helpers ---

func (mm *MemberlistMembership) bindHost() string {
	host, _, _ := net.SplitHostPort(mm.config.BindAddr)
	if host == "" {
		host = "0.0.0.0"
	}
	return host
}

func (mm *MemberlistMembership) bindPort() int {
	_, portStr, err := net.SplitHostPort(mm.config.BindAddr)
	if err != nil {
		return 7946
	}
	var port int
	fmt.Sscanf(portStr, "%d", &port)
	if port == 0 {
		port = 7946
	}
	return port
}

func (mm *MemberlistMembership) advertiseHost() string {
	host, _, _ := net.SplitHostPort(mm.config.AdvertiseAddr)
	if host == "" {
		host = mm.bindHost()
	}
	return host
}

func (mm *MemberlistMembership) advertisePort() int {
	_, portStr, err := net.SplitHostPort(mm.config.AdvertiseAddr)
	if err == nil {
		var port int
		if _, scanErr := fmt.Sscanf(portStr, "%d", &port); scanErr == nil && port > 0 {
			return port
		}
	}
	return mm.bindPort()
}

func (mm *MemberlistMembership) nodeFromMember(m *memberlist.Node) *Node {
	node := &Node{
		ID:        m.Name,
		State:     NodeStateAlive,
		JoinedAt:  time.Now(),
		UpdatedAt: time.Now(),
		Meta:      make(map[string]string),
	}
	// Try to decode metadata
	if len(m.Meta) > 0 {
		var meta nodeMeta
		if err := json.Unmarshal(m.Meta, &meta); err == nil {
			node.Address = meta.GRPCAddr
			node.ClientAddr = meta.ClientAddr
			node.Capabilities = normalizeCapabilities(meta.Capabilities)
			node.GossipAddr = meta.GossipAddr
			node.HTTPAddr = meta.HTTPAddr
			node.RaftAddr = meta.RaftAddr
			node.Rack = meta.Rack
			node.Zone = meta.Zone
			node.Region = meta.Region
		}
	}
	return node
}

func (mm *MemberlistMembership) metaBytes() []byte {
	meta := nodeMeta{
		NodeID:       mm.config.NodeID,
		GRPCAddr:     mm.config.GRPCAddr,
		ClientAddr:   mm.config.ClientAddr,
		Capabilities: normalizeCapabilities(mm.config.Capabilities),
		GossipAddr:   mm.config.BindAddr,
		HTTPAddr:     mm.config.HTTPAddr,
		RaftAddr:     mm.config.RaftAddr,
		Rack:         mm.config.Rack,
		Zone:         mm.config.Zone,
		Region:       mm.config.Region,
	}
	data, _ := json.Marshal(meta)
	return data
}

// nodeMeta is the metadata exchanged via memberlist.
type nodeMeta struct {
	// NodeID is this node's unique cluster identifier.
	NodeID string `json:"node_id"`
	// GRPCAddr is the internal cluster gRPC advertise address.
	GRPCAddr string `json:"grpc_addr"`
	// ClientAddr is the address clients reach the public gRPC port at.
	ClientAddr   string   `json:"client_addr,omitempty"`
	Capabilities []string `json:"capabilities,omitempty"`
	// GossipAddr is the membership/gossip advertise address.
	GossipAddr string `json:"gossip_addr"`
	// HTTPAddr is the HTTP (health/UI) advertise address when known.
	HTTPAddr string `json:"http_addr"`
	// RaftAddr is the Raft transport advertise address.
	RaftAddr string `json:"raft_addr"`
	// Rack, Zone, and Region propagate topology labels for rack-aware placement.
	Rack   string `json:"rack,omitempty"`
	Zone   string `json:"zone,omitempty"`
	Region string `json:"region,omitempty"`
}

// mlDelegate implements memberlist.Delegate for metadata exchange.
type mlDelegate struct {
	mm *MemberlistMembership
}

// NodeMeta returns JSON-encoded nodeMeta limited by the memberlist size budget.
func (d *mlDelegate) NodeMeta(limit int) []byte {
	return d.mm.metaBytes()
}

// NotifyMsg implements memberlist.Delegate (no custom user messages).
func (d *mlDelegate) NotifyMsg([]byte) {}

// GetBroadcasts implements memberlist.Delegate (no broadcasts).
func (d *mlDelegate) GetBroadcasts(overhead, limit int) [][]byte { return nil }

// LocalState implements memberlist.Delegate (no push/pull state).
func (d *mlDelegate) LocalState(join bool) []byte { return nil }

// MergeRemoteState implements memberlist.Delegate (no push/pull state).
func (d *mlDelegate) MergeRemoteState(buf []byte, join bool) {}

// mlEventDelegate implements memberlist.EventDelegate for join/leave notifications.
type mlEventDelegate struct {
	mm *MemberlistMembership
}

// NotifyJoin records a newly joined memberlist peer into local membership state.
func (e *mlEventDelegate) NotifyJoin(member *memberlist.Node) {
	node := e.mm.nodeFromMember(member)
	e.mm.nodesMu.Lock()
	e.mm.nodes[node.ID] = node
	cb := e.mm.onJoinCb
	e.mm.nodesMu.Unlock()

	select {
	case e.mm.eventCh <- MemberEvent{Type: EventTypeJoin, Node: node.clone(), Time: time.Now()}:
	default:
	}

	if cb != nil {
		cb(node.clone())
	}
	log.Printf("[MEMBERSHIP] Node joined: %s at %s", member.Name, member.Address())
}

// NotifyLeave marks a departed peer dead and emits a leave event.
func (e *mlEventDelegate) NotifyLeave(member *memberlist.Node) {
	e.mm.nodesMu.Lock()
	if node, ok := e.mm.nodes[member.Name]; ok {
		node.State = NodeStateDead
	}
	cb := e.mm.onLeaveCb
	e.mm.nodesMu.Unlock()

	select {
	case e.mm.eventCh <- MemberEvent{Type: EventTypeLeave, Node: &Node{ID: member.Name}, Time: time.Now()}:
	default:
	}

	if cb != nil {
		cb(&Node{ID: member.Name})
	}
	log.Printf("[MEMBERSHIP] Node left: %s", member.Name)
}

// NotifyUpdate refreshes local state when a peer's memberlist metadata changes.
func (e *mlEventDelegate) NotifyUpdate(member *memberlist.Node) {
	node := e.mm.nodeFromMember(member)
	e.mm.nodesMu.Lock()
	e.mm.nodes[node.ID] = node
	e.mm.nodesMu.Unlock()
}
