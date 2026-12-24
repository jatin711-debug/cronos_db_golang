package cluster

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/json"
	"log"
	"net"
	"time"
)

// handleProbe answers a node that asks whether a cluster exists. It changes
// nothing here: the node that asks is not a member yet.
func (m *Membership) handleProbe(conn net.Conn) {
	m.mu.RLock()
	formed := m.clusterFormed
	m.mu.RUnlock()
	json.NewEncoder(conn).Encode(probeAnswer{NodeID: m.localNode.ID, ClusterFormed: formed != nil && formed()})
}

// acceptLoop accepts incoming gossip connections
func (m *Membership) acceptLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-m.stopCh:
			return
		default:
		}

		conn, err := m.listener.Accept()
		if err != nil {
			select {
			case <-ctx.Done():
				return
			case <-m.stopCh:
				return
			default:
				log.Printf("[MEMBERSHIP] Accept error: %v", err)
				continue
			}
		}

		go m.handleConnection(conn)
	}
}

// handleConnection handles an incoming gossip connection in a loop to allow socket reuse
func (m *Membership) handleConnection(conn net.Conn) {
	defer conn.Close()
	if secured, ok := conn.(*tls.Conn); ok {
		// Nothing is known about the caller until it has shown a certificate
		// of this cluster, so it gets little time to do that, and nothing it
		// sends is read before.
		ctx, cancel := context.WithTimeout(m.dialCtx(), peerHandshakeTimeout)
		err := secured.HandshakeContext(ctx)
		cancel()
		if err != nil {
			m.logRefusedPeer(conn.RemoteAddr(), err)
			return
		}
	}
	scanner := bufio.NewScanner(conn)

	for {
		// Reset the deadline for each message
		conn.SetDeadline(time.Now().Add(10 * time.Second))
		if !scanner.Scan() {
			break
		}
		line := scanner.Bytes()
		if len(line) == 0 {
			continue
		}

		// Parse message
		var msg GossipMessage
		if err := json.Unmarshal(line, &msg); err != nil {
			log.Printf("[MEMBERSHIP] Failed to parse gossip message: %v", err)
			return
		}

		// Handle message based on type
		switch msg.Type {
		case "join":
			m.handleJoinRequest(conn, &msg)
			return
		case "heartbeat":
			m.handleHeartbeatMessage(&msg)
		case messageLeaving:
			m.handleLeaving(&msg)
		case "state":
			m.handleStateRequest(conn)
			return
		case "node_joined":
			m.handleNodeJoinedBroadcast(&msg)
			return
		case "probe":
			m.handleProbe(conn)
			return
		default:
			log.Printf("[MEMBERSHIP] Unknown message type: %s", msg.Type)
		}
	}
}

// peerHandshakeTimeout bounds the TLS handshake of a caller, and
// refusedLogInterval how often a refused caller is logged.
const (
	peerHandshakeTimeout = 5 * time.Second
	refusedLogInterval   = 30 * time.Second
)

// logRefusedPeer reports a caller that did not get through the TLS
// handshake: a node of this cluster that runs without TLS or with a
// certificate of another CA, or something that is not a node at all.
func (m *Membership) logRefusedPeer(remote net.Addr, err error) {
	now := time.Now().UnixNano()
	last := m.refusedLogged.Load()
	if now-last < int64(refusedLogInterval) || !m.refusedLogged.CompareAndSwap(last, now) {
		return
	}
	log.Printf("[MEMBERSHIP] Refused a connection from %s: it did not complete the mutual TLS handshake (%v). A node of this cluster must use the cluster's certificates on its membership port", remote, err)
}

// dial connects to the membership port of another node.
func (m *Membership) dial(ctx context.Context, addr string, timeout time.Duration) (net.Conn, error) {
	return dialPeer(ctx, addr, timeout, m.config.dialTLS())
}

// GossipMessage is the wire format for the custom TCP gossip protocol
// (join, heartbeat, leaving, state, node_joined, probe).
type GossipMessage struct {
	// Type is the message kind: "join", "heartbeat", "leaving", "state",
	// "node_joined" or "probe". A node ignores a kind it does not know.
	Type string `json:"type"`
	// NodeID is the sender (or subject) node identifier.
	NodeID string `json:"node_id"`
	// Address is the node's cluster gRPC address (replication, Raft).
	Address string `json:"address"`
	// ClientAddr is the address clients reach the node's public gRPC port
	// at, if it has one. Nodes of v0.6.0 neither send nor read it.
	ClientAddr string `json:"client_addr,omitempty"`
	// Capabilities are what the node's build advertises. A message without
	// them, which is what nodes of v0.7.0 and before send, means none.
	Capabilities []string `json:"capabilities,omitempty"`
	// GossipAddr is the node's gossip/membership address for heartbeats.
	GossipAddr string `json:"gossip_addr"`
	// RaftAddr is the node's Raft transport address.
	RaftAddr string `json:"raft_addr"`
	// Rack, Zone, and Region propagate topology labels for rack-aware placement.
	Rack   string `json:"rack,omitempty"`
	Zone   string `json:"zone,omitempty"`
	Region string `json:"region,omitempty"`
	// Timestamp is a wall-clock timestamp used for skew detection on heartbeats.
	Timestamp int64 `json:"timestamp"`
}

// handleJoinRequest handles a node join request
func (m *Membership) handleJoinRequest(conn net.Conn, msg *GossipMessage) {
	if msg.NodeID == m.localNode.ID {
		// This node, reached through its own entry in a seed list. Its record
		// stays as it is; the reply names it alone, which tells the caller so.
		json.NewEncoder(conn).Encode(map[string]interface{}{"success": true, "nodes": []*Node{m.GetLocalNode()}})
		return
	}
	node := &Node{
		ID:           msg.NodeID,
		Address:      msg.Address,
		ClientAddr:   msg.ClientAddr,
		Capabilities: normalizeCapabilities(msg.Capabilities),
		GossipAddr:   msg.GossipAddr,
		RaftAddr:     msg.RaftAddr,
		Rack:         msg.Rack,
		Zone:         msg.Zone,
		Region:       msg.Region,
		State:        NodeStateAlive,
		Role:         NodeRoleFollower,
		JoinedAt:     time.Now(),
		UpdatedAt:    time.Now(),
	}

	if err := m.Join(node); err != nil {
		response := map[string]interface{}{"success": false, "error": err.Error()}
		json.NewEncoder(conn).Encode(response)
		return
	}

	// Notify other nodes about the new node
	go m.broadcastNodeJoined(node.clone())

	// Send back only alive cloned nodes so dead peers are not resurrected
	// and JSON encoding outside m.mu cannot race with state mutations.
	m.mu.RLock()
	nodes := make([]*Node, 0, len(m.nodes))
	for _, n := range m.nodes {
		if n.State == NodeStateAlive {
			nodes = append(nodes, n.clone())
		}
	}
	m.mu.RUnlock()

	response := map[string]interface{}{
		"success": true,
		"nodes":   nodes,
	}
	json.NewEncoder(conn).Encode(response)
}

// handleHeartbeatMessage handles a heartbeat.
//
// A heartbeat is also how two nodes that lost each other meet again. Nodes
// keep sending them to the nodes they count as failed, and each one says where
// its sender is found, so a node is taken back as soon as it is heard from,
// and a node that restarted with nothing on its list learns who is there from
// the heartbeats the others still send it.
func (m *Membership) handleHeartbeatMessage(msg *GossipMessage) {
	if msg.NodeID == "" || msg.NodeID == m.localNode.ID {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	if left, ok := m.leftAt[msg.NodeID]; ok {
		if msg.Timestamp <= left {
			return // sent before it said that it leaves, and overtaken by that
		}
		delete(m.leftAt, msg.NodeID)
	}
	node, exists := m.nodes[msg.NodeID]
	switch {
	case exists && movedTo(node, msg):
		// It restarted somewhere else. The record is replaced, not changed:
		// others may be reading the old one.
		moved := *node.clone()
		oldRaft := node.RaftAddr
		moved.Address, moved.GossipAddr, moved.RaftAddr = orElse(msg.Address, node.Address), orElse(msg.GossipAddr, node.GossipAddr), orElse(msg.RaftAddr, node.RaftAddr)
		moved.ClientAddr = orElse(msg.ClientAddr, node.ClientAddr)
		moved.Rack, moved.Zone, moved.Region = orElse(msg.Rack, node.Rack), orElse(msg.Zone, node.Zone), orElse(msg.Region, node.Region)
		moved.Capabilities = normalizeCapabilities(msg.Capabilities)
		moved.State, moved.UpdatedAt = NodeStateAlive, time.Now()
		m.nodes[msg.NodeID] = &moved
		m.state.Nodes[msg.NodeID] = &moved
		log.Printf("[MEMBERSHIP] Node %s is now at gossip=%s", msg.NodeID, moved.GossipAddr)
		m.emitEvent(EventTypeJoin, moved.clone())
		if m.onJoin != nil && moved.RaftAddr != "" && moved.RaftAddr != oldRaft {
			go m.onJoin(moved.clone())
		}
	case exists && !sameCapabilities(node.Capabilities, msg.Capabilities):
		// It runs another build than before. What it advertises now replaces
		// what it did, unlike its addresses: a heartbeat without capabilities
		// comes from a build that has none.
		changed := *node.clone()
		changed.Capabilities = normalizeCapabilities(msg.Capabilities)
		changed.Rack, changed.Zone, changed.Region = orElse(msg.Rack, node.Rack), orElse(msg.Zone, node.Zone), orElse(msg.Region, node.Region)
		changed.State, changed.UpdatedAt = NodeStateAlive, time.Now()
		m.nodes[msg.NodeID] = &changed
		m.state.Nodes[msg.NodeID] = &changed
		log.Printf("[MEMBERSHIP] Node %s now advertises capabilities %v", msg.NodeID, changed.Capabilities)
		if node.State != NodeStateAlive {
			m.emitEvent(EventTypeJoin, changed.clone())
		} else {
			m.emitEvent(EventTypeUpdate, changed.clone())
		}
		if m.onJoin != nil && len(changed.Capabilities) > len(node.Capabilities) {
			go m.onJoin(changed.clone())
		}
	case exists:
		updated := node.clone()
		updated.UpdatedAt = time.Now()
		if msg.Rack != "" {
			updated.Rack = msg.Rack
		}
		if msg.Zone != "" {
			updated.Zone = msg.Zone
		}
		if msg.Region != "" {
			updated.Region = msg.Region
		}
		wasAlive := node.State == NodeStateAlive
		if !wasAlive {
			updated.State = NodeStateAlive
		}
		m.nodes[msg.NodeID] = updated
		m.state.Nodes[msg.NodeID] = updated
		if !wasAlive {
			log.Printf("[MEMBERSHIP] Node %s is heard from again", msg.NodeID)
			m.emitEvent(EventTypeJoin, updated)
		}
	case msg.GossipAddr != "":
		node = &Node{
			ID:           msg.NodeID,
			Address:      msg.Address,
			ClientAddr:   msg.ClientAddr,
			Capabilities: normalizeCapabilities(msg.Capabilities),
			GossipAddr:   msg.GossipAddr,
			RaftAddr:     msg.RaftAddr,
			Rack:         msg.Rack,
			Zone:         msg.Zone,
			Region:       msg.Region,
			State:        NodeStateAlive,
			Role:         NodeRoleFollower,
			JoinedAt:     time.Now(),
			UpdatedAt:    time.Now(),
		}
		m.nodes[node.ID] = node
		m.state.Nodes[node.ID] = node
		m.state.UpdatedAt = time.Now()
		log.Printf("[MEMBERSHIP] Learned about node %s at gossip=%s from its heartbeat", node.ID, node.GossipAddr)
		m.emitEvent(EventTypeJoin, node.clone())
		if m.onJoin != nil {
			go m.onJoin(node.clone())
		}
	}

	// Clock skew detection
	if msg.Timestamp > 0 {
		skew := msg.Timestamp - time.Now().UnixMilli()
		if skew < 0 {
			skew = -skew
		}
		if skew > 5000 { // 5 seconds threshold
			log.Printf("[MEMBERSHIP] WARNING: Clock skew detected with node %s: %d ms", msg.NodeID, skew)
		}
	}
}

// movedTo reports whether a heartbeat names another address for a node than
// the one on record. An address the heartbeat leaves out, as a node of an
// older version does with its client address, is not a change.
func movedTo(node *Node, msg *GossipMessage) bool {
	return (msg.Address != "" && msg.Address != node.Address) ||
		(msg.ClientAddr != "" && msg.ClientAddr != node.ClientAddr) ||
		(msg.GossipAddr != "" && msg.GossipAddr != node.GossipAddr) ||
		(msg.RaftAddr != "" && msg.RaftAddr != node.RaftAddr)
}

func orElse(value, fallback string) string {
	if value != "" {
		return value
	}
	return fallback
}

// handleNodeJoinedBroadcast handles notification that a new node joined
func (m *Membership) handleNodeJoinedBroadcast(msg *GossipMessage) {
	if msg.NodeID == m.localNode.ID {
		return // Ignore broadcast about ourselves
	}

	m.mu.RLock()
	_, exists := m.nodes[msg.NodeID]
	m.mu.RUnlock()

	if exists {
		return // Already know about this node
	}

	node := &Node{
		ID:           msg.NodeID,
		Address:      msg.Address,
		ClientAddr:   msg.ClientAddr,
		Capabilities: normalizeCapabilities(msg.Capabilities),
		GossipAddr:   msg.GossipAddr,
		RaftAddr:     msg.RaftAddr,
		Rack:         msg.Rack,
		Zone:         msg.Zone,
		Region:       msg.Region,
		State:        NodeStateAlive,
		Role:         NodeRoleFollower,
		JoinedAt:     time.Now(),
		UpdatedAt:    time.Now(),
	}

	if err := m.Join(node); err != nil {
		log.Printf("[MEMBERSHIP] Failed to process node_joined broadcast for %s: %v", msg.NodeID, err)
		return
	}
	log.Printf("[MEMBERSHIP] Learned about node %s at gossip=%s via broadcast", msg.NodeID, msg.GossipAddr)
}

// broadcastNodeJoined notifies all existing nodes about a new node
func (m *Membership) broadcastNodeJoined(newNode *Node) {
	m.mu.RLock()
	nodes := make([]*Node, 0, len(m.nodes))
	for _, n := range m.nodes {
		if n.ID != m.localNode.ID && n.ID != newNode.ID && n.GossipAddr != "" {
			nodes = append(nodes, n)
		}
	}
	m.mu.RUnlock()

	msg := GossipMessage{
		Type:         "node_joined",
		NodeID:       newNode.ID,
		Address:      newNode.Address,
		ClientAddr:   newNode.ClientAddr,
		Capabilities: newNode.Capabilities,
		GossipAddr:   newNode.GossipAddr,
		RaftAddr:     newNode.RaftAddr,
		Rack:         newNode.Rack,
		Zone:         newNode.Zone,
		Region:       newNode.Region,
		Timestamp:    time.Now().UnixNano(),
	}

	for _, node := range nodes {
		go func(addr string) {
			conn, err := m.dial(m.dialCtx(), addr, 2*time.Second)
			if err != nil {
				return
			}
			defer conn.Close()
			json.NewEncoder(conn).Encode(msg)
		}(node.GossipAddr)
	}
}

// handleStateRequest sends current cluster state.
// Marshals under m.mu.RLock and performs network I/O outside the lock.
func (m *Membership) handleStateRequest(conn net.Conn) {
	m.mu.RLock()
	data, err := json.Marshal(m.state)
	m.mu.RUnlock()
	if err != nil {
		return
	}
	_, _ = conn.Write(append(data, '\n'))
}
