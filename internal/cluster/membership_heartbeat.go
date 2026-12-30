package cluster

import (
	"context"
	"encoding/json"
	"log"
	"time"
)

// heartbeatLoop sends periodic heartbeats to other nodes
func (m *Membership) heartbeatLoop(ctx context.Context) {
	ticker := time.NewTicker(m.config.HeartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-m.stopCh:
			return
		case <-ticker.C:
			m.sendHeartbeats()
		}
	}
}

// sendHeartbeats sends heartbeats to all known nodes.
//
// That includes the nodes counted as failed. Two nodes that cannot reach each
// other for a few seconds each stop hearing from the other, and if they also
// stopped sending, neither would ever learn that the other is back: the two
// would stay apart until one of them was restarted, and a node restarted
// without seeds would stay alone. A node counted as dead is tried less often.
func (m *Membership) sendHeartbeats() {
	round := m.heartbeatRound.Add(1)
	heardSince := time.Now().Add(-heardWithinRounds * m.config.HeartbeatInterval)
	m.mu.RLock()
	nodes := make([]*Node, 0, len(m.nodes))
	heard := make([]bool, 0, len(m.nodes))
	for _, node := range m.nodes {
		if node.ID == m.localNode.ID {
			continue
		}
		if node.State == NodeStateDead && round%deadProbeRounds != 0 {
			continue
		}
		nodes = append(nodes, node)
		heard = append(heard, node.State == NodeStateAlive && node.UpdatedAt.After(heardSince))
	}
	m.mu.RUnlock()

	for i, node := range nodes {
		go m.sendHeartbeat(node, heard[i])
	}
}

// sendHeartbeat sends a heartbeat to a node. heard says whether the node has
// been heard from lately, which is what allows the connection that is open to
// it to be used once more; see gossipConn.
func (m *Membership) sendHeartbeat(node *Node, heard bool) {
	// Create heartbeat message
	hb := &GossipMessage{
		Type:         "heartbeat",
		NodeID:       m.localNode.ID,
		Address:      m.localNode.Address,
		ClientAddr:   m.localNode.ClientAddr,
		Capabilities: m.localNode.Capabilities,
		GossipAddr:   m.localNode.GossipAddr,
		RaftAddr:     m.localNode.RaftAddr,
		Rack:         m.localNode.Rack,
		Zone:         m.localNode.Zone,
		Region:       m.localNode.Region,
		Timestamp:    time.Now().UnixMilli(),
	}
	if m.leaving.Load() {
		// Checked after the time was taken: AnnounceLeaving takes its own once
		// this is set, so a heartbeat that is still sent carries an older one.
		return
	}

	// Use gossip address if available, otherwise fall back to gRPC address
	targetAddr := node.GossipAddr
	if targetAddr == "" {
		targetAddr = node.Address
	}

	data, err := json.Marshal(hb)
	if err != nil {
		return
	}
	line := append(data, '\n')

	// Try sending on persistent connection first
	m.connMu.Lock()
	if m.stopped {
		m.connMu.Unlock()
		return
	}
	kept := m.gossipConns[targetAddr]
	if kept != nil && (!heard || time.Since(kept.opened) > gossipConnRounds*m.config.HeartbeatInterval) {
		delete(m.gossipConns, targetAddr)
		m.connMu.Unlock()
		kept.mu.Lock()
		kept.conn.Close()
		kept.mu.Unlock()
		kept = nil
	} else {
		m.connMu.Unlock()
	}

	if kept != nil {
		kept.mu.Lock()
		kept.conn.SetWriteDeadline(time.Now().Add(2 * time.Second))
		_, err := kept.conn.Write(line)
		if err == nil {
			kept.mu.Unlock()
			return // Success on cached connection
		}
		// Write failed — stale connection, close and reconnect
		kept.conn.Close()
		kept.mu.Unlock()
		m.connMu.Lock()
		if m.gossipConns[targetAddr] == kept {
			delete(m.gossipConns, targetAddr)
		}
		m.connMu.Unlock()
	}

	// Establish new connection using membership lifecycle context
	newConn, err := m.dial(m.dialCtx(), targetAddr, 2*time.Second)
	if err == nil {
		// Send heartbeat on new connection
		newConn.SetWriteDeadline(time.Now().Add(2 * time.Second))
		if _, err = newConn.Write(line); err != nil {
			newConn.Close()
		}
	}

	m.connMu.Lock()
	defer m.connMu.Unlock()
	if err != nil {
		// The node keeps being tried, so only the change is logged.
		if !m.unreachable[node.ID] {
			m.unreachable[node.ID] = true
			log.Printf("[MEMBERSHIP] Heartbeat to %s failed; it will keep being tried: %v", node.ID, err)
		}
		return
	}
	if m.stopped {
		newConn.Close()
		return
	}
	if m.unreachable[node.ID] {
		delete(m.unreachable, node.ID)
		log.Printf("[MEMBERSHIP] Heartbeat to %s is delivered again", node.ID)
	}
	// Cache the connection for future heartbeats
	if old := m.gossipConns[targetAddr]; old != nil {
		old.mu.Lock()
		old.conn.Close()
		old.mu.Unlock()
	}
	m.gossipConns[targetAddr] = &gossipConn{conn: newConn, opened: time.Now()}
}

// failureTimeout is how long a node may be silent before it is suspected.
func (m *Membership) failureTimeout() time.Duration {
	if m.config.FailureTimeout > 0 {
		return m.config.FailureTimeout
	}
	return m.config.HeartbeatInterval * 5
}

// detectInterval is how often the failure detector runs: often enough that a
// node is suspected soon after its timeout, since the partitions it led take no
// publishes before that.
func (m *Membership) detectInterval() time.Duration {
	return min(m.config.HeartbeatInterval, m.failureTimeout()/5)
}

// failureDetectorLoop detects failed nodes
func (m *Membership) failureDetectorLoop(ctx context.Context) {
	ticker := time.NewTicker(m.detectInterval())
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-m.stopCh:
			return
		case <-ticker.C:
			m.detectFailures()
		}
	}
}

// detectFailures checks for failed nodes
func (m *Membership) detectFailures() {
	m.mu.Lock()
	defer m.mu.Unlock()

	suspectAfter := m.failureTimeout()
	deadAfter := suspectAfter * 2
	if m.config.SuspectTimeout > 0 {
		deadAfter = suspectAfter + m.config.SuspectTimeout
	}
	now := time.Now()

	// This check runs five times in a timeout, or more often. When half of one
	// has passed since the last check, this process was not running: frozen,
	// suspended or starved. What it has on record about when it last heard from
	// the others is then as old as the pause and says nothing about them, so
	// they get a full timeout to be heard from before they are suspected.
	paused := !m.lastDetect.IsZero() && now.Sub(m.lastDetect) > suspectAfter/2
	if paused {
		log.Printf("[MEMBERSHIP] This node did not run for %v; waiting to hear from the other nodes before judging them", now.Sub(m.lastDetect).Round(time.Millisecond))
	}
	m.lastDetect = now

	for id, node := range m.nodes {
		if id == m.localNode.ID {
			continue
		}
		if paused && node.State == NodeStateAlive {
			updated := node.clone()
			updated.UpdatedAt = now
			m.nodes[id] = updated
			m.state.Nodes[id] = updated
			continue
		}

		if node.State == NodeStateAlive && now.Sub(node.UpdatedAt) > suspectAfter {
			log.Printf("[MEMBERSHIP] Node %s suspected (no heartbeat for %v)", id, suspectAfter)
			updated := node.clone()
			updated.State = NodeStateSuspect
			m.nodes[id] = updated
			m.state.Nodes[id] = updated
			m.emitEvent(EventTypeFailed, updated)
		} else if (node.State == NodeStateSuspect || node.State == NodeStateLeft) && now.Sub(node.UpdatedAt) > deadAfter {
			log.Printf("[MEMBERSHIP] Node %s marked dead", id)
			updated := node.clone()
			updated.State = NodeStateDead
			m.nodes[id] = updated
			m.state.Nodes[id] = updated
		}
	}
}
