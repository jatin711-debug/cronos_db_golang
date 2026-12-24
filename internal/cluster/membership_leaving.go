package cluster

import (
	"context"
	"encoding/json"
	"log"
	"sync"
	"time"
)

// messageLeaving is the gossip message of a node that is about to stop. Nodes
// of versions that do not know it log it and go on; they notice that the node
// is gone when its heartbeats stay away, as before.
const messageLeaving = "leaving"

// AnnounceLeaving tells the other nodes that this one is about to stop, and
// stops sending heartbeats. It returns once every node has been told or ctx
// ends. The node still hears from the others until Stop.
func (m *Membership) AnnounceLeaving(ctx context.Context) {
	m.leaving.Store(true)
	line, err := json.Marshal(&GossipMessage{
		Type:      messageLeaving,
		NodeID:    m.localNode.ID,
		Timestamp: time.Now().UnixMilli(),
	})
	if err != nil {
		return
	}
	line = append(line, '\n')

	var wg sync.WaitGroup
	for _, node := range m.GetAliveNodes() {
		addr := node.GossipAddr
		if node.ID == m.localNode.ID || addr == "" {
			continue
		}
		wg.Add(1)
		go func(id, addr string) {
			defer wg.Done()
			// A connection of its own: the one the heartbeats use may carry
			// nothing any more without this node knowing it (see gossipConn).
			conn, err := m.dial(ctx, addr, leavingSendTimeout)
			if err == nil {
				_ = conn.SetWriteDeadline(time.Now().Add(leavingSendTimeout))
				_, err = conn.Write(line)
				_ = conn.Close()
			}
			if err != nil {
				log.Printf("[MEMBERSHIP] Could not tell %s that this node leaves: %v", id, err)
			}
		}(node.ID, addr)
	}
	wg.Wait()
	log.Printf("[MEMBERSHIP] Told the other nodes that this node leaves")
}

// handleLeaving records that a node is about to stop. It stays a member: it
// keeps its place in Raft and is taken back as soon as it announces itself
// again. The time it gave, by its own clock, tells its last heartbeats, which
// can arrive after this, from those of the process that replaces it.
func (m *Membership) handleLeaving(msg *GossipMessage) {
	if msg.NodeID == "" || msg.NodeID == m.localNode.ID {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	node, exists := m.nodes[msg.NodeID]
	if !exists {
		return
	}
	m.leftAt[msg.NodeID] = msg.Timestamp
	if node.State == NodeStateLeft {
		return
	}
	left := node.clone()
	left.State, left.UpdatedAt = NodeStateLeft, time.Now()
	m.nodes[msg.NodeID] = left
	m.state.Nodes[msg.NodeID] = left
	log.Printf("[MEMBERSHIP] Node %s says that it leaves", msg.NodeID)
	m.emitEvent(EventTypeLeave, left.clone())
	if m.onLeave != nil {
		go m.onLeave(left.clone())
	}
}
