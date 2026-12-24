package cluster

import (
	"context"
	"fmt"
	"log"
	"time"
)

// Who counts towards a majority in Raft follows from who belongs to the
// cluster: every node that is heard from is a voter, at the Raft address it
// announces. The Raft leader sees to it, again and again.
//
// It used to be done once per node, when the node was first heard of, by
// whichever node was the Raft leader at that moment. A node that joined while
// there was none, as it can when nodes are restarted one after another, or
// whose three attempts failed, was never added: the others knew it, placed
// partitions on it and counted it as alive, but it was sent none of the
// cluster's metadata, so it took up nothing it was given and its replicas
// stayed missing. Restarting it did not help, since the others already knew
// it.

const (
	// voterCheckInterval is how often the Raft leader compares the voters with
	// the members.
	voterCheckInterval = 2 * time.Second
	// voterSoon is how long it waits instead while its copy of the metadata is
	// not current, which is a matter of moments after an election.
	voterSoon = 100 * time.Millisecond
	// voterDialTimeout bounds the attempt to reach a node's Raft port.
	voterDialTimeout = 2 * time.Second
)

// voterGroup is what keeping the voters needs of Raft; *RaftNode has it.
type voterGroup interface {
	voterLister
	IsLeader() bool
	// Join makes a node a voter at an address, or changes a voter's address.
	Join(nodeID, addr string) error
}

// kickVoters has the voters compared with the members now rather than at the
// next interval.
func (m *Manager) kickVoters() {
	select {
	case m.votersCh <- struct{}{}:
	default:
	}
}

// voterTasks keeps the voters in step with the members while this node is the
// Raft leader, and on every node the members in step with the voters that were
// removed. It has a goroutine of its own: a change of the voters waits for
// a majority, and elections and handoffs must not wait with it.
func (m *Manager) voterTasks(group voterGroup) {
	timer := time.NewTimer(voterCheckInterval)
	defer timer.Stop()
	known := make(map[string]bool)
	for {
		select {
		case <-m.ctx.Done():
			return
		case <-m.stopCh:
			return
		case <-m.votersCh:
		case <-timer.C:
		}
		wait := voterCheckInterval
		if group.IsLeader() {
			if m.metadataCurrent() {
				m.reconcileVoters(group)
			} else {
				wait = voterSoon
			}
		}
		if m.metadataCurrent() {
			m.forgetRemoved(group, known)
		}
		timer.Reset(wait)
	}
}

// reconcileVoters adds every member that is alive and may be a voter to the
// Raft group, and gives a voter that announces another Raft address that
// address. It takes no voter out: a node that is not heard from may come back,
// and only an operator knows that it will not (RemoveNode).
//
// The caller makes sure that this node is the Raft leader and that its copy of
// the metadata is current: what the cluster requires of a voter is read there.
func (m *Manager) reconcileVoters(group voterGroup) {
	m.mu.RLock()
	membership := m.membership
	m.mu.RUnlock()
	if membership == nil {
		return
	}
	voters, err := group.Voters()
	if err != nil {
		return // not the leader any more, or shutting down
	}
	addrs := make(map[string]string, len(voters))
	for _, voter := range voters {
		addrs[voter.ID] = voter.Address
	}
	waiting := make(map[string]string)
	for _, node := range membership.GetAliveNodes() {
		if node.RaftAddr == "" {
			continue
		}
		if addr, isVoter := addrs[node.ID]; isVoter && addr == node.RaftAddr {
			continue
		}
		if m.ctx.Err() != nil {
			return
		}
		if err := m.admitVoter(m.ctx, group, node.ID, node.RaftAddr); err != nil {
			waiting[node.ID] = err.Error()
			if m.voterProblems[node.ID] != err.Error() {
				log.Printf("[CLUSTER] Node %s is not a Raft voter at %s yet, and will be tried again: %v", node.ID, node.RaftAddr, err)
			}
			continue
		}
		log.Printf("[CLUSTER] Node %s is a Raft voter at %s", node.ID, node.RaftAddr)
	}
	m.voterProblems = waiting
}

// forgetRemoved drops the members from this node's list that were voters and
// are none any more: they were removed from the cluster. known holds, between
// calls, whom this node has known as a voter.
//
// A node hears of a removal from the entry that records it (forgetNode), but
// once, and not at all if it was behind and was sent a snapshot that covers
// the entry, which does not name who was removed. It went on listing the
// removed node as failed until it was restarted. The voters it has either way.
//
// Only an operator takes a voter out, once the node has stopped, so no node is
// forgotten that is merely away. One that comes back is heard of again.
func (m *Manager) forgetRemoved(group voterLister, known map[string]bool) {
	voters, err := group.Voters()
	if err != nil {
		return
	}
	now := make(map[string]bool, len(voters))
	for _, voter := range voters {
		now[voter.ID] = true
		known[voter.ID] = true
	}
	if !now[m.config.NodeID] {
		return // not part of the cluster, so what it has is not the cluster's
	}
	m.mu.RLock()
	membership := m.membership
	m.mu.RUnlock()
	if membership == nil {
		return
	}
	for id := range known {
		if now[id] {
			continue
		}
		node, err := membership.GetNode(id)
		if err == nil && node != nil && node.State != NodeStateDead && node.State != NodeStateLeft {
			continue // it came back, or its failure is not certain yet
		}
		m.forgetNode(id)
		delete(known, id)
	}
}

// AdmitVoter makes a node a Raft voter on request, under the conditions the
// Raft leader applies on its own: the node is a member of the cluster that is
// alive, announces this Raft address and advertises what the cluster requires
// of its voters. This node must be the Raft leader.
func (m *Manager) AdmitVoter(ctx context.Context, nodeID, addr string) error {
	raftNode := m.GetRaft()
	if raftNode == nil {
		return fmt.Errorf("this node is not part of a cluster")
	}
	if !raftNode.IsLeader() {
		return ErrNotCoordinator
	}
	if !m.metadataCurrent() {
		return fmt.Errorf("the cluster metadata of earlier terms is not applied here yet; try again")
	}
	return m.admitVoter(ctx, raftNode, nodeID, addr)
}

// admitVoter adds nodeID as a voter at addr if it may be one.
func (m *Manager) admitVoter(ctx context.Context, group voterGroup, nodeID, addr string) error {
	// A voter counts towards the majority from the moment it is added,
	// whether or not it can be reached: added to a cluster with another node
	// down, one that cannot be would leave the others without a majority. It
	// also proves that the node runs, which hearing of it from others does not.
	if nodeID != m.config.NodeID {
		conn, err := dialPeer(ctx, addr, voterDialTimeout, m.config.dialTLS())
		if err != nil {
			return fmt.Errorf("its Raft port cannot be reached: %w", err)
		}
		_ = conn.Close()
	}

	// Not while a node is being removed: it would be put back between the
	// steps of its removal. Whether the node is alive is read under the lock,
	// so that one that was removed meanwhile is not brought back.
	m.votersMu.Lock()
	defer m.votersMu.Unlock()
	m.mu.RLock()
	membership := m.membership
	m.mu.RUnlock()
	if membership == nil {
		return fmt.Errorf("this node is not part of a cluster")
	}
	node, err := membership.GetNode(nodeID)
	if err != nil || node == nil || node.State != NodeStateAlive {
		return fmt.Errorf("node %s is not a member of the cluster that is alive", nodeID)
	}
	if node.RaftAddr != addr {
		return fmt.Errorf("node %s announces the Raft address %q, not %q", nodeID, node.RaftAddr, addr)
	}
	if err := m.checkVoter(node); err != nil {
		return err
	}
	return group.Join(nodeID, addr)
}
