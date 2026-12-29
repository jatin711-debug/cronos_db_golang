package cluster

import (
	"context"
	"log"
	"sync"
	"time"
)

const (
	// stepDownCatchUp bounds how long a node that stops waits for its
	// followers to hold everything in the logs it leads. It refuses publishes
	// meanwhile.
	stepDownCatchUp = 3 * time.Second
	// stepDownPoll is how often StepDown looks at what it waits for.
	stepDownPoll = 50 * time.Millisecond
	// leavingSendTimeout bounds telling the other nodes that this one leaves.
	leavingSendTimeout = 2 * time.Second
)

// leaveAnnouncer is a MembershipService that can tell the other nodes that
// this one is about to stop, so that they do not wait for its heartbeats to
// stay away before they replace it.
type leaveAnnouncer interface {
	AnnounceLeaving(ctx context.Context)
}

// StepDown moves what this node leads to other nodes before it stops. It
// returns once the cluster has no partition committed to this node any more,
// or when it cannot get there: ctx ended, or there is no node to take over.
// The node must be stopped afterwards; it does not lead again.
//
// A node that was stopped used to go on leading until its process ended. The
// others then had to notice that it was gone, as after a crash, and since it
// first drained its clients that began up to 25 seconds later than it does
// after a crash. A planned restart kept publishes waiting for half a minute.
//
// The steps, in this order:
//
//  1. Raft leadership moves to another voter, while publishes still go on:
//     the Raft leader is the node that replaces the partitions' leaders.
//  2. This node refuses publishes, and waits until those under way have ended
//     and its followers hold its logs. An election picks the most complete
//     replica either way; this is what makes one of them complete, also with
//     one in-sync replica, where nothing else guarantees it.
//  3. It tells the other nodes that it leaves. They count it as gone from
//     then on, and the Raft leader elects other leaders for its partitions,
//     fencing the replicas as in any election. A node of a version that does
//     not know the message finds out from the heartbeats, which stop here.
//  4. It goes on running, so that it hears of its successors, stops leading
//     as they are committed and sends its clients to them.
func (m *Manager) StepDown(ctx context.Context) {
	m.mu.RLock()
	store, mem, rn := m.assignments, m.membership, m.raft
	m.mu.RUnlock()
	if mem == nil {
		return
	}
	if m.config.ReplicationFactor <= 1 {
		// No other node holds these partitions, so none can take them over.
		// They are led by this node again when it is back.
		m.steppingDown.Store(true)
		m.handOverRaft(rn)
		return
	}
	if len(m.otherAliveNodes()) == 0 {
		m.steppingDown.Store(true)
		return // the last node, or all of them are being stopped
	}
	start := time.Now()
	m.handOverRaft(rn)

	m.steppingDown.Store(true)
	m.waitForFollowers(ctx, store)

	if announcer, ok := mem.(leaveAnnouncer); ok {
		sendCtx, cancel := context.WithTimeout(ctx, leavingSendTimeout)
		announcer.AnnounceLeaving(sendCtx)
		cancel()
	}
	if store == nil {
		return
	}
	for {
		led := m.ledPartitions(store)
		switch {
		case len(led) == 0:
			log.Printf("[CLUSTER] Stepped down: the cluster has other leaders for this node's partitions, or is electing them (took %v)", time.Since(start).Round(time.Millisecond))
			return
		case store.IsLeader():
			log.Printf("[CLUSTER] Stopping while still the Raft leader: %d partitions get another leader once the other nodes have elected one", len(led))
			return
		case len(m.otherAliveNodes()) == 0:
			log.Printf("[CLUSTER] Stopping as the leader of %d partitions: no other node is running to take them over", len(led))
			return
		}
		select {
		case <-ctx.Done():
			log.Printf("[CLUSTER] Stopping as the leader of %d partitions: no other leader was committed for them within %v", len(led), time.Since(start).Round(time.Millisecond))
			return
		case <-time.After(stepDownPoll):
		}
	}
}

// handOverRaft moves the leadership of the Raft group to another running
// voter if this node has it.
func (m *Manager) handOverRaft(rn *RaftNode) {
	if rn == nil || !rn.IsLeader() {
		return
	}
	alive := m.otherAliveNodes()
	if err := rn.TransferLeadership(func(id string) bool { _, ok := alive[id]; return ok }); err != nil {
		log.Printf("[CLUSTER] Could not hand over the Raft leadership before stopping: %v", err)
	}
}

// otherAliveNodes is aliveNodes without this node.
func (m *Manager) otherAliveNodes() map[string]string {
	alive := m.aliveNodes()
	delete(alive, m.config.NodeID)
	return alive
}

// ledPartitions returns the partitions the cluster has committed to this node.
func (m *Manager) ledPartitions(store assignmentStore) map[int32]PartitionInfo {
	if store == nil {
		return nil
	}
	led := make(map[int32]PartitionInfo)
	for partitionID, info := range store.Partitions() {
		if info.LeaderID == m.config.NodeID {
			led[partitionID] = info
		}
	}
	return led
}

// waitForFollowers waits, for stepDownCatchUp at most, until the logs this
// node leads cannot grow any more and enough running followers hold each to
// its end.
//
// A partition that this node is still taking over does not say where its log
// ends before it has been read through, which can take minutes. It is not waited
// for any longer than the others: this node refuses publishes for all of its
// partitions meanwhile, and nobody replaces it before it says that it leaves.
func (m *Manager) waitForFollowers(ctx context.Context, store assignmentStore) {
	m.mu.RLock()
	hasPositions := m.positions != nil
	m.mu.RUnlock()
	led := m.ledPartitions(store)
	if !hasPositions || len(led) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, stepDownCatchUp)
	defer cancel()

	var wg sync.WaitGroup
	for partitionID, info := range led {
		wg.Add(1)
		go func(partitionID int32, info PartitionInfo) {
			defer wg.Done()
			for {
				holds := make(chan bool, 1)
				go func() { holds <- m.followersHoldLog(partitionID, info) }()
				select {
				case held := <-holds:
					if held {
						return
					}
				case <-ctx.Done():
				}
				select {
				case <-ctx.Done():
					log.Printf("[CLUSTER] Partition %d: stopping before enough followers hold the end of its log", partitionID)
					return
				case <-time.After(stepDownPoll):
				}
			}
		}(partitionID, info)
	}
	wg.Wait()
}

// followersHoldLog reports whether no publish is in flight for a partition
// this node leads, and as many running followers as a publish needs, one at
// least, hold its log to the end and the consumer groups' progress with it.
func (m *Manager) followersHoldLog(partitionID int32, info PartitionInfo) bool {
	alive := m.otherAliveNodes()
	followers := make(map[string]string, len(info.Replicas))
	for _, id := range info.Replicas {
		if addr, ok := alive[id]; ok {
			followers[id] = addr
		}
	}
	need := max(m.config.MinInSyncReplicas-1, 1)
	if len(followers) < need {
		return true // it will not get there; the election looks at who answers
	}
	own, ok := m.replicaPositions(partitionID, map[string]string{m.config.NodeID: ""})[m.config.NodeID]
	if !ok || own.AcceptingWrites {
		return false
	}
	if own.LastOffset < 0 {
		return true
	}
	holding := 0
	for id, position := range m.replicaPositions(partitionID, followers) {
		if position.Found && !moreComplete(own, position) && m.targetHoldsProgress(partitionID, m.config.NodeID, id, alive) {
			holding++
		}
	}
	return holding >= need
}
