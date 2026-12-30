package cluster

import (
	"context"
	"fmt"
	"log"
	"slices"
	"sort"
	"sync"
)

// replicaPositions asks each node for its log position, in parallel. Nodes
// that do not answer are left out of the result.
func (m *Manager) replicaPositions(partitionID int32, nodes map[string]string) map[string]ReplicaPosition {
	return m.fencedPositions(partitionID, nodes, 0)
}

// fencesReplicas reports whether position queries for an election fence the
// replicas that answer (see fencedPositions).
func (m *Manager) fencesReplicas() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	_, ok := m.positions.(ReplicaFencer)
	return ok
}

// fencedPositions is replicaPositions for an election. With fenceEpoch above
// zero every replica that answers has first stopped accepting leaders of an
// older epoch, so no answer can be overtaken by a leader that is being
// replaced and is still running.
func (m *Manager) fencedPositions(partitionID int32, nodes map[string]string, fenceEpoch int64) map[string]ReplicaPosition {
	m.mu.RLock()
	positioner := m.positions
	m.mu.RUnlock()
	if positioner == nil || len(nodes) == 0 {
		return nil
	}
	fencer, _ := positioner.(ReplicaFencer)
	ctx, cancel := context.WithTimeout(m.ctx, positionQueryTimeout)
	defer cancel()

	var mu sync.Mutex
	var wg sync.WaitGroup
	result := make(map[string]ReplicaPosition, len(nodes))
	for id, addr := range nodes {
		if id == m.config.NodeID {
			addr = ""
		} else if addr == "" {
			continue
		}
		wg.Add(1)
		go func(id, addr string) {
			defer wg.Done()
			var (
				found                       bool
				lastOffset, lastTerm, epoch int64
				accepting                   bool
				err                         error
			)
			if fenceEpoch > 0 && fencer != nil {
				found, lastOffset, lastTerm, epoch, accepting, err = fencer.FencedReplicaLogPosition(ctx, addr, partitionID, fenceEpoch)
			} else {
				found, lastOffset, lastTerm, epoch, accepting, err = positioner.ReplicaLogPosition(ctx, addr, partitionID)
			}
			if err != nil {
				return
			}
			if !found {
				lastOffset, lastTerm = -1, 0
			}
			mu.Lock()
			result[id] = ReplicaPosition{Found: found, LastOffset: lastOffset, LastTerm: lastTerm, Epoch: epoch, AcceptingWrites: accepting}
			mu.Unlock()
		}(id, addr)
	}
	wg.Wait()
	return result
}

// cleanElectionQuorum is how many replicas an election must hear from to be
// sure one of them holds every acknowledged write. Each acknowledged write is
// on at least minISR of the replicas, so any replicas-minISR+1 of them include
// one that has it. The failed leader cannot answer; when the requirement
// exceeds the replicas that could (minISR of 1 keeps writes only the leader
// has), no election can give that guarantee and ok is false.
func cleanElectionQuorum(replicas, minISR int) (need int, ok bool) {
	if minISR < 1 {
		minISR = 1
	}
	need = replicas - minISR + 1
	if need < 1 {
		need = 1
	}
	return need, need <= replicas-1
}

// mostCompleteReplica picks the replica whose log ends last: highest term of
// the last entry, then highest offset, then lowest node ID so that every node
// would make the same choice.
func mostCompleteReplica(positions map[string]ReplicaPosition) string {
	ids := make([]string, 0, len(positions))
	for id := range positions {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	best := ""
	for _, id := range ids {
		if best == "" {
			best = id
			continue
		}
		if moreComplete(positions[id], positions[best]) {
			best = id
		}
	}
	return best
}

// mostCompleteCapableReplica is mostCompleteReplica among the replicas that
// advertise what the partition requires. It elects nobody when a replica
// that does not advertise them holds more of the log than every one that
// does: the entries only it has may have been acknowledged, and the node
// cannot be made leader, since it may not be able to read the partition.
func (m *Manager) mostCompleteCapableReplica(partitionID int32, positions map[string]ReplicaPosition, requires []string) string {
	best := mostCompleteReplica(positions)
	if len(requires) == 0 || best == "" {
		return best
	}
	capable := make(map[string]ReplicaPosition, len(positions))
	for id, position := range positions {
		if m.supports(id, requires) {
			capable[id] = position
		}
	}
	candidate := mostCompleteReplica(capable)
	switch {
	case candidate == "":
		log.Printf("[CLUSTER] Partition %d: not electing a leader, no replica that answered advertises %v", partitionID, requires)
		return ""
	case moreComplete(positions[best], capable[candidate]):
		log.Printf("[CLUSTER] Partition %d: not electing a leader, %s holds more of the log than any replica advertising %v",
			partitionID, best, requires)
		return ""
	}
	return candidate
}

// moreComplete reports whether log a ends after log b: in a later term, or in
// the same term at a higher offset.
func moreComplete(a, b ReplicaPosition) bool {
	return a.LastTerm > b.LastTerm || (a.LastTerm == b.LastTerm && a.LastOffset > b.LastOffset)
}

// epochAbove returns an epoch above every epoch the replicas report having
// accepted, and not below atLeast. A replica refuses a leader at an epoch
// lower than the one it holds, and the cluster's own count says nothing about
// replicas whose data came from a backup of another cluster's life.
func epochAbove(positions map[string]ReplicaPosition, atLeast int64) int64 {
	for _, p := range positions {
		if p.Epoch >= atLeast {
			atLeast = p.Epoch + 1
		}
	}
	return atLeast
}

// adoptReplicaState fits a partition's first assignment to what its replicas
// already hold. In a new cluster that is nothing, and the ring's choice
// stands. After a restore the replicas hold logs, possibly of different
// lengths because each node's backup is its own, and epochs from before: the
// most complete replica must lead, or the others' entries beyond its log
// would be replaced, and the epoch must be above what any of them accepted.
//
// It reports false when it has not heard from enough replicas to decide; the
// assignment is then left for the next round. unanswered collects the nodes
// that did not answer, so that one silent node is waited for once per round
// and not once per partition.
func (m *Manager) adoptReplicaState(assigned *PartitionInfo, alive map[string]string, unanswered map[string]bool) bool {
	nodes := make(map[string]string, len(assigned.Replicas))
	for _, id := range assigned.Replicas {
		if addr, ok := alive[id]; ok && !unanswered[id] {
			nodes[id] = addr
		}
	}
	positions := m.replicaPositions(assigned.ID, nodes)
	for id := range nodes {
		if _, ok := positions[id]; !ok {
			unanswered[id] = true
		}
	}
	// As in an election: every acknowledged write is on at least minISR
	// replicas, so this many answers include one that has it. The replica the
	// ring would have lead must be among them.
	need := min(max(len(assigned.Replicas)-max(m.config.MinInSyncReplicas, 1)+1, 1), len(assigned.Replicas))
	leaderPos, leaderAnswered := positions[assigned.LeaderID]
	if len(positions) < need || !leaderAnswered {
		return false
	}

	assigned.Epoch = epochAbove(positions, max(assigned.Epoch, 1))
	if best := mostCompleteReplica(positions); moreComplete(positions[best], leaderPos) {
		log.Printf("[CLUSTER] Partition %d: first leader is %s, whose log is the most complete (offset %d), not the ring's choice %s (offset %d)",
			assigned.ID, best, positions[best].LastOffset, assigned.LeaderID, leaderPos.LastOffset)
		assigned.LeaderID = best
	}
	return true
}

// electNewLeader gives a partition a leader when the one it had is dead, or
// when it has none. It asks the surviving replicas where their logs end and
// commits the most complete one. When too few replicas answer to be sure none
// of them is missing acknowledged writes, it elects nobody and the partition
// stays unavailable until more return. The caller holds leadershipMu.
//
// "Dead" is what this node sees. The leader may be running and reach other
// replicas, and what they confirm for it after they have said where their
// logs end would be lost with the choice of another replica. So the election
// has two steps. It first commits that the partition has no leader, at a new
// epoch: from there on an election is owed, whoever decides next and whether
// or not the old leader shows up again. Then it asks the replicas, each of
// which stops accepting leaders below that epoch before it answers
// (fencedPositions), and commits the leader at a higher one.
func (m *Manager) electNewLeader(partitionID int32, info *PartitionInfo) {
	m.mu.RLock()
	store, rt, hasPositions := m.assignments, m.router, m.positions != nil
	m.mu.RUnlock()

	oldLeader := info.LeaderID
	fenceEpoch := int64(0)
	if store != nil && hasPositions {
		if oldLeader != "" {
			vacant := info.clone()
			vacant.LeaderID, vacant.Epoch = "", info.Epoch+1
			vacant.TransferTo, vacant.TransferStartedMs = "", 0
			vacant.Elected = nil
			if err := store.ProposePartition(&vacant, false); err != nil {
				log.Printf("[CLUSTER] Partition %d: recording that leader %s is gone failed: %v", partitionID, oldLeader, err)
				return
			}
			committed, ok := store.Partitions()[partitionID]
			if !ok || committed.LeaderID != "" {
				return // changed under this election; the next round looks again
			}
			info = &committed
			log.Printf("[CLUSTER] Partition %d has no leader as of epoch %d (was %s); electing one", partitionID, info.Epoch, oldLeader)
		}
		fenceEpoch = info.Epoch
	}

	alive := m.aliveNodes()
	members := electionMembers(*info)
	candidates := make(map[string]string)
	for _, id := range members {
		// A leader counted dead is not asked. Once the partition is recorded
		// as having none, every replica that can be reached is a candidate,
		// the former leader too if it has come back.
		if addr, ok := alive[id]; ok && (id != oldLeader || fenceEpoch > 0) {
			candidates[id] = addr
		}
	}
	if len(candidates) == 0 {
		log.Printf("[CLUSTER] No available replica for partition %d", partitionID)
		return
	}

	newLeader := ""
	var (
		positions map[string]ReplicaPosition
		elected   *ElectionRecord
	)
	if hasPositions {
		positions = m.fencedPositions(partitionID, candidates, fenceEpoch)
		need, guaranteed := cleanElectionQuorum(len(members), m.config.MinInSyncReplicas)
		if guaranteed && len(positions) < need {
			log.Printf("[CLUSTER] Partition %d: not electing a leader, only %d of the %d replicas needed to rule out losing acknowledged writes answered",
				partitionID, len(positions), need)
			return
		}
		newLeader = m.mostCompleteCapableReplica(partitionID, positions, info.Requires)
		if chosen, ok := positions[newLeader]; ok && guaranteed && fenceEpoch > 0 && m.fencesReplicas() {
			elected = &ElectionRecord{Leader: newLeader, FenceEpoch: fenceEpoch, LastOffset: chosen.LastOffset, LastTerm: chosen.LastTerm}
		}
	} else {
		aliveIDs := make(map[string]bool, len(alive))
		for id := range alive {
			if m.supports(id, info.Requires) {
				aliveIDs[id] = true
			}
		}
		newLeader, _ = ChooseFailoverLeader(info, aliveIDs)
	}
	if newLeader == "" {
		log.Printf("[CLUSTER] No reachable replica for partition %d", partitionID)
		return
	}

	// A retiring replica can be the most complete one. It leads, and is a
	// replica again; the ring moves leadership on later through a handoff.
	updated := &PartitionInfo{
		ID:             partitionID,
		Topic:          info.Topic,
		LeaderID:       newLeader,
		Replicas:       withNode(info.Replicas, newLeader),
		ISR:            info.ISR,
		Epoch:          epochAbove(positions, info.Epoch+1),
		State:          PartitionStateOnline,
		ReplicaOffsets: info.ReplicaOffsets,
		Retiring:       slices.DeleteFunc(slices.Clone(info.Retiring), func(id string) bool { return id == newLeader }),
		Elected:        elected,
	}
	if store != nil {
		if err := store.ProposePartition(updated, false); err != nil {
			log.Printf("[CLUSTER] Failed to update partition leader: %v", err)
			return
		}
	}
	switch {
	case rt == nil:
	case store == nil:
		// Nothing is committed anywhere: the router's entry is the record.
		rt.UpdatePartitionAssignment(partitionID, newLeader, updated.Replicas, updated.ISR)
	default:
		// The election stands until the membership changes again; the ring's
		// placement is not this function's to change (see KeepLeader).
		rt.KeepLeader(partitionID, newLeader)
	}
	if oldLeader == "" {
		oldLeader = "nobody"
	}
	log.Printf("[CLUSTER] Partition %d new leader: %s (was %s)", partitionID, newLeader, oldLeader)
	// Promotion and demotion follow from the committed assignment.
	m.kickReconcile()
}

// checkPartitionHealth elects a new leader for every partition whose committed
// leader is no longer alive.
func (m *Manager) checkPartitionHealth() {
	m.leadershipMu.Lock()
	defer m.leadershipMu.Unlock()
	m.mu.RLock()
	store, rt := m.assignments, m.router
	m.mu.RUnlock()
	alive := m.aliveNodes()

	partitions := map[int32]PartitionInfo{}
	if store != nil {
		partitions = store.Partitions()
	} else if rt != nil {
		partitions = rt.DesiredAssignments()
	}
	for partitionID, info := range partitions {
		if info.LeaderID == "" {
			if store != nil && info.Epoch > 0 {
				// Committed without a leader: an election began and did not
				// finish (see electNewLeader).
				info := info
				m.electNewLeader(partitionID, &info)
			}
			continue
		}
		if _, ok := alive[info.LeaderID]; !ok {
			log.Printf("[CLUSTER] Partition %d leader %s is dead, triggering leader election", partitionID, info.LeaderID)
			info := info
			m.electNewLeader(partitionID, &info)
		}
		// Under-replication is logged by each partition's leader, which
		// knows its in-sync replicas (see updateReplicaOffsets); the ISR in
		// the committed assignment is what it was when placement last changed.
	}
}

// replaceLeadersThatDoNotLead elects another leader for every partition whose
// committed leader is alive but does not lead it, while another replica holds
// more of the log than it does. That is a leader that came back without the
// log it had: it does not take the leadership up (see mayTakeUp), and nothing
// else would move it on, since checkPartitionHealth elects only in place of a
// leader that is dead. A leader that is still taking a partition up is left
// alone: no replica holds more than it does, which is why it was chosen. So is
// one that hands its leadership over: it has stopped taking publishes, and the
// target gets what it holds from it.
//
// The election also ends a handoff that such a leader was to make. That could
// not complete, the leader having nothing to hand over, and nobody else was
// elected while it was under way: a leader that lost its disk and was back
// before it was missed kept its partitions from taking publishes for the thirty
// seconds until the handoff was abandoned.
func (m *Manager) replaceLeadersThatDoNotLead() {
	m.mu.RLock()
	store, hasPositions := m.assignments, m.positions != nil
	m.mu.RUnlock()
	if store == nil || !hasPositions || m.config.ReplicationFactor <= 1 {
		return
	}
	alive := m.aliveNodes()

	type stuck struct {
		leader string
		epoch  int64
		detail string
	}
	var (
		mu    sync.Mutex
		wg    sync.WaitGroup
		found = make(map[int32]stuck)
	)
	for partitionID, info := range store.Partitions() {
		leaderAddr, leaderAlive := alive[info.LeaderID]
		if info.LeaderID == "" || !leaderAlive || info.Epoch <= 0 {
			continue
		}
		others := make(map[string]string)
		for _, id := range electionMembers(info) {
			if addr, ok := alive[id]; ok && id != info.LeaderID {
				others[id] = addr
			}
		}
		if len(others) == 0 {
			continue
		}
		wg.Add(1)
		go func(partitionID int32, info PartitionInfo, leaderAddr string, others map[string]string) {
			defer wg.Done()
			ask := func() (ReplicaPosition, bool) {
				position, ok := m.replicaPositions(partitionID, map[string]string{info.LeaderID: leaderAddr})[info.LeaderID]
				return position, ok && !position.AcceptingWrites
			}
			if _, ok := ask(); !ok {
				return
			}
			// The leader is asked again after the others: one that hands over
			// still appends the start record of its new epoch, and its followers
			// would seem to hold more than it does.
			held := m.replicaPositions(partitionID, others)
			leader, ok := ask()
			if !ok {
				return
			}
			for id, position := range held {
				if moreComplete(position, leader) {
					mu.Lock()
					found[partitionID] = stuck{leader: info.LeaderID, epoch: info.Epoch, detail: fmt.Sprintf(
						"%s holds more of the log (through offset %d, term %d) than leader %s (through offset %d, term %d), which does not lead it",
						id, position.LastOffset, position.LastTerm, info.LeaderID, leader.LastOffset, leader.LastTerm)}
					mu.Unlock()
					return
				}
			}
		}(partitionID, info, leaderAddr, others)
	}
	wg.Wait()
	if len(found) == 0 {
		return
	}

	m.leadershipMu.Lock()
	defer m.leadershipMu.Unlock()
	for partitionID, s := range found {
		info, ok := store.Partition(partitionID)
		if !ok || info.LeaderID != s.leader || info.Epoch != s.epoch {
			continue // the assignment changed meanwhile
		}
		log.Printf("[CLUSTER] Partition %d: %s; electing another leader", partitionID, s.detail)
		m.electNewLeader(partitionID, &info)
	}
}
