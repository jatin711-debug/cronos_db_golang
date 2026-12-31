package cluster

import (
	"log"
	"slices"
	"time"
)

// syncClusterState commits the ring's replica placement and moves leadership
// toward the ring's preferred leader. It never changes the leader of a
// partition directly: a dead leader is replaced by election, and a live one is
// replaced only through a completed handoff.
func (m *Manager) syncClusterState() {
	if !m.metadataCurrent() {
		return
	}
	m.leadershipMu.Lock()
	defer m.leadershipMu.Unlock()
	m.mu.RLock()
	store, rt, mem := m.assignments, m.router, m.membership
	hasPositions := m.positions != nil
	m.mu.RUnlock()
	if store == nil || rt == nil || mem == nil || !store.IsLeader() {
		return
	}

	alive := m.aliveNodes()
	committedAll := store.Partitions()
	settled := m.membershipSettled()
	// What a node has to have heard to be given a partition: what is committed
	// now, not the handoffs that this pass starts.
	metadataIndex := m.MetadataIndex()
	unanswered := make(map[string]bool)
	for partitionID, ring := range rt.DesiredAssignments() {
		if ring.LeaderID == "" {
			continue
		}
		if _, ok := alive[ring.LeaderID]; !ok {
			continue
		}
		existing, exists := committedAll[partitionID]
		if !exists {
			if !settled {
				continue // the cluster is still forming; see initialAssignmentSettle
			}
			assigned := ring.clone()
			if hasPositions && !m.adoptReplicaState(&assigned, alive, unanswered) {
				continue // too few replicas have said what they hold; next round
			}
			if err := store.ProposePartition(&assigned, true); err != nil {
				log.Printf("[CLUSTER] Failed to sync partition %d metadata to Raft: %v", partitionID, err)
			}
			continue
		}
		if existing.TransferTo != "" {
			continue // advanceTransfers owns a handoff in progress
		}
		if _, ok := alive[existing.LeaderID]; !ok {
			continue // checkPartitionHealth elects a replacement
		}

		// Placement follows the ring, but the current leader stays a replica
		// until a handoff has moved leadership away from it. The in-sync set
		// is carried along but is not a reason to commit: every commit raises
		// the epoch, and followers drop in and out of sync under load.
		replicas, isr := withNode(ring.Replicas, existing.LeaderID), withNode(ring.ISR, existing.LeaderID)
		ringLeader := ring.LeaderID
		if len(existing.Requires) > 0 {
			// A partition that requires capabilities stays where it is rather
			// than go to a node that does not advertise them.
			refused := m.unsupportedNodes(replicas, existing.Requires)
			m.noteRefusedPlacement(partitionID, refused, existing.Requires)
			if len(refused) > 0 {
				replicas, isr = existing.Replicas, existing.ISR
			}
			if !slices.Contains(replicas, ringLeader) || !m.supports(ringLeader, existing.Requires) {
				ringLeader = existing.LeaderID
			}
		}
		updated := existing.clone()
		updated.Replicas, updated.ISR = replicas, isr
		if updated.Topic == "" {
			updated.Topic = ring.Topic
		}
		updated.State = PartitionStateOnline
		placementChanged := !stringSliceSetEqual(existing.Replicas, replicas) ||
			existing.State != PartitionStateOnline || existing.Epoch <= 0

		if ringLeader != existing.LeaderID {
			if !hasPositions {
				// No way to compare logs: move leadership as older builds did.
				updated.LeaderID = ringLeader
				updated.Replicas, updated.ISR = ring.Replicas, ring.ISR
				placementChanged = true
			} else if m.handoffMayStart(partitionID, existing.LeaderID, ringLeader, alive, metadataIndex) {
				updated.State = PartitionStateRebalancing
				updated.TransferTo = ringLeader
				updated.TransferStartedMs = time.Now().UnixMilli()
				placementChanged = true
				log.Printf("[CLUSTER] Partition %d: starting leadership handoff %s -> %s", partitionID, existing.LeaderID, ringLeader)
			}
		}
		if !placementChanged {
			continue
		}
		if m.tracksRetiring(hasPositions) {
			updated.Retiring = retiringAfter(existing, updated.Replicas)
		} else {
			updated.Retiring = nil
		}
		if err := store.ProposePartition(&updated, false); err != nil {
			log.Printf("[CLUSTER] Failed to update partition %d metadata in Raft: %v", partitionID, err)
		}
	}
	if hasPositions {
		m.releaseRetired(store, alive)
	}
}

// tracksRetiring reports whether replicas that placement drops are kept on
// the retiring list. That takes replica positions to end, and with one
// in-sync replica an acknowledged write may be on the leader alone anyway.
func (m *Manager) tracksRetiring(hasPositions bool) bool {
	return hasPositions && m.config.MinInSyncReplicas > 1
}

// retiringAfter is the retiring list of a partition whose replicas become
// replicas: the replicas it drops and those already retiring, less any that
// placement takes back.
//
// Placement used to drop a replica at once. A replica that joined in its
// place starts empty, and the one that stayed may be behind: until they had
// caught up, the dropped replica could hold the only copy, besides the
// leader's, of writes acknowledged with its help. Elections ask only the
// replicas, so a failure of the leader then elected one without them, and
// growing a cluster by two nodes could elect an empty replica.
func retiringAfter(existing PartitionInfo, replicas []string) []string {
	var retiring []string
	for _, id := range append(append([]string(nil), existing.Retiring...), existing.Replicas...) {
		if !slices.Contains(replicas, id) && !slices.Contains(retiring, id) {
			retiring = append(retiring, id)
		}
	}
	return retiring
}

// electionMembers is who an election asks, and who can have message IDs that a
// replica lacks: the replicas and the retiring former replicas.
func electionMembers(info PartitionInfo) []string {
	members := append([]string(nil), info.Replicas...)
	for _, id := range info.Retiring {
		if !slices.Contains(members, id) {
			members = append(members, id)
		}
	}
	return members
}

// retireMark is what a partition's leader held once it had taken up the
// assignment that retired replicas, and so had stopped replicating to them.
type retireMark struct {
	epoch   int64
	through ReplicaPosition
}

// releaseRetired ends the retiring of former replicas once nothing that was
// acknowledged can be on them alone. The caller holds leadershipMu.
//
// A leader replicates only to the replicas of the assignment it has taken up
// (see reconcileLocalLeadership), and it reports that assignment's epoch once
// it has. From then on a publish is acknowledged with the help of replicas
// alone; everything acknowledged before is within the log the leader held at
// that point. When minISR-1 replicas other than the leader hold that log too,
// every acknowledged write is on minISR replicas, and the retiring ones may go.
// The leader's position is taken in one round and compared in a later one, so
// replicas that trail a busy leader by a little can still get past it.
//
// The former replicas can also be the only ones besides the leader that have the
// message IDs of events which are not in the log any more. So the others have to
// have those too (see knowsIDs).
func (m *Manager) releaseRetired(store assignmentStore, alive map[string]string) {
	need := m.config.MinInSyncReplicas - 1
	for partitionID, info := range store.Partitions() {
		if len(info.Retiring) == 0 || info.TransferTo != "" {
			delete(m.retireMarks, partitionID)
			continue
		}
		leaderAddr, ok := alive[info.LeaderID]
		if !ok {
			continue
		}
		mark, marked := m.retireMarks[partitionID]
		if !marked || mark.epoch != info.Epoch {
			leaderPos, ok := m.replicaPositions(partitionID, map[string]string{info.LeaderID: leaderAddr})[info.LeaderID]
			if !ok || !leaderPos.Found || leaderPos.Epoch < info.Epoch {
				continue // the leader has not taken up this assignment yet
			}
			if m.retireMarks == nil {
				m.retireMarks = make(map[int32]retireMark)
			}
			m.retireMarks[partitionID] = retireMark{epoch: info.Epoch, through: leaderPos}
			continue
		}
		nodes := make(map[string]string, len(info.Replicas))
		for _, id := range info.Replicas {
			if addr, ok := alive[id]; ok && id != info.LeaderID {
				nodes[id] = addr
			}
		}
		holding := 0
		for id, position := range m.replicaPositions(partitionID, nodes) {
			if position.Found && !moreComplete(mark.through, position) &&
				m.knowsIDs(partitionID, id, "the release of former replicas", alive) {
				holding++
			}
		}
		if holding < need {
			continue
		}
		updated := info.clone()
		updated.Retiring = nil
		if err := store.ProposePartition(&updated, false); err != nil {
			log.Printf("[CLUSTER] Partition %d: releasing retired replicas %v failed: %v", partitionID, info.Retiring, err)
			continue
		}
		delete(m.retireMarks, partitionID)
		log.Printf("[CLUSTER] Partition %d: %d replicas hold the log through offset %d; former replicas %v are released",
			partitionID, holding, mark.through.LastOffset, info.Retiring)
	}
}

// handoffMayStart decides whether a leadership handoff can begin now. The
// leader refuses publishes for the whole handoff, so with replication it
// waits until the target is nearly caught up. Without replication the target
// can only copy the partition after the leader has stopped, so it starts
// straight away.
func (m *Manager) handoffMayStart(partitionID int32, leader, target string, alive map[string]string, metadataIndex int64) bool {
	m.mu.Lock()
	retryAt := m.transferRetryAt[partitionID]
	m.mu.Unlock()
	if time.Now().Before(retryAt) {
		return false
	}
	positions := m.replicaPositions(partitionID, map[string]string{leader: alive[leader], target: alive[target]})
	leaderPos, okLeader := positions[leader]
	targetPos, okTarget := positions[target]
	if !okLeader || !okTarget {
		return false // one of them is not reachable yet
	}
	if m.config.ReplicationFactor > 1 && !leaderPos.AcceptingWrites && moreComplete(targetPos, leaderPos) {
		// It came back without the log it had, and has nothing to hand over;
		// replaceLeadersThatDoNotLead has another leader elected.
		return false
	}
	if m.config.ReplicationFactor <= 1 {
		return m.targetHearsMetadata(partitionID, target, alive, metadataIndex)
	}
	// The target also has to know what the consumer groups have finished
	// (see targetHoldsProgress). Asked here, before the leader stops taking
	// publishes, the copy does not lengthen the handoff.
	return leaderPos.LastOffset-targetPos.LastOffset <= transferStartLag &&
		m.targetHoldsProgress(partitionID, leader, target, alive) &&
		m.targetHearsMetadata(partitionID, target, alive, metadataIndex) &&
		m.knowsIDs(partitionID, target, "the handoff to it", alive)
}

// advanceTransfers completes or abandons the handoffs in progress. A handoff
// completes when the leader reports that it has stopped accepting publishes
// and the target's log ends exactly where the leader's does: nothing can have
// been acknowledged that the target lacks. It is abandoned, leaving the leader
// in place, when the target disappears, the ring no longer wants it, or it
// takes too long.
func (m *Manager) advanceTransfers() {
	if !m.metadataCurrent() {
		return
	}
	m.leadershipMu.Lock()
	defer m.leadershipMu.Unlock()
	m.mu.RLock()
	store, rt := m.assignments, m.router
	m.mu.RUnlock()
	if store == nil || rt == nil || !store.IsLeader() {
		return
	}
	var alive map[string]string
	var ring map[int32]PartitionInfo
	for partitionID, info := range store.Partitions() {
		if info.TransferTo == "" {
			continue
		}
		if alive == nil {
			alive, ring = m.aliveNodes(), rt.DesiredAssignments()
		}
		leader, target := info.LeaderID, info.TransferTo
		if _, ok := alive[leader]; !ok {
			continue // checkPartitionHealth elects; that also ends the handoff
		}

		limit := transferTimeout
		if m.config.ReplicationFactor <= 1 {
			limit = transferTimeoutUnreplicated
		}
		_, targetAlive := alive[target]
		expired := time.Since(time.UnixMilli(info.TransferStartedMs)) > limit
		// A target that stopped advertising what the partition requires
		// (it was restarted on another build) cannot take it over.
		capable := m.supports(target, info.Requires)
		if !targetAlive || !capable || ring[partitionID].LeaderID != target || expired {
			aborted := info.clone()
			aborted.State, aborted.TransferTo, aborted.TransferStartedMs = PartitionStateOnline, "", 0
			if err := store.ProposePartition(&aborted, false); err != nil {
				log.Printf("[CLUSTER] Partition %d: failed to abandon handoff to %s: %v", partitionID, target, err)
				continue
			}
			m.mu.Lock()
			if m.transferRetryAt == nil {
				m.transferRetryAt = make(map[int32]time.Time)
			}
			m.transferRetryAt[partitionID] = time.Now().Add(transferRetryDelay)
			m.mu.Unlock()
			log.Printf("[CLUSTER] Partition %d: abandoned handoff %s -> %s (target alive=%v, capable=%v, expired=%v)", partitionID, leader, target, targetAlive, capable, expired)
			continue
		}

		positions := m.replicaPositions(partitionID, map[string]string{leader: alive[leader], target: alive[target]})
		leaderPos, okLeader := positions[leader]
		targetPos, okTarget := positions[target]
		if !okLeader || !okTarget || leaderPos.AcceptingWrites {
			continue
		}
		if targetPos.LastOffset != leaderPos.LastOffset || targetPos.LastTerm != leaderPos.LastTerm {
			continue
		}
		// It held the consumer progress when the handoff began; a copy sent
		// again since has to end first.
		if m.config.ReplicationFactor > 1 && !m.targetHoldsProgress(partitionID, leader, target, alive) {
			continue
		}
		// Fence the departing leader at info.Epoch before committing handoff
		// completion so it cannot resume epoch < info.Epoch writes after a
		// transient gossip partition made it report AcceptingWrites == false.
		if m.fencesReplicas() {
			fenced := m.fencedPositions(partitionID, map[string]string{leader: alive[leader]}, info.Epoch)
			fencedLeader, okFenced := fenced[leader]
			if !okFenced || fencedLeader.AcceptingWrites ||
				fencedLeader.LastOffset != targetPos.LastOffset || fencedLeader.LastTerm != targetPos.LastTerm {
				continue
			}
			leaderPos = fencedLeader
			positions[leader] = fencedLeader
		}

		done := info.clone()
		done.Epoch = epochAbove(positions, info.Epoch+1)
		done.LeaderID = target
		done.Replicas, done.ISR = ring[partitionID].Replicas, ring[partitionID].ISR
		if len(m.unsupportedNodes(done.Replicas, info.Requires)) > 0 {
			done.Replicas, done.ISR = withNode(info.Replicas, target), withNode(info.ISR, target)
		}
		if m.tracksRetiring(true) {
			done.Retiring = retiringAfter(info, done.Replicas)
		} else {
			done.Retiring = nil
		}
		done.State, done.TransferTo, done.TransferStartedMs = PartitionStateOnline, "", 0
		done.Elected = nil // the target was shown to hold the leader's log, not elected
		if err := store.ProposePartition(&done, false); err != nil {
			log.Printf("[CLUSTER] Partition %d: failed to complete handoff to %s: %v", partitionID, target, err)
			continue
		}
		// The ring's entry is left as the ring has it: what was read from it
		// above may be older than what it says now.
		log.Printf("[CLUSTER] Partition %d: leadership handed off %s -> %s at offset %d", partitionID, leader, target, leaderPos.LastOffset)
	}
}
