package cluster

import (
	"fmt"
	"log"
)

// reconcileLocalLeadership makes this node's partitions match the committed
// assignment: it leads the partitions it is named leader of, replicating to
// their other replicas, and stops leading every other partition. Until an
// assignment is committed (cluster bootstrap) the ring's view is used.
func (m *Manager) reconcileLocalLeadership() {
	if !m.metadataCurrent() {
		return // see metadataCurrent
	}
	m.mu.RLock()
	pa := m.partitionAccessor
	rt := m.router
	mem := m.membership
	nodeID := m.config.NodeID
	replicated := m.config.ReplicationFactor > 1
	m.mu.RUnlock()
	if pa == nil || rt == nil || mem == nil {
		return
	}

	alive := m.aliveNodes()
	committedOnly := m.leadershipIsCommitted()
	for partitionID, ring := range rt.DesiredAssignments() {
		leader, epoch, followers, transferTo := ring.LeaderID, ring.Epoch, ring.Replicas, ""
		committed, isCommitted := m.committed(partitionID)
		if isCommitted {
			leader, epoch, followers, transferTo = committed.LeaderID, committed.Epoch, committed.Replicas, committed.TransferTo
		} else if committedOnly {
			m.forgetTakeUp(partitionID)
			// If Raft committed a vacant assignment (Step 1 of an election),
			// demote any local leader immediately so it stops delivering,
			// exporting, compacting, or relocating under the old epoch.
			if raw, hasEntry := m.committedRaw(partitionID); hasEntry && raw.LeaderID == "" {
				_ = pa.DemoteFromLeader(partitionID)
			}
			continue // nothing committed for it yet: the ring alone makes no leader
		}

		if leader != nodeID {
			m.forgetTakeUp(partitionID)
			if isCommitted {
				// Another node is the committed leader: this one must not lead.
				// (An error only means the partition is not held here.)
				_ = pa.DemoteFromLeader(partitionID)
				switch {
				case transferTo == nodeID:
					if !replicated {
						m.pullForHandoff(partitionID, alive[leader])
					}
				case !holdsReplica(committed, nodeID):
					// Neither leader, replica nor handoff target: a node that
					// led this partition before the others joined would keep
					// it loaded, and its timers running, for good.
					if releaser, ok := pa.(partitionReleaser); ok {
						if err := releaser.ReleasePartition(partitionID); err != nil {
							log.Printf("[CLUSTER] reconcile: release partition %d failed: %v", partitionID, err)
						}
					}
				}
			}
			continue
		}
		if epoch <= 0 {
			log.Printf("[CLUSTER] reconcile: skip partition %d with no positive leadership epoch", partitionID)
			continue
		}
		if replicated && isCommitted {
			members := electionMembers(committed)
			if transferTo != "" {
				members = append(members, transferTo)
			}
			if !m.mayTakeUp(partitionID, epoch, members, alive, committed.Elected) {
				continue
			}
		}
		// A leader replicates to the replicas of its assignment and to no
		// other node. The followers placement has dropped go before the
		// assignment's epoch is taken up: a leader that reports the epoch
		// counts no acknowledgement of theirs any more (see releaseRetired).
		// It used to keep them for as long as it ran, and a dropped node
		// took up the partition again to store what it was sent.
		if pruner, ok := pa.(followerPruner); ok && replicated && isCommitted {
			keep := followers
			if transferTo != "" {
				keep = append(append([]string(nil), followers...), transferTo)
			}
			if err := pruner.RetainFollowers(partitionID, keep); err != nil {
				log.Printf("[CLUSTER] reconcile: drop former followers of partition %d failed: %v", partitionID, err)
				continue
			}
		}
		if transferTo != "" {
			followers = append(append([]string(nil), followers...), transferTo)
		}
		connect := make(map[string]string, len(followers)) // those that are alive
		for _, replicaID := range followers {
			if addr := alive[replicaID]; replicated && replicaID != nodeID && addr != "" {
				connect[replicaID] = addr
			}
		}
		// Idempotent: once the local replication leader exists this only
		// refreshes its epoch.
		var err error
		if promoter, ok := pa.(followerPromoter); ok {
			err = promoter.PromoteWithFollowers(partitionID, epoch, connect)
		} else {
			err = pa.PromoteToLeader(partitionID, epoch)
		}
		if err != nil {
			log.Printf("[CLUSTER] reconcile: promote partition %d failed: %v", partitionID, err)
			continue
		}
		m.noteTakenUp(partitionID, epoch)
		for replicaID, addr := range connect {
			if err := pa.AddFollower(partitionID, replicaID, addr); err != nil {
				log.Printf("[CLUSTER] reconcile: add follower %s to partition %d failed: %v", replicaID, partitionID, err)
			}
		}
	}
}

// mayTakeUp reports whether this node may take up the leadership of a
// partition that the cluster has committed to it at epoch. members are the
// partition's replicas, retiring ones and a handoff target included.
//
// What the cluster committed can be older than this node's log. A node that
// lost its disk and was started again under its name before the others had
// seen it go is still the committed leader of what it led. Leading with an
// empty log, it had its followers, which make their logs match the leader's,
// remove everything they held, acknowledged events not yet delivered among
// them. So before it takes a leadership up, a node asks the other replicas
// where their logs end. While one holds more than it does, it does not lead:
// the node that coordinates the cluster then finds a leader that does not
// lead while another replica holds more of the log, and elects another
// (replaceLeadersThatDoNotLead).
//
// A node that has never accepted a leader of the partition (its epoch is 0)
// has nothing to show that it held the partition at all, and also waits until
// another replica has answered: it must not take silence for an empty
// partition. A node that holds the partition goes on what it hears, as
// before, so that a failover does not wait for a replica that is down.
//
// A replica that holds more is no reason to wait when the election that chose
// this node shows its extra entries were never acknowledged (see
// ElectionRecord): they are all of a term before the election's fence, and
// this node's log still reaches where it ended when it was chosen. That is
// the leader the election replaced, cut off from the node that decided it but
// not from this one, with publishes it had appended and could no longer have
// confirmed. Waiting for it would hold the partition without a leader until
// the link came back, since the node that decides cannot see the replica it
// would wait for, and so never elects another (replaceLeadersThatDoNotLead).
//
// The check is made when this process takes a partition up, not on every
// round while it leads it.
func (m *Manager) mayTakeUp(partitionID int32, epoch int64, members []string, alive map[string]string, elected *ElectionRecord) bool {
	nodeID := m.config.NodeID
	m.takeUpMu.Lock()
	_, leading := m.takenUp[partitionID]
	m.takeUpMu.Unlock()
	m.mu.RLock()
	hasPositions := m.positions != nil
	m.mu.RUnlock()
	if leading || !hasPositions {
		return true
	}

	nodes := map[string]string{nodeID: ""}
	seen := map[string]bool{nodeID: true}
	others := 0
	for _, id := range members {
		if id == "" || seen[id] {
			continue
		}
		seen[id] = true
		others++
		if addr, ok := alive[id]; ok && addr != "" {
			nodes[id] = addr
		}
	}
	positions := m.replicaPositions(partitionID, nodes)
	own, ok := positions[nodeID]
	if !ok {
		m.holdBack(partitionID, epoch, "unreadable", "the end of its own log could not be read")
		return false
	}
	vouched := elected != nil && elected.Leader == nodeID &&
		!moreComplete(ReplicaPosition{LastOffset: elected.LastOffset, LastTerm: elected.LastTerm}, own)
	answered, ahead, unacknowledged := 0, "", ""
	for id, position := range positions {
		if id == nodeID {
			continue
		}
		answered++
		switch {
		case !moreComplete(position, own):
		case vouched && position.LastTerm < elected.FenceEpoch:
			unacknowledged = id
		case ahead == "" || moreComplete(position, positions[ahead]):
			ahead = id
		}
	}
	switch {
	case ahead != "":
		m.holdBack(partitionID, epoch, "behind", fmt.Sprintf(
			"%s holds more of the log (through offset %d, term %d) than this node (through offset %d, term %d); another leader has to be elected",
			ahead, positions[ahead].LastOffset, positions[ahead].LastTerm, own.LastOffset, own.LastTerm))
		return false
	case own.Epoch == 0 && others > 0 && answered == 0:
		m.holdBack(partitionID, epoch, "unconfirmed", "this node has never held the partition, and no other replica has said yet where its log ends")
		return false
	}
	if unacknowledged != "" {
		position := positions[unacknowledged]
		log.Printf("[CLUSTER] Partition %d: taking up the leadership at epoch %d although %s holds more of the log (through offset %d, term %d) than this node (through offset %d, term %d): "+
			"it was elected at a fence of epoch %d, and entries of an older term that it lacks were never acknowledged",
			partitionID, epoch, unacknowledged, position.LastOffset, position.LastTerm, own.LastOffset, own.LastTerm, elected.FenceEpoch)
	}
	return true
}

// holdBack logs, once for each epoch and reason, that this node does not take
// up the leadership of a partition.
func (m *Manager) holdBack(partitionID int32, epoch int64, reason, detail string) {
	key := fmt.Sprintf("%d/%s", epoch, reason)
	m.takeUpMu.Lock()
	defer m.takeUpMu.Unlock()
	if m.heldBack[partitionID] == key {
		return
	}
	if m.heldBack == nil {
		m.heldBack = make(map[int32]string)
	}
	m.heldBack[partitionID] = key
	log.Printf("[CLUSTER] Partition %d: not taking up the leadership committed to this node at epoch %d: %s", partitionID, epoch, detail)
}

// noteTakenUp records that this process leads a partition at epoch.
func (m *Manager) noteTakenUp(partitionID int32, epoch int64) {
	m.takeUpMu.Lock()
	defer m.takeUpMu.Unlock()
	if m.takenUp == nil {
		m.takenUp = make(map[int32]int64)
	}
	if _, held := m.heldBack[partitionID]; held {
		log.Printf("[CLUSTER] Partition %d: taking up the leadership at epoch %d", partitionID, epoch)
		delete(m.heldBack, partitionID)
	}
	m.takenUp[partitionID] = epoch
}

// forgetTakeUp records that this node does not lead a partition, so that it
// checks again before it next takes it up.
func (m *Manager) forgetTakeUp(partitionID int32) {
	m.takeUpMu.Lock()
	defer m.takeUpMu.Unlock()
	delete(m.takenUp, partitionID)
	delete(m.heldBack, partitionID)
}

// pullForHandoff copies a partition from its leader to this node, which is
// about to take it over. It is used when there is no replication stream to
// bring the target up to date (replication factor 1). One copy runs at a time
// per partition; the handoff completes once the logs are equal.
func (m *Manager) pullForHandoff(partitionID int32, leaderAddr string) {
	if leaderAddr == "" {
		return
	}
	m.mu.Lock()
	pa := m.partitionAccessor
	if pa == nil {
		m.mu.Unlock()
		return
	}
	if m.pulling == nil {
		m.pulling = make(map[int32]bool)
	}
	if m.pulling[partitionID] {
		m.mu.Unlock()
		return
	}
	m.pulling[partitionID] = true
	m.bgWG.Add(1)
	m.mu.Unlock()

	go func() {
		defer m.bgWG.Done()
		defer func() {
			m.mu.Lock()
			delete(m.pulling, partitionID)
			m.mu.Unlock()
		}()
		positions := m.replicaPositions(partitionID, map[string]string{m.config.NodeID: "", "leader": leaderAddr})
		local, okLocal := positions[m.config.NodeID]
		remote, okRemote := positions["leader"]
		if !okLocal || !okRemote || remote.AcceptingWrites {
			return // the leader has not stopped yet; a copy now could miss writes
		}
		if local.LastOffset == remote.LastOffset && local.LastTerm == remote.LastTerm {
			return
		}
		if err := pa.GetOrCreatePartition(partitionID); err != nil {
			log.Printf("[CLUSTER] handoff: create partition %d: %v", partitionID, err)
			return
		}
		if err := pa.SyncPartitionFromLeader(partitionID, leaderAddr); err != nil {
			log.Printf("[CLUSTER] handoff: copy partition %d from %s: %v", partitionID, leaderAddr, err)
		}
	}()
}
