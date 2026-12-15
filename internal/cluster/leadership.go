package cluster

import (
	"context"
	"fmt"
	"log"
	"slices"
	"sort"
	"sync"
	"time"
)

// Partition leadership has one authority: the assignment committed through
// Raft. The hash ring only says where replicas should live and which node
// would ideally lead; it never makes a node the leader by itself. Leadership
// moves in these ways, all committed by the Raft leader:
//
//   - failover, when the committed leader is dead: the reachable replica with
//     the most complete log is elected;
//   - the same election when the committed leader is alive but came back
//     without the log it had, and another replica holds more of it;
//   - handoff, when the ring prefers another live replica: the current leader
//     first stops accepting publishes, and the target takes over only once its
//     log is shown to equal the leader's.
//
// Every node then follows the committed assignment: it promotes itself when it
// is named leader, unless another replica holds more of the log than it does
// that may have been acknowledged (see mayTakeUp), and steps down when another
// node is.

// ReplicaPosition describes where one replica's log ends.
type ReplicaPosition struct {
	// Found is false when the node holds no data for the partition.
	Found bool
	// LastOffset and LastTerm identify the last log entry (-1, 0 when empty).
	LastOffset int64
	LastTerm   int64
	// Epoch is the highest leadership epoch the replica has accepted.
	Epoch int64
	// AcceptingWrites is true while the node serves publishes as leader.
	AcceptingWrites bool
}

// ReplicaPositioner reports replica log positions. It is implemented by the
// partition accessor; an accessor without it falls back to the offsets leaders
// last reported, which may be stale.
type ReplicaPositioner interface {
	// ReplicaLogPosition returns the log position of the replica on the node
	// whose internal address is addr. An empty addr means this node.
	ReplicaLogPosition(ctx context.Context, addr string, partitionID int32) (found bool, lastOffset, lastTerm, epoch int64, acceptingWrites bool, err error)
}

// ReplicaFencer is a ReplicaPositioner whose replicas can be told, before
// they report, to accept no leader of an older epoch any more.
type ReplicaFencer interface {
	// FencedReplicaLogPosition is ReplicaLogPosition, taken after the replica
	// has durably stopped accepting leaders of an epoch below fenceEpoch.
	FencedReplicaLogPosition(ctx context.Context, addr string, partitionID int32, fenceEpoch int64) (found bool, lastOffset, lastTerm, epoch int64, acceptingWrites bool, err error)
}

// assignmentStore is the committed partition metadata and the way to change it.
type assignmentStore interface {
	IsLeader() bool
	Partition(id int32) (PartitionInfo, bool)
	Partitions() map[int32]PartitionInfo
	ProposePartition(info *PartitionInfo, assign bool) error
	// RequirePartition commits capabilities a partition requires.
	RequirePartition(partitionID int32, caps []string) error
}

const (
	// positionQueryTimeout bounds one round of replica position queries.
	positionQueryTimeout = 2 * time.Second
	// transferStartLag is how far behind (in events) a handoff target may be
	// when the handoff starts. Publishes are refused for its duration, so it
	// only starts once the remaining catch-up is short.
	transferStartLag = 50_000
	// transferTimeout and transferTimeoutUnreplicated abandon a handoff that
	// has not completed. Without replication the target copies the whole
	// partition, which takes longer.
	transferTimeout             = 30 * time.Second
	transferTimeoutUnreplicated = 5 * time.Minute
	// transferRetryDelay keeps an abandoned handoff from restarting at once
	// and refusing publishes again.
	transferRetryDelay = time.Minute
)

// committedRaw returns the Raft-committed assignment entry even when its
// LeaderID is vacant (Step 1 of an election).
func (m *Manager) committedRaw(partitionID int32) (PartitionInfo, bool) {
	m.mu.RLock()
	store := m.assignments
	m.mu.RUnlock()
	if store == nil {
		return PartitionInfo{}, false
	}
	return store.Partition(partitionID)
}

// committed returns the Raft-committed assignment of a partition.
func (m *Manager) committed(partitionID int32) (PartitionInfo, bool) {
	info, ok := m.committedRaw(partitionID)
	if !ok || info.LeaderID == "" {
		return PartitionInfo{}, false
	}
	return info, true
}

// IsPartitionWritable reports whether this node may accept publishes for a
// partition right now: it is the committed leader, no handoff is under way,
// and it counts enough of the partition's replicas as alive for a publish to
// be acknowledged.
func (m *Manager) IsPartitionWritable(partitionID int32) bool {
	if info, ok := m.committed(partitionID); ok {
		return info.LeaderID == m.config.NodeID && info.TransferTo == "" && m.seesEnoughReplicas(info)
	}
	if m.leadershipIsCommitted() {
		return false // no leader has been committed for it yet
	}
	return m.router.IsPartitionLeader(partitionID)
}

// aliveViewFor is how long seesEnoughReplicas uses one reading of who is
// alive. It is asked for every publish.
var aliveViewFor = 250 * time.Millisecond

// aliveView is who this node counted as alive at one moment.
type aliveView struct {
	at    time.Time
	nodes map[string]string
}

// seesEnoughReplicas reports whether this node counts enough replicas of a
// partition as alive, itself included, to make up the in-sync replicas a
// publish needs.
//
// A leader that is cut off from the other replicas is still the committed
// leader as far as it can tell: the change that replaces it is committed by
// the nodes it cannot hear. It cannot acknowledge anything, since no second
// replica answers, but it used to take every publish, write it to its own
// log and hold the caller until the replication timed out. Applications that
// still reached it were held up for as long as the network was down, while
// the node that could have taken their publishes waited next to it. A leader
// in that position now says at once that the publish has to go elsewhere.
func (m *Manager) seesEnoughReplicas(info PartitionInfo) bool {
	need := m.config.MinInSyncReplicas
	m.mu.RLock()
	mem := m.membership
	m.mu.RUnlock()
	if need <= 1 || mem == nil {
		return true
	}
	view := m.alive.Load()
	if view == nil || time.Since(view.at) >= aliveViewFor {
		view = &aliveView{at: time.Now(), nodes: m.aliveNodes()}
		m.alive.Store(view)
	}
	seen := 1 // this node
	for _, replica := range info.Replicas {
		if replica == m.config.NodeID {
			continue
		}
		if _, ok := view.nodes[replica]; ok {
			seen++
		}
	}
	return seen >= need
}

// leadershipIsCommitted reports whether committed assignments are this node's
// only source of leadership, which they are whenever it has an assignment
// store. A partition without a committed assignment then has no leader here,
// whatever the hash ring would pick: a node that has just joined does not know
// yet what the cluster committed before it arrived, and its ring would have it
// take over partitions that another node is leading.
func (m *Manager) leadershipIsCommitted() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.assignments != nil
}

// localEpochs is implemented by a partition accessor that can say at which
// epoch this node has taken a partition up (0 when it has not).
type localEpochs interface {
	GetPartitionEpoch(partitionID int32) int64
}

// LeadershipReady reports whether this node can serve publishes for every
// partition it is supposed to: each partition has a committed leader, and the
// ones committed to this node have been taken up here and are not being handed
// over. While it is false, publishes for the partitions named in the detail
// are refused with a retryable error; that is the case while a cluster forms,
// after a failover until the new leader has loaded the partition, during a
// handoff, and while this node's copy of the committed assignments is still
// catching up after a start.
func (m *Manager) LeadershipReady() (bool, string) {
	m.mu.RLock()
	pa, rt, nodeID := m.partitionAccessor, m.router, m.config.NodeID
	m.mu.RUnlock()
	if rt == nil || !m.leadershipIsCommitted() {
		return true, "leadership follows the hash ring"
	}
	if !m.metadataCurrent() {
		return false, "this node's copy of the cluster metadata is still catching up"
	}
	epochs, _ := pa.(localEpochs)

	total, led, unassigned, loading, moving := 0, 0, 0, 0, 0
	for partitionID := range rt.DesiredAssignments() {
		total++
		info, ok := m.committed(partitionID)
		switch {
		case !ok:
			unassigned++
		case info.LeaderID != nodeID:
		case info.TransferTo != "":
			moving++
		case epochs != nil && epochs.GetPartitionEpoch(partitionID) < info.Epoch:
			loading++
		default:
			led++
		}
	}
	if unassigned+loading+moving == 0 {
		return true, fmt.Sprintf("leading %d of %d partitions", led, total)
	}
	return false, fmt.Sprintf("%d of %d partitions have no committed leader, %d are being loaded here, %d are being handed over",
		unassigned, total, loading, moving)
}

// noteMembershipChange restarts the settle period for first assignments.
func (m *Manager) noteMembershipChange() {
	m.membershipChangedAt.Store(time.Now().UnixNano())
}

// membershipSettled reports whether partitions that never had a leader may
// be given one now.
//
// Nodes of a new cluster start seconds apart. Assigning as soon as the first
// is up would give it every partition, only to hand most of them over, with
// publishes refused meanwhile, as each of the others arrives. So the first
// assignment waits until the cluster is known to be complete: the configured
// number of nodes is alive, or, failing that, membership has not changed for
// the formation wait.
func (m *Manager) membershipSettled() bool {
	if expected := m.config.ExpectedNodes; expected > 0 && len(m.aliveNodes()) >= expected {
		return true
	}
	changed := m.membershipChangedAt.Load()
	return changed == 0 || time.Since(time.Unix(0, changed)) >= m.config.FormationWait
}

// PartitionHasLeader reports whether a leader is known for the partition.
// It is false while a new cluster is still forming.
func (m *Manager) PartitionHasLeader(partitionID int32) bool {
	_, err := m.router.GetPartitionLeader(partitionID)
	return err == nil
}

// kickReconcile asks the background loop to reconcile soon. It never blocks.
func (m *Manager) kickReconcile() {
	select {
	case m.reconcileCh <- struct{}{}:
	default:
	}
}

// aliveNodes returns the addresses of the nodes membership considers alive.
func (m *Manager) aliveNodes() map[string]string {
	alive := make(map[string]string)
	for _, node := range m.membership.GetAliveNodes() {
		alive[node.ID] = node.Address
	}
	return alive
}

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
		// Idempotent: once the local replication leader exists this only
		// refreshes its epoch.
		if err := pa.PromoteToLeader(partitionID, epoch); err != nil {
			log.Printf("[CLUSTER] reconcile: promote partition %d failed: %v", partitionID, err)
			continue
		}
		m.noteTakenUp(partitionID, epoch)
		if !replicated {
			continue
		}
		if transferTo != "" {
			followers = append(append([]string(nil), followers...), transferTo)
		}
		added := make(map[string]bool, len(followers))
		for _, replicaID := range followers {
			addr := alive[replicaID]
			if replicaID == nodeID || addr == "" || added[replicaID] {
				continue // itself, not currently alive, or already handled
			}
			added[replicaID] = true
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

// partitionReleaser is implemented by a partition accessor that can unload a
// partition this node no longer holds.
type partitionReleaser interface {
	ReleasePartition(partitionID int32) error
}

// followerPruner is implemented by a partition accessor that can stop a
// leader replicating to nodes that are no longer replicas.
type followerPruner interface {
	RetainFollowers(partitionID int32, keep []string) error
}

// holdsReplica reports whether nodeID is the leader, a replica, a retiring
// former replica or the handoff target of a committed assignment.
func holdsReplica(info PartitionInfo, nodeID string) bool {
	if info.LeaderID == nodeID || info.TransferTo == nodeID {
		return true
	}
	return slices.Contains(info.Replicas, nodeID) || slices.Contains(info.Retiring, nodeID)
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
	if m.pulling == nil {
		m.pulling = make(map[int32]bool)
	}
	if m.pulling[partitionID] {
		m.mu.Unlock()
		return
	}
	m.pulling[partitionID] = true
	pa := m.partitionAccessor
	m.mu.Unlock()

	go func() {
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
// alone: no replica holds more than it does, which is why it was chosen.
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
		if info.LeaderID == "" || !leaderAlive || info.TransferTo != "" || info.Epoch <= 0 {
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
			leader, ok := m.replicaPositions(partitionID, map[string]string{info.LeaderID: leaderAddr})[info.LeaderID]
			if !ok || leader.AcceptingWrites {
				return
			}
			for id, position := range m.replicaPositions(partitionID, others) {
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
		if !ok || info.LeaderID != s.leader || info.Epoch != s.epoch || info.TransferTo != "" {
			continue // the assignment changed meanwhile
		}
		log.Printf("[CLUSTER] Partition %d: %s; electing another leader", partitionID, s.detail)
		m.electNewLeader(partitionID, &info)
	}
}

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
			} else if m.handoffMayStart(partitionID, existing.LeaderID, ringLeader, alive) {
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

// electionMembers is who an election asks: the replicas and the retiring
// former replicas.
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
		for _, position := range m.replicaPositions(partitionID, nodes) {
			if position.Found && !moreComplete(mark.through, position) {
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
func (m *Manager) handoffMayStart(partitionID int32, leader, target string, alive map[string]string) bool {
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
	if m.config.ReplicationFactor <= 1 {
		return true
	}
	// The target also has to know what the consumer groups have finished
	// (see targetHoldsProgress). Asked here, before the leader stops taking
	// publishes, the copy does not lengthen the handoff.
	return leaderPos.LastOffset-targetPos.LastOffset <= transferStartLag &&
		m.targetHoldsProgress(partitionID, leader, target, alive)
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

// withNode returns nodes with id included.
func withNode(nodes []string, id string) []string {
	for _, existing := range nodes {
		if existing == id {
			return append([]string(nil), nodes...)
		}
	}
	return append(append([]string(nil), nodes...), id)
}
