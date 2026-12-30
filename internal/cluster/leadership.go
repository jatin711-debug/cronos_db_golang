package cluster

import (
	"context"
	"fmt"
	"slices"
	"strings"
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

// OtherReplicas returns the internal addresses of the nodes other than this one
// that hold a partition and are alive: its leader, the other replicas, and the
// former ones that are not released yet. all is false when there are more, or
// this node is not known to be one of them.
func (m *Manager) OtherReplicas(partitionID int32) (addresses []string, all bool) {
	info, ok := m.committedRaw(partitionID)
	if !ok {
		return nil, false
	}
	alive := m.aliveNodes()
	members := electionMembers(info)
	all = slices.Contains(members, m.config.NodeID)
	for _, nodeID := range members {
		if nodeID == m.config.NodeID {
			continue
		}
		address := alive[nodeID]
		switch {
		case address == "":
			all = false
		case nodeID == info.LeaderID:
			addresses = append([]string{address}, addresses...)
		default:
			addresses = append(addresses, address)
		}
	}
	return addresses, all
}

// IsPartitionWritable reports whether this node may accept publishes for a
// partition right now: it is the committed leader, no handoff is under way, it
// is not being stopped, and it counts enough of the partition's replicas as
// alive for a publish to be acknowledged.
func (m *Manager) IsPartitionWritable(partitionID int32) bool {
	if m.steppingDown.Load() {
		return false
	}
	if info, ok := m.committed(partitionID); ok {
		if !m.metadataCurrent() {
			return false
		}
		if m.isHeldBack(partitionID, info.Epoch) {
			return false
		}
		return info.LeaderID == m.config.NodeID && info.TransferTo == "" && m.seesEnoughReplicas(info)
	}
	if m.leadershipIsCommitted() {
		return false // no leader has been committed for it yet
	}
	m.mu.RLock()
	rt := m.router
	m.mu.RUnlock()
	if rt == nil {
		return false
	}
	return rt.IsPartitionLeader(partitionID)
}

func (m *Manager) isHeldBack(partitionID int32, epoch int64) bool {
	m.takeUpMu.Lock()
	held := m.heldBack[partitionID]
	m.takeUpMu.Unlock()
	return held != "" && strings.HasPrefix(held, fmt.Sprintf("%d/", epoch))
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
	if m.steppingDown.Load() {
		return false, "this node is being stopped"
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
	m.mu.RLock()
	rt := m.router
	m.mu.RUnlock()
	if rt == nil {
		return false
	}
	_, err := rt.GetPartitionLeader(partitionID)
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
	m.mu.RLock()
	mem := m.membership
	m.mu.RUnlock()
	alive := make(map[string]string)
	if mem == nil {
		return alive
	}
	for _, node := range mem.GetAliveNodes() {
		alive[node.ID] = node.Address
	}
	return alive
}

// partitionReleaser is implemented by a partition accessor that can unload a
// partition this node no longer holds.
type partitionReleaser interface {
	ReleasePartition(partitionID int32) error
}

// followerPromoter is implemented by a partition accessor that can take up a
// leadership with its followers already connected (see
// partition.PartitionManager.PromoteWithFollowers).
type followerPromoter interface {
	// PromoteWithFollowers is PromoteToLeader with the replicas to replicate
	// to: their internal addresses by node ID.
	PromoteWithFollowers(partitionID int32, epoch int64, followers map[string]string) error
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

// withNode returns nodes with id included.
func withNode(nodes []string, id string) []string {
	for _, existing := range nodes {
		if existing == id {
			return append([]string(nil), nodes...)
		}
	}
	return append(append([]string(nil), nodes...), id)
}
