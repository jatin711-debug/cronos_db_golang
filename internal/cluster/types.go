// Package cluster implements cluster membership, consistent hashing, Raft-backed
// metadata consensus, partition routing, and leader failover for CronosDB.
package cluster

import (
	"crypto/tls"
	"time"
)

// NodeState represents the liveness state of a cluster node in membership.
type NodeState int

const (
	// NodeStateUnknown indicates the node state has not been determined.
	NodeStateUnknown NodeState = iota
	// NodeStateAlive indicates the node is responding to heartbeats.
	NodeStateAlive
	// NodeStateSuspect indicates the node missed heartbeats and is under suspicion.
	NodeStateSuspect
	// NodeStateDead indicates the node is considered failed after the suspect timeout.
	NodeStateDead
	// NodeStateLeft indicates the node left the cluster gracefully.
	NodeStateLeft
)

// String returns a human-readable name for the node state.
func (s NodeState) String() string {
	switch s {
	case NodeStateAlive:
		return "alive"
	case NodeStateSuspect:
		return "suspect"
	case NodeStateDead:
		return "dead"
	case NodeStateLeft:
		return "left"
	default:
		return "unknown"
	}
}

// NodeRole represents the Raft/consensus role of a node in the cluster.
type NodeRole int

const (
	// NodeRoleFollower indicates the node is a Raft follower (or partition replica).
	NodeRoleFollower NodeRole = iota
	// NodeRoleCandidate indicates the node is campaigning for leadership.
	NodeRoleCandidate
	// NodeRoleLeader indicates the node is the cluster or partition leader.
	NodeRoleLeader
)

// String returns a human-readable name for the node role.
func (r NodeRole) String() string {
	switch r {
	case NodeRoleFollower:
		return "follower"
	case NodeRoleCandidate:
		return "candidate"
	case NodeRoleLeader:
		return "leader"
	default:
		return "unknown"
	}
}

// Node represents a peer in the CronosDB cluster, including network endpoints,
// liveness, role, and topology labels used for rack-aware placement.
type Node struct {
	// ID is the unique node identifier within the cluster.
	ID string `json:"id"`
	// Address is the cluster gRPC address, where other nodes reach this
	// node's replication and Raft services. Clients cannot use it.
	Address string `json:"address"`
	// ClientAddr is the address clients reach this node's public gRPC port
	// at, when the node was given one (--advertise-grpc-addr).
	ClientAddr string `json:"client_addr,omitempty"`
	// Capabilities are what the node's build advertises (capabilities.go);
	// none for a build that predates them.
	Capabilities []string `json:"capabilities,omitempty"`
	// GossipAddr is the membership/gossip bind address used for heartbeats.
	GossipAddr string `json:"gossip_addr"`
	// HTTPAddr is the HTTP address used for health checks and admin endpoints.
	HTTPAddr string `json:"http_addr"`
	// RaftAddr is the Raft transport address used for consensus RPCs.
	RaftAddr string `json:"raft_addr"`
	// State is the current membership liveness state of the node.
	State NodeState `json:"state"`
	// Role is the current cluster consensus role of the node.
	Role NodeRole `json:"role"`
	// Meta holds optional free-form key/value metadata advertised by the node.
	Meta map[string]string `json:"meta"`
	// JoinedAt is when the node first joined the cluster view.
	JoinedAt time.Time `json:"joined_at"`
	// UpdatedAt is the last time membership information for the node was refreshed.
	UpdatedAt time.Time `json:"updated_at"`
	// Partitions lists partition assignments currently associated with the node.
	Partitions []PartitionAssignment `json:"partitions"`
	// Rack is the rack topology label used for rack-aware replica placement.
	Rack string `json:"rack,omitempty"`
	// Zone is the availability-zone topology label.
	Zone string `json:"zone,omitempty"`
	// Region is the geographic region topology label.
	Region string `json:"region,omitempty"`
}

// clone returns a deep copy of n so callers can read Node fields without racing
// against concurrent membership state updates.
func (n *Node) clone() *Node {
	if n == nil {
		return nil
	}
	cp := *n
	if len(n.Capabilities) > 0 {
		cp.Capabilities = append([]string(nil), n.Capabilities...)
	}
	if len(n.Meta) > 0 {
		cp.Meta = make(map[string]string, len(n.Meta))
		for k, v := range n.Meta {
			cp.Meta[k] = v
		}
	}
	if len(n.Partitions) > 0 {
		cp.Partitions = append([]PartitionAssignment(nil), n.Partitions...)
	}
	return &cp
}

// clone returns a deep copy of s so callers never read live internal maps.
func (s *ClusterState) clone() *ClusterState {
	if s == nil {
		return nil
	}
	cp := &ClusterState{
		ClusterID:  s.ClusterID,
		LeaderID:   s.LeaderID,
		Term:       s.Term,
		Nodes:      make(map[string]*Node, len(s.Nodes)),
		Partitions: make(map[int32]*PartitionInfo, len(s.Partitions)),
		UpdatedAt:  s.UpdatedAt,
	}
	for k, n := range s.Nodes {
		cp.Nodes[k] = n.clone()
	}
	for k, p := range s.Partitions {
		if p != nil {
			pc := p.clone()
			cp.Partitions[k] = &pc
		}
	}
	return cp
}

// PartitionAssignment represents a single partition assigned to a node with a
// leadership or replica role and leadership epoch.
type PartitionAssignment struct {
	// PartitionID is the numeric partition identifier.
	PartitionID int32 `json:"partition_id"`
	// Role is Leader or Follower for this partition on the node.
	Role NodeRole `json:"role"`
	// Epoch is the leadership epoch for the assignment.
	Epoch int64 `json:"epoch"`
}

// ClusterState represents the authoritative (or membership-view) snapshot of
// cluster-wide metadata: nodes, partitions, and current leader.
type ClusterState struct {
	// ClusterID is the logical cluster identifier.
	ClusterID string `json:"cluster_id"`
	// LeaderID is the node ID of the current cluster metadata leader.
	LeaderID string `json:"leader_id"`
	// Term is the current Raft term when Raft is enabled.
	Term int64 `json:"term"`
	// Nodes maps node ID to node metadata.
	Nodes map[string]*Node `json:"nodes"`
	// Partitions maps partition ID to partition assignment metadata.
	Partitions map[int32]*PartitionInfo `json:"partitions"`
	// UpdatedAt is when this cluster state snapshot was last modified.
	UpdatedAt time.Time `json:"updated_at"`
}

// PartitionInfo represents partition assignment and replication metadata used
// for routing, failover, and ISR tracking.
type PartitionInfo struct {
	// ID is the partition identifier.
	ID int32 `json:"id"`
	// Topic is the logical topic associated with the partition, if any.
	Topic string `json:"topic"`
	// LeaderID is the node ID of the current partition leader.
	LeaderID string `json:"leader_id"`
	// Replicas is the ordered list of replica node IDs (leader first when set by the ring).
	Replicas []string `json:"replicas"`
	// ISR is the set of in-sync replica node IDs.
	ISR []string `json:"isr"`
	// Epoch is the leadership epoch; increments on each leader change.
	Epoch int64 `json:"epoch"`
	// State is the operational state of the partition (online, rebalancing, offline).
	State PartitionState `json:"state"`
	// ReplicaOffsets maps replica node ID to its known high-watermark offset.
	ReplicaOffsets map[string]int64 `json:"replica_offsets"`
	// TransferTo names the replica that leadership is being handed to. While it
	// is set the leader accepts no publishes, so the target can be shown to
	// hold the whole log before it takes over.
	TransferTo string `json:"transfer_to,omitempty"`
	// TransferStartedMs is when the handoff began (Unix ms), for timing it out.
	TransferStartedMs int64 `json:"transfer_started_ms,omitempty"`
	// Requires names the capabilities every node that holds, leads or takes
	// over the partition must advertise (see capabilities.go). It only grows.
	Requires []string `json:"requires,omitempty"`
	// Retiring names former replicas that placement has dropped and that may
	// still hold acknowledged writes the remaining replicas lack. Elections
	// ask them too and count them in the replicas they must hear from, and
	// they keep their copy, until the leader is known to have stopped
	// replicating to them and enough of Replicas hold everything it had then
	// (see Manager.releaseRetired).
	Retiring []string `json:"retiring,omitempty"`
	// Elected is what the election that chose LeaderID established, when it
	// could rule out losing an acknowledged write. It is nil after a
	// handoff, after an election without that guarantee, and in an
	// assignment from a build that does not record it.
	Elected *ElectionRecord `json:"elected,omitempty"`
}

// ElectionRecord describes an election that heard from enough replicas, each
// first fenced at FenceEpoch, to know that the leader it chose held every
// acknowledged write. A leader of an older epoch could not have anything
// acknowledged after the fence: too few replicas still accepted it. So a
// replica that holds entries beyond the chosen leader's log, all of them of a
// term below FenceEpoch, holds nothing that was acknowledged. The leader may
// take the partition up regardless (see Manager.mayTakeUp), provided its log
// still reaches where it ended when it was elected.
type ElectionRecord struct {
	// Leader is the node the election chose.
	Leader string `json:"leader"`
	// FenceEpoch is the epoch at which the replicas the election heard from
	// stopped accepting older leaders before they answered.
	FenceEpoch int64 `json:"fence_epoch"`
	// LastOffset and LastTerm are where Leader's log ended when it was chosen.
	LastOffset int64 `json:"last_offset"`
	LastTerm   int64 `json:"last_term"`
}

// clone returns a copy that shares no slices or maps with the receiver.
func (p PartitionInfo) clone() PartitionInfo {
	p.Replicas = append([]string(nil), p.Replicas...)
	p.ISR = append([]string(nil), p.ISR...)
	p.Requires = append([]string(nil), p.Requires...)
	p.Retiring = append([]string(nil), p.Retiring...)
	if p.Elected != nil {
		elected := *p.Elected
		p.Elected = &elected
	}
	if p.ReplicaOffsets != nil {
		offsets := make(map[string]int64, len(p.ReplicaOffsets))
		for id, offset := range p.ReplicaOffsets {
			offsets[id] = offset
		}
		p.ReplicaOffsets = offsets
	}
	return p
}

// PartitionState represents the operational state of a partition.
type PartitionState int

const (
	// PartitionStateOffline indicates the partition is not serving traffic.
	PartitionStateOffline PartitionState = iota
	// PartitionStateOnline indicates the partition is active and serving.
	PartitionStateOnline
	// PartitionStateRebalancing indicates replicas or leadership are being moved.
	PartitionStateRebalancing
)

// String returns a human-readable name for the partition state.
func (s PartitionState) String() string {
	switch s {
	case PartitionStateOnline:
		return "online"
	case PartitionStateRebalancing:
		return "rebalancing"
	default:
		return "offline"
	}
}

// Config is the simplified cluster configuration used by process startup (main).
// It is converted into ClusterConfig by NewManager.
type Config struct {
	// NodeID is this node's unique identifier.
	NodeID string
	// DataDir is the base data directory for local state.
	DataDir string
	// GossipAddr is the bind address for membership/gossip traffic.
	GossipAddr string
	// GRPCAddr is the cluster gRPC address, where the replication and Raft
	// services are served; not the port clients use.
	GRPCAddr string
	// ClientAddr is the address clients reach this node's public gRPC port
	// at. Empty when the node was not given one.
	ClientAddr string
	// Capabilities overrides what this node advertises; nil advertises
	// LocalCapabilities(). For tests.
	Capabilities []string
	// EventLifecycle requests one-way lifecycle activation once every assigned
	// replica and Raft voter supports the protocol.
	EventLifecycle bool
	// RaftAddr is the Raft transport listen address.
	RaftAddr string
	// RaftDir is the on-disk directory for Raft logs and snapshots.
	RaftDir string
	// SeedNodes are seed addresses used to join an existing cluster.
	SeedNodes []string
	// VirtualNodes is the number of virtual nodes per physical node on the hash ring.
	VirtualNodes int
	// HeartbeatInterval is how often membership heartbeats are sent.
	HeartbeatInterval time.Duration
	// FailureTimeout is how long without heartbeats before failure detection escalates.
	FailureTimeout time.Duration
	// SuspectTimeout is how long a node remains suspect before being marked dead.
	SuspectTimeout time.Duration
	// PartitionCount is the total number of partitions in the cluster.
	PartitionCount int
	// ReplicationFactor is the desired number of replicas per partition.
	ReplicationFactor int
	// MinInSyncReplicas is how many replicas, leader included, acknowledge a
	// write. It decides how many replicas an election must hear from.
	MinInSyncReplicas int
	// SnapshotCatchupThreshold is the lag, in events, from which a follower
	// copies its leader's log instead of replaying it; 0 never does.
	SnapshotCatchupThreshold int64
	// ExpectedNodes is how many nodes a new cluster starts with; partitions
	// that never had a leader are assigned as soon as that many are alive.
	// Zero means unknown.
	ExpectedNodes int
	// FormationWait is how long membership must be unchanged before first
	// leaders are assigned when ExpectedNodes is zero or not reached. Zero
	// assigns at once.
	FormationWait time.Duration
	// UseMemberlist enables HashiCorp Memberlist (SWIM) instead of custom TCP gossip.
	UseMemberlist bool
	// ServerTLS and ClientTLS put the membership and Raft ports behind mutual
	// TLS: the first is what this node listens with, the second what it dials
	// other nodes with. Both or neither.
	ServerTLS *tls.Config
	ClientTLS *tls.Config
	// ClientTLSNow, when set, gives the configuration to dial with at this
	// moment, and is asked at every dial in place of ClientTLS: the CA a node
	// verifies the others against can be replaced while it runs.
	ClientTLSNow func() *tls.Config
	// Bootstrap names this node as the one that creates the cluster, which it
	// does only when it has no state and no other seed belongs to a cluster.
	Bootstrap bool
	// Rack is this node's rack topology label.
	Rack string
	// Zone is this node's availability-zone topology label.
	Zone string
	// Region is this node's geographic region topology label.
	Region string
}

// ClusterConfig is the full internal cluster configuration used by membership,
// Raft, and the router.
type ClusterConfig struct {
	// ClusterID is the logical cluster identifier.
	ClusterID string `json:"cluster_id"`
	// NodeID is this node's unique identifier.
	NodeID string `json:"node_id"`
	// BindAddr is the local address membership binds to for gossip.
	BindAddr string `json:"bind_addr"`
	// AdvertiseAddr is the address advertised to peers for membership.
	AdvertiseAddr string `json:"advertise_addr"`
	// GRPCAddr is the cluster gRPC address for this node (replication, Raft).
	GRPCAddr string `json:"grpc_addr"`
	// ClientAddr is the address clients reach this node's public gRPC port at.
	ClientAddr string `json:"client_addr"`
	// Capabilities are what this node advertises to the others.
	Capabilities []string `json:"capabilities"`
	// HTTPAddr is the HTTP address for health and admin endpoints.
	HTTPAddr string `json:"http_addr"`
	// RaftAddr is the Raft transport address for this node.
	RaftAddr string `json:"raft_addr"`
	// RaftDataDir is where Raft stores durable log and snapshot data.
	RaftDataDir string `json:"raft_data_dir"`
	// SeedNodes are seed addresses used to join an existing cluster.
	SeedNodes []string `json:"seed_nodes"`
	// HeartbeatInterval is the membership heartbeat interval.
	HeartbeatInterval time.Duration `json:"heartbeat_interval"`
	// ElectionTimeout is the Raft election timeout.
	ElectionTimeout time.Duration `json:"election_timeout"`
	// FailureTimeout is the membership failure-detection timeout.
	FailureTimeout time.Duration `json:"failure_timeout"`
	// SuspectTimeout is how long a node stays suspect before being marked dead.
	SuspectTimeout time.Duration `json:"suspect_timeout"`
	// ReplicationFactor is the desired replica count per partition.
	ReplicationFactor int `json:"replication_factor"`
	// MinInSyncReplicas is how many replicas, leader included, acknowledge a write.
	MinInSyncReplicas int `json:"min_in_sync_replicas"`
	// SnapshotCatchupThreshold is the lag, in events, from which a follower
	// copies its leader's log instead of replaying it (see
	// catchUpFromSnapshots); 0 never does.
	SnapshotCatchupThreshold int64 `json:"snapshot_catchup_threshold"`
	// ExpectedNodes and FormationWait decide when a new cluster assigns its
	// first partition leaders; see Config.
	ExpectedNodes int           `json:"expected_nodes"`
	FormationWait time.Duration `json:"formation_wait"`
	// NumPartitions is the total number of partitions.
	NumPartitions int `json:"num_partitions"`
	// VirtualNodes is the hash-ring virtual-node count per physical node.
	VirtualNodes int `json:"virtual_nodes"`
	// UseMemberlist enables HashiCorp Memberlist for membership.
	UseMemberlist bool `json:"use_memberlist"`
	// ServerTLS and ClientTLS put the membership and Raft ports behind mutual
	// TLS; see Config.
	ServerTLS    *tls.Config        `json:"-"`
	ClientTLS    *tls.Config        `json:"-"`
	ClientTLSNow func() *tls.Config `json:"-"`
	// Bootstrap names this node as the one that creates the cluster; see Config.
	Bootstrap bool `json:"bootstrap"`
	// Rack is this node's rack topology label.
	Rack string `json:"rack,omitempty"`
	// Zone is this node's availability-zone topology label.
	Zone string `json:"zone,omitempty"`
	// Region is this node's geographic region topology label.
	Region string `json:"region,omitempty"`
}

// DefaultClusterConfig returns a ClusterConfig populated with production-oriented defaults.
func DefaultClusterConfig() *ClusterConfig {
	return &ClusterConfig{
		ClusterID:         "cronos-cluster",
		HeartbeatInterval: 1 * time.Second,
		ElectionTimeout:   5 * time.Second,
		FailureTimeout:    5 * time.Second,
		SuspectTimeout:    3 * time.Second,
		ReplicationFactor: 3,
		NumPartitions:     16,
		VirtualNodes:      150,
	}
}
