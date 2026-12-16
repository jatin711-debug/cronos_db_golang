package cluster

import (
	"crypto/sha256"
	"encoding/binary"
	"sort"
	"strconv"
	"sync"

	"github.com/jatin711-debug/cronos_db_golang/pkg/utils"
)

// HashRing implements consistent hashing with virtual nodes and optional
// topology-aware replica placement (prefer different racks when possible).
type HashRing struct {
	mu           sync.RWMutex
	ring         []uint64                // Sorted hash positions
	nodeMap      map[uint64]string       // Hash position -> node ID
	nodes        map[string]int          // Node ID -> virtual node count
	virtualNodes int                     // Default virtual nodes per physical node
	replicas     int                     // Replication factor
	topology     map[string]NodeTopology // node ID -> rack/zone/region
}

// NodeTopology holds topology labels for a node used by rack-aware placement.
type NodeTopology struct {
	// Rack is the rack label; GetNodes prefers distinct racks when enough nodes exist.
	Rack string
	// Zone is the availability-zone label.
	Zone string
	// Region is the geographic region label.
	Region string
}

// NewHashRing creates a consistent hash ring with the given virtual-node count
// and replication factor. Non-positive values fall back to defaults (150 VNs, RF=3).
func NewHashRing(virtualNodes, replicas int) *HashRing {
	if virtualNodes <= 0 {
		virtualNodes = 150 // Good default for balance
	}
	if replicas <= 0 {
		replicas = 3
	}

	return &HashRing{
		ring:         make([]uint64, 0),
		nodeMap:      make(map[uint64]string),
		nodes:        make(map[string]int),
		virtualNodes: virtualNodes,
		replicas:     replicas,
		topology:     make(map[string]NodeTopology),
	}
}

// SetNodeTopology sets topology labels for a node.
func (h *HashRing) SetNodeTopology(nodeID string, topo NodeTopology) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.topology[nodeID] = topo
}

// AddNode adds a physical node to the ring using the default virtual-node weight.
func (h *HashRing) AddNode(nodeID string) {
	h.AddNodeWithWeight(nodeID, h.virtualNodes)
}

// AddNodeWithWeight adds a physical node with a specific number of virtual nodes
// (higher weight claims a larger portion of the key space).
func (h *HashRing) AddNodeWithWeight(nodeID string, weight int) {
	h.mu.Lock()
	defer h.mu.Unlock()

	if _, exists := h.nodes[nodeID]; exists {
		return // Already exists
	}

	h.nodes[nodeID] = weight

	// Add virtual nodes — use strconv instead of fmt.Sprintf to avoid allocation
	for i := 0; i < weight; i++ {
		key := nodeID + "-" + strconv.Itoa(i)
		hash := h.hash(key)
		h.ring = append(h.ring, hash)
		h.nodeMap[hash] = nodeID
	}

	// Sort the ring
	sort.Slice(h.ring, func(i, j int) bool {
		return h.ring[i] < h.ring[j]
	})
}

// RemoveNode removes a physical node and all of its virtual nodes from the ring.
func (h *HashRing) RemoveNode(nodeID string) {
	h.mu.Lock()
	defer h.mu.Unlock()

	weight, exists := h.nodes[nodeID]
	if !exists {
		return
	}

	delete(h.nodes, nodeID)

	// Remove virtual nodes
	for i := 0; i < weight; i++ {
		key := nodeID + "-" + strconv.Itoa(i)
		hash := h.hash(key)
		delete(h.nodeMap, hash)
	}

	// Rebuild ring without removed node's hashes
	newRing := make([]uint64, 0, len(h.ring)-weight)
	for _, hash := range h.ring {
		if _, exists := h.nodeMap[hash]; exists {
			newRing = append(newRing, hash)
		}
	}
	h.ring = newRing
}

// GetNode returns the primary node responsible for key under consistent hashing.
func (h *HashRing) GetNode(key string) string {
	h.mu.RLock()
	defer h.mu.RUnlock()

	if len(h.ring) == 0 {
		return ""
	}

	hash := h.hash(key)
	idx := h.search(hash)
	return h.nodeMap[h.ring[idx]]
}

// GetNodes returns up to n distinct nodes responsible for key (primary plus replicas).
func (h *HashRing) GetNodes(key string, n int) []string {
	h.mu.RLock()
	defer h.mu.RUnlock()

	return h.getNodesLocked(key, n)
}

// getNodesLocked returns n nodes for a key (caller must hold at least RLock)
func (h *HashRing) getNodesLocked(key string, n int) []string {
	if len(h.ring) == 0 {
		return nil
	}

	if n > len(h.nodes) {
		n = len(h.nodes)
	}

	hash := h.hash(key)
	idx := h.search(hash)

	// Collect unique nodes using slice scan instead of map.
	// For typical replication factors (n=3), linear scan is ~20x faster
	// than map allocation + lookup.
	nodes := make([]string, 0, n)
	fallback := make([]string, 0, n)
	usedRacks := make(map[string]struct{})

	contains := func(list []string, target string) bool {
		for _, existing := range list {
			if existing == target {
				return true
			}
		}
		return false
	}

	for i := 0; i < len(h.ring) && len(nodes) < n; i++ {
		nodeIdx := (idx + i) % len(h.ring)
		nodeID := h.nodeMap[h.ring[nodeIdx]]
		if contains(nodes, nodeID) {
			continue
		}

		// Topology-aware placement: prefer distinct racks first, and keep
		// skipped same-rack nodes in ring order as fallback so we never drop
		// replicas when len(distinctRacks) < n.
		if topo, ok := h.topology[nodeID]; ok && topo.Rack != "" {
			if _, used := usedRacks[topo.Rack]; used {
				if !contains(fallback, nodeID) {
					fallback = append(fallback, nodeID)
				}
				continue
			}
			usedRacks[topo.Rack] = struct{}{}
		}

		nodes = append(nodes, nodeID)
	}

	for _, nodeID := range fallback {
		if len(nodes) >= n {
			break
		}
		nodes = append(nodes, nodeID)
	}

	return nodes
}

// GetPartitionNode returns the primary (leader) node for a partition ID.
func (h *HashRing) GetPartitionNode(partitionID int32) string {
	return h.GetNode("partition-" + strconv.FormatInt(int64(partitionID), 10))
}

// GetPartitionNodes returns the leader and replica nodes for a partition ID.
func (h *HashRing) GetPartitionNodes(partitionID int32) []string {
	return h.GetNodes("partition-"+strconv.FormatInt(int64(partitionID), 10), h.replicas)
}

// getPartitionNodesLocked returns nodes for a partition (caller must hold RLock).
// This is the lock-free internal version to prevent recursive RLock deadlock.
func (h *HashRing) getPartitionNodesLocked(partitionID int32) []string {
	return h.getNodesLocked("partition-"+strconv.FormatInt(int64(partitionID), 10), h.replicas)
}

// GetTopicPartition returns the partition ID for a topic name within numPartitions.
func (h *HashRing) GetTopicPartition(topic string, numPartitions int) int32 {
	return utils.HashToPartitionID(topic, numPartitions)
}

// GetKeyPartition returns the partition ID for a message key within numPartitions.
func (h *HashRing) GetKeyPartition(key string, numPartitions int) int32 {
	return utils.HashToPartitionID(key, numPartitions)
}

// search finds the index of the first node with hash >= target
func (h *HashRing) search(hash uint64) int {
	idx := sort.Search(len(h.ring), func(i int) bool {
		return h.ring[i] >= hash
	})

	// Wrap around
	if idx >= len(h.ring) {
		idx = 0
	}

	return idx
}

// hash computes hash of a key using SHA-256 for uniform distribution
func (h *HashRing) hash(key string) uint64 {
	has := sha256.Sum256([]byte(key))
	return binary.BigEndian.Uint64(has[:8])
}

// Size returns the number of physical nodes currently on the ring.
func (h *HashRing) Size() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.nodes)
}

// Nodes returns all physical node IDs currently on the ring.
func (h *HashRing) Nodes() []string {
	h.mu.RLock()
	defer h.mu.RUnlock()

	nodes := make([]string, 0, len(h.nodes))
	for nodeID := range h.nodes {
		nodes = append(nodes, nodeID)
	}
	return nodes
}

// GetNodePartitions returns all partitions assigned to a node.
// FIX: Previously called GetPartitionNodes() which re-acquired RLock,
// causing deadlock since Go's sync.RWMutex is not reentrant.
// Now uses getPartitionNodesLocked() which skips locking.
func (h *HashRing) GetNodePartitions(nodeID string, numPartitions int) []int32 {
	h.mu.RLock()
	defer h.mu.RUnlock()

	partitions := make([]int32, 0)
	for i := 0; i < numPartitions; i++ {
		nodes := h.getPartitionNodesLocked(int32(i))
		for _, n := range nodes {
			if n == nodeID {
				partitions = append(partitions, int32(i))
				break
			}
		}
	}
	return partitions
}

// GetPartitionAssignments returns partition assignments for all nodes.
// FIX: Same recursive RLock deadlock as GetNodePartitions.
func (h *HashRing) GetPartitionAssignments(numPartitions int) map[int32][]string {
	h.mu.RLock()
	defer h.mu.RUnlock()

	assignments := make(map[int32][]string)
	for i := 0; i < numPartitions; i++ {
		assignments[int32(i)] = h.getPartitionNodesLocked(int32(i))
	}
	return assignments
}

// Rebalance compares oldAssignments to the current ring and returns the
// PartitionMove set needed when a node joins or leaves.
func (h *HashRing) Rebalance(oldAssignments map[int32][]string, numPartitions int) []PartitionMove {
	newAssignments := h.GetPartitionAssignments(numPartitions)

	moves := make([]PartitionMove, 0)
	for partitionID, newNodes := range newAssignments {
		oldNodes, exists := oldAssignments[partitionID]
		if !exists {
			// New partition
			for i, nodeID := range newNodes {
				moves = append(moves, PartitionMove{
					PartitionID: partitionID,
					FromNode:    "",
					ToNode:      nodeID,
					IsLeader:    i == 0,
				})
			}
			continue
		}

		// Check for changes in leader
		if len(oldNodes) > 0 && len(newNodes) > 0 && oldNodes[0] != newNodes[0] {
			moves = append(moves, PartitionMove{
				PartitionID: partitionID,
				FromNode:    oldNodes[0],
				ToNode:      newNodes[0],
				IsLeader:    true,
			})
		}

		// Check for replica changes
		oldSet := make(map[string]bool)
		for _, n := range oldNodes {
			oldSet[n] = true
		}

		for i, newNode := range newNodes {
			if !oldSet[newNode] {
				// New replica
				moves = append(moves, PartitionMove{
					PartitionID: partitionID,
					FromNode:    "",
					ToNode:      newNode,
					IsLeader:    i == 0,
				})
			}
		}
	}

	return moves
}

// PartitionMove represents a single partition ownership change during rebalancing.
type PartitionMove struct {
	// PartitionID is the partition being moved.
	PartitionID int32
	// FromNode is the previous owner node ID, or empty for a new assignment.
	FromNode string
	// ToNode is the destination node ID receiving the partition role.
	ToNode string
	// IsLeader is true when this move transfers leadership rather than only a replica role.
	IsLeader bool
}
