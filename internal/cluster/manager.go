package cluster

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"sync"
	"sync/atomic"
	"time"
)

// Manager is the main cluster coordinator: membership, partition routing, Raft
// metadata consensus, leadership reconciliation, and failover.
type Manager struct {
	mu                sync.RWMutex
	config            *ClusterConfig
	membership        MembershipService
	router            *Router
	raft              *RaftNode
	partitionAccessor PartitionAccessor
	// assignments is the committed partition metadata (Raft); positions reads
	// replica log positions. Either may be nil.
	assignments assignmentStore
	positions   ReplicaPositioner
	// metadata says whether the committed assignments may be acted on yet
	// (see RaftNode.MetadataCurrent); nil means always.
	metadata           metadataProgress
	lifecycleRequested bool
	// onSchemaChange is told of committed schema changes (schemas.go).
	onSchemaChange func([]TopicSchemas)
	// reconcileCh wakes the background loop when an assignment is committed.
	reconcileCh chan struct{}
	// syncCh coalesces rebalance-triggered Raft metadata sync requests so
	// Router.watchMembershipEvents never blocks on slow Raft/RPC calls.
	syncCh chan struct{}
	// votersCh has the Raft leader compare the voters with the members now
	// (kickVoters). votersMu is held while a node is made a voter or removed
	// from the cluster. voterProblems is why a member is not a voter yet, by
	// node ID, as last logged; only voterTasks uses it.
	votersCh      chan struct{}
	votersMu      sync.Mutex
	voterProblems map[string]string
	// leadershipMu serializes the Raft leader's decisions about assignments.
	// They are triggered from a ticker and from membership callbacks, and each
	// decision must see the result of the one before it.
	leadershipMu sync.Mutex
	// membershipChangedAt is when a node last joined or left (Unix
	// nanoseconds), or 0 if membership has not been observed.
	membershipChangedAt atomic.Int64
	// transferRetryAt delays restarting an abandoned handoff; pulling marks
	// partitions this node is copying, for a handoff or to catch up (see
	// catchUpFromSnapshots), and snapshotAt when a catch-up copy last began.
	// All are guarded by mu.
	transferRetryAt map[int32]time.Time
	snapshotAt      map[int32]time.Time
	// metadataMarks is, for a node that a handoff waits for because it was
	// behind with the cluster metadata, what it has to have applied (see
	// targetHearsMetadata). metadataWaitLogged is when that was last logged.
	// Guarded by leadershipMu.
	metadataMarks      map[string]int64
	metadataWaitLogged map[string]time.Time
	// idsWaits holds the replicas that a handoff or the release of former replicas
	// waits for, until they have recorded the message IDs (see knowsIDs). Guarded
	// by leadershipMu.
	idsWaits map[replicaKey]idsWait
	// progressWaitLogged is when a handoff of the partition last said that it
	// waits for its target to hold the consumer progress. Guarded by mu.
	progressWaitLogged map[int32]time.Time
	// snapshotChecking is set while catchUpFromSnapshots runs.
	snapshotChecking atomic.Bool
	// refusedPlacement is, per partition, the nodes the ring last wanted to
	// place it on that do not advertise what it requires, so that the
	// refusal is logged when it changes and not every round. Guarded by
	// leadershipMu.
	refusedPlacement map[int32]string
	// retireMarks is, per partition with retiring replicas, what its leader
	// held once it had stopped replicating to them (see releaseRetired).
	// Guarded by leadershipMu.
	retireMarks map[int32]retireMark
	pulling     map[int32]bool
	// inSyncSeen is how many replicas were last seen in sync for each
	// partition this node leads. Only updateReplicaOffsets uses it.
	inSyncSeen map[int32]int
	// takenUp is, per partition this process has taken the leadership of,
	// the epoch it did so at; heldBack is, per partition whose committed
	// leadership it has not taken up, what it last logged about that, so
	// that it is logged once. See mayTakeUp. Both are guarded by takeUpMu.
	takeUpMu sync.Mutex
	takenUp  map[int32]int64
	heldBack map[int32]string

	starting bool
	started  bool
	stopped  bool
	stopCh   chan struct{}
	stopOnce sync.Once
	bgWG     sync.WaitGroup
	ctx      context.Context
	cancel   context.CancelFunc

	// alive is the last reading of who is alive that seesEnoughReplicas took.
	alive atomic.Pointer[aliveView]
	// steppingDown is set once this node is being stopped; see StepDown.
	steppingDown atomic.Bool
	// nodeLeft is set when a node has said that it leaves, or was found to be
	// gone, until the Raft leader has looked at what that node led.
	nodeLeft atomic.Bool
}

// NewManager creates a cluster Manager from the simplified startup Config.
// Membership, router, and Raft are initialized later in Start.
func NewManager(cfg *Config) *Manager {
	// Convert simple config to internal config
	config := &ClusterConfig{
		ClusterID:                "cronos-cluster",
		NodeID:                   cfg.NodeID,
		BindAddr:                 cfg.GossipAddr,
		AdvertiseAddr:            cfg.GossipAddr,
		GRPCAddr:                 cfg.GRPCAddr,
		ClientAddr:               cfg.ClientAddr,
		Capabilities:             normalizeCapabilities(cfg.Capabilities),
		RaftAddr:                 cfg.RaftAddr,
		RaftDataDir:              cfg.RaftDir,
		SeedNodes:                cfg.SeedNodes,
		HeartbeatInterval:        cfg.HeartbeatInterval,
		ElectionTimeout:          cfg.HeartbeatInterval * 5,
		FailureTimeout:           cfg.FailureTimeout,
		SuspectTimeout:           cfg.SuspectTimeout,
		ReplicationFactor:        cfg.ReplicationFactor,
		MinInSyncReplicas:        cfg.MinInSyncReplicas,
		SnapshotCatchupThreshold: cfg.SnapshotCatchupThreshold,
		ExpectedNodes:            cfg.ExpectedNodes,
		FormationWait:            cfg.FormationWait,
		NumPartitions:            cfg.PartitionCount,
		VirtualNodes:             cfg.VirtualNodes,
		ServerTLS:                cfg.ServerTLS,
		ClientTLS:                cfg.ClientTLS,
		ClientTLSNow:             cfg.ClientTLSNow,
		Bootstrap:                cfg.Bootstrap,
		UseMemberlist:            cfg.UseMemberlist,
		Rack:                     cfg.Rack,
		Zone:                     cfg.Zone,
		Region:                   cfg.Region,
	}

	if config.Capabilities == nil {
		config.Capabilities = LocalCapabilities()
	}
	if config.HeartbeatInterval == 0 {
		config.HeartbeatInterval = 1 * time.Second
	}
	if config.ElectionTimeout == 0 {
		config.ElectionTimeout = 5 * time.Second
	}
	if config.FailureTimeout == 0 {
		config.FailureTimeout = 5 * time.Second
	}
	if config.SuspectTimeout == 0 {
		config.SuspectTimeout = 3 * time.Second
	}
	if config.NumPartitions == 0 {
		config.NumPartitions = 16
	}
	if config.ReplicationFactor == 0 {
		config.ReplicationFactor = 1
	}
	if config.VirtualNodes == 0 {
		config.VirtualNodes = 150
	}

	ctx, cancel := context.WithCancel(context.Background())

	return &Manager{
		lifecycleRequested: cfg.EventLifecycle,
		config:             config,
		stopCh:             make(chan struct{}),
		reconcileCh:        make(chan struct{}, 1),
		syncCh:             make(chan struct{}, 1),
		votersCh:           make(chan struct{}, 1),
		ctx:                ctx,
		cancel:             cancel,
	}
}

// Start initializes Raft (optional), membership, and the partition router, then
// begins background leader tasks. It is not safe to call more than once.
func (m *Manager) Start() error {
	m.mu.Lock()
	if m.started || m.starting {
		m.mu.Unlock()
		return fmt.Errorf("already started")
	}
	if m.stopped {
		m.mu.Unlock()
		return fmt.Errorf("cluster manager stopped")
	}
	m.starting = true
	m.mu.Unlock()

	var (
		raftNode   *RaftNode
		membership MembershipService
		rt         *Router
	)
	cleanupOnError := func() {
		if rt != nil {
			rt.Stop()
		}
		if membership != nil {
			membership.Stop()
		}
		if raftNode != nil {
			_ = raftNode.Shutdown()
		}
		m.mu.Lock()
		m.starting = false
		if m.raft == raftNode {
			m.raft = nil
			m.assignments = nil
			m.metadata = nil
		}
		if m.membership == membership {
			m.membership = nil
		}
		if m.router == rt {
			m.router = nil
		}
		m.mu.Unlock()
	}

	log.Printf("[CLUSTER] Starting cluster manager for node %s", m.config.NodeID)
	if err := checkTransportTLS(m.config); err != nil {
		cleanupOnError()
		return err
	}

	// Initialize Raft FIRST (if enabled) - needed before membership starts.
	// Release m.mu across blocking createsCluster/WaitForLeader calls so Stop()
	// can cancel m.ctx and shut down cleanly without deadlocking.
	if m.config.RaftAddr != "" {
		rn, err := NewRaftNode(m.config)
		if err != nil {
			cleanupOnError()
			return fmt.Errorf("initialize required Raft authority: %w", err)
		}
		raftNode = rn
		m.mu.Lock()
		if m.stopped {
			m.mu.Unlock()
			cleanupOnError()
			return context.Canceled
		}
		m.raft = rn
		m.assignments = rn
		m.metadata = rn
		onSchemaChange := m.onSchemaChange
		m.mu.Unlock()

		// The schemas the node restored at its start are reported now, and
		// the changes applied from here on as they come.
		if onSchemaChange != nil {
			rn.SetOnSchemaChange(onSchemaChange)
		}

		// React to committed assignments as they are applied instead of
		// waiting for the next tick: a deposed leader steps down and a newly
		// named one takes over within moments of the commit.
		rn.SetOnPartitionChange(m.kickReconcile)
		// A node that is removed is forgotten by every node, not only by
		// the one that was asked to remove it.
		rn.SetOnNodeRemoved(m.forgetNode)

		// Create the cluster only if there is none; see bootstrap.go.
		create, err := m.createsCluster(rn.HasState())
		if err != nil {
			cleanupOnError()
			return err
		}
		if create {
			log.Printf("[CLUSTER] Bootstrapping new Raft cluster")
			if err := rn.Bootstrap(); err != nil {
				cleanupOnError()
				return fmt.Errorf("bootstrap Raft: %w", err)
			}

			// Wait for leader election (cancelable by Stop()).
			if err := rn.WaitForLeaderContext(m.ctx, 30*time.Second); err != nil {
				cleanupOnError()
				return fmt.Errorf("wait for Raft authority: %w", err)
			}
		} else if rn.HasState() {
			log.Printf("[CLUSTER] Continuing in the cluster this node has on disk")
		} else {
			log.Printf("[CLUSTER] Will join existing Raft cluster via membership")
		}
	}

	// Create membership (custom TCP or HashiCorp Memberlist)
	var err error
	if m.config.UseMemberlist {
		membership, err = NewMemberlistMembership(m.config)
		if err != nil {
			cleanupOnError()
			return fmt.Errorf("create memberlist membership: %w", err)
		}
		log.Printf("[CLUSTER] Using HashiCorp Memberlist (SWIM) for cluster membership")
	} else {
		membership, err = NewMembership(m.config)
		if err != nil {
			cleanupOnError()
			return fmt.Errorf("create membership: %w", err)
		}
		log.Printf("[CLUSTER] Using custom TCP gossip for cluster membership")
	}
	m.mu.Lock()
	if m.stopped {
		m.mu.Unlock()
		cleanupOnError()
		return context.Canceled
	}
	m.membership = membership
	pa := m.partitionAccessor
	m.mu.Unlock()

	if asked, ok := membership.(interface{ SetClusterFormed(func() bool) }); ok && raftNode != nil {
		// What this node answers when another asks whether a cluster exists.
		asked.SetClusterFormed(raftNode.HasState)
	}

	// Set up membership callbacks to handle Raft cluster changes
	m.noteMembershipChange()
	membership.OnJoin(func(node *Node) {
		m.noteMembershipChange()
		// If this node is the Raft leader, the new one becomes a voter now
		// rather than at the next check; see voters.go.
		m.kickVoters()
	})

	// A node leaves when it is stopped (StepDown), which it tells the others,
	// or when it is removed (RemoveNode), which has taken it out of Raft by
	// then. What it led needs another leader now, not at the next check.
	membership.OnLeave(func(node *Node) {
		m.noteMembershipChange()
		m.nodeLeft.Store(true)
		select {
		case m.syncCh <- struct{}{}:
		default:
		}
	})

	// Start membership (without holding m.mu so synchronous OnJoin callbacks
	// in Memberlist cannot self-deadlock on m.mu).
	if err := membership.Start(m.ctx); err != nil {
		cleanupOnError()
		return fmt.Errorf("start membership: %w", err)
	}

	// Create router
	rt = NewRouter(membership, m.config.NumPartitions, m.config.ReplicationFactor, m.config.VirtualNodes, pa)
	// Routing and metadata report the committed leader, not the ring's wish.
	rt.SetCommittedSource(m.committed)
	rt.SetCopyClaim(m.claimCopy)
	// Signal background syncCh non-blockingly so watchMembershipEvents never
	// stalls behind slow Raft/RPC calls.
	rt.SetOnRebalance(func() {
		// The ring changes when a node is suspected, among others. Another
		// node has to lead what it led, as when a node says that it leaves.
		m.nodeLeft.Store(true)
		select {
		case m.syncCh <- struct{}{}:
		default:
		}
		m.kickReconcile()
	})

	m.mu.Lock()
	if m.stopped {
		m.mu.Unlock()
		cleanupOnError()
		return context.Canceled
	}
	m.router = rt
	m.starting = false
	m.started = true
	m.bgWG.Add(1)
	if raftNode != nil {
		m.bgWG.Add(1)
	}
	m.mu.Unlock()

	rt.Start()

	// Start background tasks
	go func() {
		defer m.bgWG.Done()
		m.leaderTasks()
	}()
	if raftNode != nil {
		go func() {
			defer m.bgWG.Done()
			m.voterTasks(raftNode)
		}()
	}

	log.Printf("[CLUSTER] Cluster manager started")

	return nil
}

// Stop shuts down Raft, membership, router, and background tasks. Safe if already stopped
// or called while Start() is waiting to bootstrap.
func (m *Manager) Stop() error {
	// Cancel context unconditionally before acquiring m.mu so any in-progress
	// Start() blocked in createsCluster or WaitForLeaderContext unblocks immediately.
	m.cancel()
	m.stopOnce.Do(func() {
		if m.stopCh != nil {
			close(m.stopCh)
		}
	})

	m.mu.Lock()
	wasStarted := m.started
	m.started = false
	m.stopped = true
	rt := m.router
	mem := m.membership
	rn := m.raft
	m.mu.Unlock()

	// Wait for background goroutines before shutting down Raft/membership.
	m.bgWG.Wait()

	if rt != nil {
		rt.Stop()
	}
	if mem != nil {
		mem.Stop()
	}
	if rn != nil {
		if err := rn.Shutdown(); err != nil {
			log.Printf("[CLUSTER] Error shutting down Raft: %v", err)
		}
	}

	if wasStarted {
		log.Printf("[CLUSTER] Cluster manager stopped")
	}

	return nil
}

// GetPartitionNode returns the node that owns the given partition.
func (m *Manager) GetPartitionNode(partitionID int32) *Node {
	m.mu.RLock()
	rt := m.router
	mem := m.membership
	m.mu.RUnlock()

	if rt == nil || mem == nil {
		return nil
	}

	info, err := rt.GetPartitionInfo(partitionID)
	if err != nil || info == nil {
		return nil
	}

	// Find node with matching ID
	for _, node := range mem.GetNodes() {
		if node.ID == info.LeaderID {
			return node
		}
	}

	return nil
}

// leaderTasks runs the background reconciliation. Every node follows the
// committed assignment; the Raft leader additionally maintains it.
func (m *Manager) leaderTasks() {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	// Handoffs refuse publishes while they run, so they are driven on a
	// shorter tick than the rest.
	fast := time.NewTicker(500 * time.Millisecond)
	defer fast.Stop()
	current := false // whether the metadata was current at the last fast tick
	ticks := 0       // of the slow ticker

	for {
		select {
		case <-m.ctx.Done():
			return
		case <-m.stopCh:
			return
		case <-m.reconcileCh:
			m.reconcileLocalLeadership()
		case <-m.syncCh:
			if m.IsLeader() {
				m.replaceDepartedLeaders()
				m.syncClusterState()
			}
		case <-fast.C:
			// Nothing is done on the committed assignments until they are
			// current; the moment they are, this node takes up what they say.
			wasCurrent := current
			if current = m.metadataCurrent(); current && !wasCurrent {
				m.reconcileLocalLeadership()
				// A node that was away is the most likely to be far behind,
				// and is better asked now, before its leaders begin to
				// replay what it lacks, than at the next periodic check.
				m.checkSnapshotsInBackground()
			}
			if m.IsLeader() {
				m.replaceDepartedLeaders()
				m.syncClusterState()
				m.advanceTransfers()
			}
		case <-ticker.C:
			// Every node reconciles the partitions it leads so streaming
			// replication is established on initial cluster formation, not only
			// after a failover.
			m.reconcileLocalLeadership()
			m.updateReplicaOffsets()
			if ticks++; ticks%snapshotCheckTicks == 0 {
				m.checkSnapshotsInBackground()
			}
			if m.IsLeader() {
				m.performLeaderTasks()
			}
		}
	}
}

// metadataProgress says whether the committed cluster metadata may be acted
// on; RaftNode implements it.
type metadataProgress interface {
	MetadataCurrent() bool
	// MetadataIndex is the index of the last change this node has applied.
	MetadataIndex() uint64
}

// metadataCurrent reports whether this node's copy of the committed
// assignments is current enough to act on (see RaftNode.MetadataCurrent).
// Until it is, the node neither takes up nor gives up partitions, and as the
// Raft leader makes no decision about them.
func (m *Manager) metadataCurrent() bool {
	m.mu.RLock()
	metadata := m.metadata
	m.mu.RUnlock()
	return metadata == nil || metadata.MetadataCurrent()
}

// MetadataIndex is how far this node has applied the committed cluster
// metadata, as it tells the other nodes: the index of the last change, -1 while
// it has not caught up since it started, and 0 without any.
func (m *Manager) MetadataIndex() int64 {
	m.mu.RLock()
	metadata := m.metadata
	m.mu.RUnlock()
	switch {
	case metadata == nil:
		return 0
	case !metadata.MetadataCurrent():
		return -1
	default:
		return int64(metadata.MetadataIndex())
	}
}

// performLeaderTasks performs leader-only tasks
func (m *Manager) performLeaderTasks() {
	if !m.metadataCurrent() {
		return
	}
	m.enableTermStartRequirements()
	m.enableLifecycleRequirements()
	// Elect a leader for partitions whose leader is dead
	m.checkPartitionHealth()
	// and for those whose leader came back without its log
	m.replaceLeadersThatDoNotLead()

	// Update cluster state in Raft
	m.syncClusterState()
}

// replaceDepartedLeaders elects other leaders for the partitions of a node
// that has said it leaves or was found to be gone, once for each time one does.
func (m *Manager) replaceDepartedLeaders() {
	if !m.nodeLeft.Load() || !m.metadataCurrent() {
		return
	}
	m.nodeLeft.Store(false)
	m.checkPartitionHealth()
}

// updateReplicaOffsets puts the offsets and the in-sync replicas of the
// partitions this node leads into its router, and logs when the number of
// replicas in sync with one of them changes while it is below the
// replication factor, or reaches it again. Every node does this for the
// partitions it leads: which followers keep up is known to the leader alone,
// and the cluster state does not record it.
func (m *Manager) updateReplicaOffsets() {
	m.mu.RLock()
	pa := m.partitionAccessor
	rt := m.router
	m.mu.RUnlock()
	if pa == nil || rt == nil {
		return
	}
	if m.inSyncSeen == nil {
		m.inSyncSeen = make(map[int32]int)
	}

	partitions := m.router.GetAllPartitions()
	for partitionID, info := range partitions {
		if info.LeaderID != m.config.NodeID {
			delete(m.inSyncSeen, partitionID)
			continue
		}
		offsets := m.partitionAccessor.GetPartitionReplicaOffsets(partitionID)
		if len(offsets) > 0 {
			m.router.UpdateReplicaOffsets(partitionID, offsets)
		}
		isr := m.partitionAccessor.GetPartitionInSyncReplicas(partitionID)
		if len(isr) > 0 {
			m.router.UpdatePartitionISR(partitionID, isr)
		}
		m.noteInSync(partitionID, max(len(isr), 1))
	}
}

// noteInSync logs a change in the number of replicas in sync with a
// partition this node leads, when the number is or was below the replication
// factor. The leader itself counts.
func (m *Manager) noteInSync(partitionID int32, inSync int) {
	want := m.config.ReplicationFactor
	before, seen := m.inSyncSeen[partitionID]
	m.inSyncSeen[partitionID] = inSync
	switch {
	case seen && before == inSync:
	case inSync < want:
		log.Printf("[CLUSTER] Partition %d under-replicated: %d of %d replicas in sync", partitionID, inSync, want)
	case seen && before < want:
		log.Printf("[CLUSTER] Partition %d has all %d replicas in sync again", partitionID, inSync)
	}
}

// partitionAssignmentChanged returns true if the leader or replica set has
// changed between the FSM and the router assignment.
func partitionAssignmentChanged(fsm, router *PartitionInfo) bool {
	if fsm == nil || router == nil {
		return fsm != router
	}
	if fsm.LeaderID != router.LeaderID {
		return true
	}
	if fsm.State != router.State {
		return true
	}
	if !stringSliceSetEqual(fsm.Replicas, router.Replicas) {
		return true
	}
	if !stringSliceSetEqual(fsm.ISR, router.ISR) {
		return true
	}
	return false
}

func stringSliceSetEqual(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	if len(a) == 0 {
		return true
	}
	seen := make(map[string]int, len(a))
	for _, s := range a {
		seen[s]++
	}
	for _, s := range b {
		if seen[s] == 0 {
			return false
		}
		seen[s]--
	}
	return true
}

// SetPartitionAccessor sets the partition accessor for state transfer operations
func (m *Manager) SetPartitionAccessor(accessor PartitionAccessor) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.partitionAccessor = accessor
	if positioner, ok := accessor.(ReplicaPositioner); ok {
		m.positions = positioner
	}
	if registrar, ok := accessor.(snapshotCatchUpRegistrar); ok && m.config.ReplicationFactor > 1 && m.config.SnapshotCatchupThreshold > 0 {
		registrar.SetSnapshotCatchUp(m.config.SnapshotCatchupThreshold, m.requestSnapshot)
	}
	// If router already exists, update it
	if m.router != nil {
		// Router is created in Start(), so this should be called before Start()
	}
}

// JoinCluster joins an existing cluster via the given leader address
// It contacts the leader to be added to the Raft cluster and initiates
// state transfer to sync partition data
func (m *Manager) JoinCluster(leaderAddr string) error {
	m.mu.RLock()
	if m.raft == nil {
		m.mu.RUnlock()
		return fmt.Errorf("raft not initialized")
	}
	if m.partitionAccessor == nil {
		m.mu.RUnlock()
		return fmt.Errorf("partition accessor not set - call SetPartitionAccessor first")
	}
	if m.router == nil || m.membership == nil {
		m.mu.RUnlock()
		return fmt.Errorf("cluster services not initialized")
	}
	partitionAccessor := m.partitionAccessor
	router := m.router
	membership := m.membership
	localNodeID := m.config.NodeID
	m.mu.RUnlock()

	log.Printf("[CLUSTER] Requesting to join cluster via %s", leaderAddr)

	// In a real implementation, this would use gRPC to contact the leader
	// and request to be added to the cluster. The leader would then:
	// 1. Add this node to Raft
	// 2. Initiate partition reassignment
	// 3. Start state transfer

	// Wait briefly for membership discovery so router assignments are not based
	// on a single-node view (which would incorrectly claim all partitions local).
	waitDeadline := time.Now().Add(3 * time.Second)
	for {
		if len(membership.GetAliveNodes()) > 1 || time.Now().After(waitDeadline) {
			break
		}
		timer := time.NewTimer(100 * time.Millisecond)
		select {
		case <-m.ctx.Done():
			timer.Stop()
			return m.ctx.Err()
		case <-timer.C:
		}
	}

	localPartitions := router.GetLocalPartitions()
	if len(localPartitions) == 0 {
		log.Printf("[CLUSTER] Join cluster complete, no local partitions assigned yet")
		return nil
	}

	synced := 0
	copyFrom := func(partitionID int32, leader *Node) bool {
		release, ok := m.claimCopy(partitionID, leader.ID)
		if !ok {
			return false
		}
		defer release()
		log.Printf("[CLUSTER] Syncing partition %d from leader %s", partitionID, leader.Address)
		if err := partitionAccessor.GetOrCreatePartition(partitionID); err != nil {
			log.Printf("[CLUSTER] Failed to create partition %d: %v", partitionID, err)
			return false
		}
		if err := partitionAccessor.SyncPartitionFromLeader(partitionID, leader.Address); err != nil {
			log.Printf("[CLUSTER] Failed to sync partition %d: %v", partitionID, err)
			return false
		}
		return true
	}
	for _, partitionID := range localPartitions {
		leader, err := router.GetPartitionLeader(partitionID)
		if err != nil {
			log.Printf("[CLUSTER] Cannot resolve leader for partition %d: %v", partitionID, err)
			continue
		}
		if leader == nil || leader.Address == "" {
			log.Printf("[CLUSTER] No leader address for partition %d", partitionID)
			continue
		}
		if leader.ID == localNodeID {
			continue // Nothing to sync from remote
		}
		if copyFrom(partitionID, leader) {
			synced++
		}
	}

	log.Printf("[CLUSTER] Join cluster complete, synced %d/%d local partitions", synced, len(localPartitions))
	return nil
}

// claimCopy reserves the copy of a partition's whole log from its leader for
// the caller, a node that joins or that the ring has just given the partition,
// if there is to be one (see copiesAtJoin) and no other copy of the partition
// is under way. The copy counts as under way until release is called.
//
// A change of the ring used to have the node copy the partition whatever it
// held. When a node fails, the ring often names one of the partition's other
// replicas first. That replica holds the log already, and downloaded all of
// it from the new leader, turning the leader's appends away meanwhile: of the
// two replicas left, one, so that no publish was acknowledged until it had
// finished.
func (m *Manager) claimCopy(partitionID int32, leaderID string) (release func(), ok bool) {
	if !m.copiesAtJoin(partitionID, leaderID) {
		return nil, false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.stopped || m.pulling[partitionID] {
		return nil, false
	}
	if m.pulling == nil {
		m.pulling = make(map[int32]bool)
	}
	m.pulling[partitionID] = true
	m.bgWG.Add(1)
	return func() {
		m.mu.Lock()
		delete(m.pulling, partitionID)
		m.mu.Unlock()
		m.bgWG.Done()
	}, true
}

// copiesAtJoin reports whether a node that joins, or that the ring gives a
// partition, copies the partition's whole log from its leader.
//
// That is for a node that holds nothing of the partition. One that holds a
// log is caught up as a follower, by replay or by a copy as its distance from
// the leader calls for (see catchUpFromSnapshots); copied here it downloaded
// the whole log however little it lacked. The copy is also installed only
// where the cluster has committed the partition's log format, which a node
// that has just started has not read yet: it downloaded the log, refused it
// ("does not require the term-start format") and left the files in
// snapshot-staging. So the copy waits for the cluster state too, and a node
// that does not have it yet leaves the partition to the follower's catch-up.
func (m *Manager) copiesAtJoin(partitionID int32, leaderID string) bool {
	m.mu.RLock()
	ranger, _ := m.positions.(replicaLogRanger)
	m.mu.RUnlock()
	if ranger != nil {
		ctx, cancel := context.WithTimeout(m.ctx, positionQueryTimeout)
		found, _, last, err := ranger.ReplicaLogRange(ctx, "", partitionID)
		cancel()
		if err == nil && found && last >= 0 {
			log.Printf("[CLUSTER] Partition %d: this node holds its log to offset %d and will catch up from leader %s as a follower", partitionID, last, leaderID)
			return false
		}
	}
	if !m.metadataCurrent() {
		log.Printf("[CLUSTER] Partition %d: the cluster state is not read yet; leader %s will catch this node up as a follower", partitionID, leaderID)
		return false
	}
	return true
}

// GetMembership returns the membership manager
func (m *Manager) GetMembership() MembershipService {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.membership
}

// GetRouter returns the partition router
func (m *Manager) GetRouter() *Router {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.router
}

// GetRaft returns the Raft node
func (m *Manager) GetRaft() *RaftNode {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.raft
}

// IsLeader returns true if this node is the cluster leader
func (m *Manager) IsLeader() bool {
	m.mu.RLock()
	rn := m.raft
	m.mu.RUnlock()
	if rn != nil {
		return rn.IsLeader()
	}
	// Single node mode - always leader
	return true
}

// GetLeader returns the node that is the Raft leader, or nil while there is
// none or this node has not heard of it.
//
// The leader is known by its node ID. Its Raft address cannot tell: Raft
// reports the address the leader's host name resolved to, and members are
// listed with the name they were configured with. The two only match where
// nodes are configured with IP addresses; with host names, as in the Helm
// chart and docker-compose.yml, no member was ever taken for the leader, and
// schema changes and node removals asked of any other node were refused.
func (m *Manager) GetLeader() *Node {
	m.mu.RLock()
	rn := m.raft
	mem := m.membership
	m.mu.RUnlock()
	if mem == nil {
		return nil
	}
	if rn != nil {
		leaderID := rn.LeaderID()
		if leaderID == "" {
			return nil
		}
		node, err := mem.GetNode(leaderID)
		if err != nil {
			return nil
		}
		return node
	}
	return mem.GetLocalNode()
}

// AddNode adds a node to the cluster
func (m *Manager) AddNode(node *Node) error {
	m.mu.RLock()
	mem := m.membership
	rn := m.raft
	m.mu.RUnlock()
	if mem == nil {
		return fmt.Errorf("membership not initialized")
	}
	// Add to membership
	if err := mem.Join(node); err != nil {
		return err
	}

	// If Raft enabled and we're leader, add to Raft cluster
	if rn != nil && rn.IsLeader() {
		if !m.admitsVoter(node) {
			return fmt.Errorf("node %s does not advertise the capabilities this cluster requires of its voters", node.ID)
		}
		// Add node to Raft
		if err := rn.Join(node.ID, node.RaftAddr); err != nil {
			return fmt.Errorf("add to raft: %w", err)
		}

		// Add node to FSM
		payload, _ := json.Marshal(node)
		cmd := &Command{
			Type:    CommandTypeAddNode,
			Payload: payload,
		}
		if err := m.raft.Apply(cmd); err != nil {
			return fmt.Errorf("apply add node: %w", err)
		}
	}

	return nil
}

// ErrNotCoordinator is what RemoveNode answers on a node that does not
// coordinate the cluster: the change has to be made by the one that does.
var ErrNotCoordinator = errors.New("this node does not coordinate the cluster")

// RemoveNode takes a node that is gone for good out of the cluster.
//
// A node that dies stays a member until it is removed. That is what lets it
// come back: its replicas are kept track of and it is taken back when it is
// heard from. It also keeps counting towards what a majority is in Raft. A
// cluster of three with one node dead still has two of three; give it a
// fourth node to replace the dead one and it needs three of four, which is
// every node that runs, so that one more failure stops it. Removing the dead
// node makes it three again.
//
// Only a node that is not running can be removed: one that runs is heard
// from and joins again. Asked of a node that does not coordinate the cluster
// it answers ErrNotCoordinator; see RemoveNodeAnywhere.
func (m *Manager) RemoveNode(nodeID string) error {
	m.mu.RLock()
	raftNode, membership := m.raft, m.membership
	m.mu.RUnlock()
	if raftNode == nil || membership == nil {
		return fmt.Errorf("this node is not part of a cluster")
	}
	if nodeID == "" {
		return fmt.Errorf("a node ID is required")
	}
	if nodeID == m.config.NodeID {
		return fmt.Errorf("node %s was asked to remove itself; stop it and ask another node", nodeID)
	}
	if !raftNode.IsLeader() {
		return ErrNotCoordinator
	}
	// No node is made a voter between here and the end of the removal.
	m.votersMu.Lock()
	defer m.votersMu.Unlock()

	voters, err := raftNode.Voters()
	if err != nil {
		return err
	}
	remaining := len(voters)
	isVoter := false
	for _, voter := range voters {
		if voter.ID == nodeID {
			isVoter = true
			remaining--
		}
	}
	node, _ := membership.GetNode(nodeID)
	if node == nil && !isVoter {
		return fmt.Errorf("node %s is not a member of the cluster", nodeID)
	}
	if node != nil && node.State == NodeStateAlive {
		return fmt.Errorf("node %s is running; stop it first, since a node that runs joins again", nodeID)
	}

	if isVoter {
		if err := raftNode.Leave(nodeID); err != nil {
			return fmt.Errorf("take node %s out of Raft: %w", nodeID, err)
		}
	}
	// Through the log, so that every node hears of it and forgets the node.
	payload, _ := json.Marshal(nodeID)
	if err := raftNode.Apply(&Command{Type: CommandTypeRemoveNode, Payload: payload}); err != nil {
		return fmt.Errorf("record the removal of node %s: %w", nodeID, err)
	}
	log.Printf("[CLUSTER] Node %s was removed from the cluster; %d nodes count towards a majority now", nodeID, remaining)
	return nil
}

// forgetNode drops a removed node from this node's list of members. It runs
// on every node when the removal is applied, which is also when a node reads
// its log again after a restart: a node that has come back since, and is
// heard from, is left alone.
func (m *Manager) forgetNode(nodeID string) {
	m.mu.RLock()
	membership := m.membership
	m.mu.RUnlock()
	if membership == nil || nodeID == m.config.NodeID {
		return
	}
	node, err := membership.GetNode(nodeID)
	if err != nil || node == nil || node.State == NodeStateAlive {
		return
	}
	if err := membership.Leave(nodeID); err == nil {
		log.Printf("[CLUSTER] Node %s was removed from the cluster and is forgotten here", nodeID)
	}
}

// RemoveNodeAnywhere removes a node whichever node is asked: the node that
// coordinates the cluster does it, and any other passes the request on to
// that one. forwarded says that the request was passed on already, and is
// not passed on a second time. ask is how to ask the node at an address.
func (m *Manager) RemoveNodeAnywhere(ctx context.Context, nodeID string, forwarded bool, ask func(ctx context.Context, addr string, clientTLS *tls.Config) error) error {
	err := m.RemoveNode(nodeID)
	if !errors.Is(err, ErrNotCoordinator) {
		return err
	}
	if forwarded {
		return fmt.Errorf("the node that was thought to coordinate the cluster does not; try again")
	}
	coordinator := m.GetLeader()
	if coordinator == nil || coordinator.ID == m.config.NodeID || coordinator.Address == "" {
		return fmt.Errorf("the cluster has no coordinator at the moment; try again")
	}
	if err := ask(ctx, coordinator.Address, m.config.dialTLS()); err != nil {
		return fmt.Errorf("node %s coordinates the cluster and was asked: %w", coordinator.ID, err)
	}
	return nil
}

// GetClusterState returns the current cluster state
func (m *Manager) GetClusterState() *ClusterState {
	m.mu.RLock()
	rn := m.raft
	mem := m.membership
	m.mu.RUnlock()
	if rn != nil {
		return rn.GetState()
	}
	if mem == nil {
		return nil
	}
	return mem.GetClusterState()
}

// GetPartitionInfo returns partition information
func (m *Manager) GetPartitionInfo(partitionID int32) (*PartitionInfo, error) {
	m.mu.RLock()
	rt := m.router
	m.mu.RUnlock()
	if rt == nil {
		return nil, fmt.Errorf("router not initialized")
	}
	return rt.GetPartitionInfo(partitionID)
}

// GetAllPartitionInfo returns metadata for all partitions in the cluster view.
func (m *Manager) GetAllPartitionInfo() map[int32]*PartitionInfo {
	m.mu.RLock()
	rt := m.router
	m.mu.RUnlock()
	if rt == nil {
		return map[int32]*PartitionInfo{}
	}
	return rt.GetAllPartitions()
}

// RouteRequest routes a request to the correct partition
func (m *Manager) RouteRequest(topic string) (*RouteInfo, error) {
	m.mu.RLock()
	rt := m.router
	m.mu.RUnlock()
	if rt == nil {
		return nil, fmt.Errorf("router not initialized")
	}
	return rt.RouteRequest(topic)
}

// IsLocalPartition returns true if this node owns the partition
func (m *Manager) IsLocalPartition(partitionID int32) bool {
	m.mu.RLock()
	rt := m.router
	m.mu.RUnlock()
	if rt == nil {
		return false
	}
	return rt.IsLocalPartition(partitionID)
}

// IsPartitionLeader returns true if this node is the partition leader
func (m *Manager) IsPartitionLeader(partitionID int32) bool {
	if m.leadershipIsCommitted() && !m.metadataCurrent() {
		return false
	}
	m.mu.RLock()
	rt := m.router
	m.mu.RUnlock()
	if rt == nil {
		return false
	}
	return rt.IsPartitionLeader(partitionID)
}

// GetPartitionEpoch returns the cluster epoch for a partition.
func (m *Manager) GetPartitionEpoch(partitionID int32) int64 {
	m.mu.RLock()
	rt := m.router
	m.mu.RUnlock()
	if rt == nil {
		return 0
	}
	return rt.GetPartitionEpoch(partitionID)
}

// GetLocalPartitions returns partitions owned by this node
func (m *Manager) GetLocalPartitions() []int32 {
	m.mu.RLock()
	rt := m.router
	m.mu.RUnlock()
	if rt == nil {
		return nil
	}
	return rt.GetLocalPartitions()
}

// GetStats returns cluster statistics
func (m *Manager) GetStats() *ClusterStats {
	m.mu.RLock()
	mem := m.membership
	rt := m.router
	m.mu.RUnlock()

	var nodes []*Node
	if mem != nil {
		nodes = mem.GetNodes()
	}
	aliveCount := 0
	for _, node := range nodes {
		if node.State == NodeStateAlive {
			aliveCount++
		}
	}

	var localPartitions, leaderPartitions int
	if rt != nil {
		localPartitions = len(rt.GetLocalPartitions())
		leaderPartitions = len(rt.GetLeaderPartitions())
	}

	return &ClusterStats{
		NodeID:           m.config.NodeID,
		ClusterID:        m.config.ClusterID,
		IsLeader:         m.IsLeader(),
		TotalNodes:       len(nodes),
		AliveNodes:       aliveCount,
		NumPartitions:    m.config.NumPartitions,
		LocalPartitions:  localPartitions,
		LeaderPartitions: leaderPartitions,
	}
}

// ClusterStats is a summary of this node's view of cluster health and ownership.
type ClusterStats struct {
	// NodeID is this node's identifier.
	NodeID string `json:"node_id"`
	// ClusterID is the logical cluster identifier.
	ClusterID string `json:"cluster_id"`
	// IsLeader is true when this node is the Raft/cluster metadata leader.
	IsLeader bool `json:"is_leader"`
	// TotalNodes is the number of known nodes in the membership view.
	TotalNodes int `json:"total_nodes"`
	// AliveNodes is the number of nodes currently considered alive.
	AliveNodes int `json:"alive_nodes"`
	// NumPartitions is the configured partition count.
	NumPartitions int `json:"num_partitions"`
	// LocalPartitions is how many partitions this node hosts as a replica.
	LocalPartitions int `json:"local_partitions"`
	// LeaderPartitions is how many partitions this node currently leads.
	LeaderPartitions int `json:"leader_partitions"`
}

// AssignPartition proposes a new partition assignment to the Raft cluster.
func (m *Manager) AssignPartition(info *PartitionInfo) error {
	m.mu.RLock()
	store := m.assignments
	m.mu.RUnlock()
	if store == nil {
		return fmt.Errorf("raft node not initialized")
	}
	return store.ProposePartition(info, true)
}

// UpdatePartition proposes a partition metadata update to the Raft cluster.
func (m *Manager) UpdatePartition(info *PartitionInfo) error {
	m.mu.RLock()
	store := m.assignments
	m.mu.RUnlock()
	if store == nil {
		return fmt.Errorf("raft node not initialized")
	}
	return store.ProposePartition(info, false)
}
