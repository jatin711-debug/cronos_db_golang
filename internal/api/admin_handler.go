package api

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/internal/auth"
	"github.com/jatin711-debug/cronos_db_golang/internal/cluster"
	"github.com/jatin711-debug/cronos_db_golang/internal/compliance"
	"github.com/jatin711-debug/cronos_db_golang/internal/partition"
	"github.com/jatin711-debug/cronos_db_golang/internal/schema"
	"github.com/jatin711-debug/cronos_db_golang/internal/storage"
	"github.com/jatin711-debug/cronos_db_golang/internal/tenant"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// AdminServiceHandler implements the operator-facing AdminService gRPC API.
//
// All RPCs require the authenticated subject to have the global
// `Subject.Admin = true` flag set in the RBAC policy file
// (`auth.CheckAdminPermission`). The auth interceptor authenticates the
// caller; this handler enforces authorization per RPC.
//
// AdminService runs on the same public listener as EventService /
// PartitionService (port :9000 by default), reusing the existing TLS /
// mTLS configuration. There is no separate admin listener.
//
// Every current AdminService RPC has an explicit handler. TriggerRebalance
// returns Unimplemented because leadership reconciles automatically after
// membership changes. Other RPCs report the local state available from the
// configured managers; their method comments describe standalone behavior
// and optional dependencies.
type AdminServiceHandler struct {
	// Embed UnimplementedAdminServiceServer so the generated
	// `mustEmbedUnimplementedAdminServiceServer()` requirement is
	// satisfied. The embedded stub also provides a default
	// implementation for every RPC; we override the ones we implement
	// here (see explicit methods below) and delegate to the stub for
	// any future RPCs that we add without an explicit implementation
	// in this handler.
	types.UnimplementedAdminServiceServer

	// pm is the partition manager. May be nil only in degenerate
	// construction-time scenarios; the constructor guarantees non-nil.
	pm *partition.PartitionManager

	// cluster is the cluster manager. nil in standalone mode (--cluster
	// false). When nil, RPCs that require cluster state return either a
	// minimal standalone response or Unimplemented.
	cluster *cluster.Manager

	// schemaRegistry is the topic schema registry. May be nil if the server
	// was started without schema support; schema RPCs will return empty/unimplemented.
	schemaRegistry *schema.Registry
	// schemaWriter commits schema changes: on this node alone by default, or
	// through the cluster metadata log (SetSchemaWriter).
	schemaWriter SchemaWriter

	// tenantAccountant tracks per-tenant resource usage. May be nil if the
	// server was started without tenant quotas; usage RPCs return zero values.
	tenantAccountant *tenant.Accountant

	// authCfg is the runtime auth configuration. May be nil in dev mode
	// (auth disabled), in which case CheckAdminPermission is a no-op.
	authCfg *auth.Config

	// localNodeID is the node's own ID, surfaced in every ClusterTopology
	// response so operators can identify the responding peer.
	localNodeID string

	// dataDir is the on-disk root for WAL segments, dedup store, and the
	// schema registry. Used by RunRetention to construct an Enforcer over
	// the whole node, and by extension points for future schema/tenant
	// wiring.
	dataDir string

	// logger is the per-handler logger; defaults to slog.Default() if nil.
	logger *slog.Logger
}

// NewAdminServiceHandler constructs the handler.
//
// All arguments except authCfg and cluster may be considered required for
// production use. nil cluster is allowed and indicates standalone mode —
// most admin RPCs are no-ops or return Unimplemented in that case.
//
// dataDir is required for RunRetention (the only RPC in this step that
// needs filesystem access). It is the same DataDir passed to the partition
// manager and the rest of the server.
func NewAdminServiceHandler(
	pm *partition.PartitionManager,
	clusterMgr *cluster.Manager,
	authCfg *auth.Config,
	localNodeID string,
	dataDir string,
	schemaRegistry *schema.Registry,
	tenantAccountant *tenant.Accountant,
) *AdminServiceHandler {
	logger := slog.Default()
	if clusterMgr == nil {
		logger.Warn("admin handler constructed without cluster manager; running in standalone mode",
			slog.String("local_node_id", localNodeID))
	}
	var writer SchemaWriter
	if schemaRegistry != nil {
		writer = localSchemaWriter{registry: schemaRegistry}
	}
	return &AdminServiceHandler{
		pm:               pm,
		cluster:          clusterMgr,
		authCfg:          authCfg,
		localNodeID:      localNodeID,
		dataDir:          dataDir,
		schemaRegistry:   schemaRegistry,
		schemaWriter:     writer,
		tenantAccountant: tenantAccountant,
		logger:           logger,
	}
}

// SetSchemaWriter makes schema changes go through w, as a node in a cluster
// that replicates schemas does (ClusterSchemas).
func (h *AdminServiceHandler) SetSchemaWriter(w SchemaWriter) {
	h.schemaWriter = w
}

// checkAdmin enforces admin authorization at the handler level.
//
// Behavior:
//
//   - When authCfg is nil, auth is disabled (--dev mode). We permit the
//     call so that local dev workflows and tests are not blocked by an
//     auth subsystem that is intentionally off. In production deployments
//     auth is required and this nil path is unreachable.
//   - When authCfg is non-nil, delegate to auth.CheckAdminPermission
//     against the configured policy. The auth interceptor has already
//     authenticated the caller and put Claims into ctx by the time we
//     reach this check.
func (h *AdminServiceHandler) checkAdmin(ctx context.Context) error {
	if h.authCfg == nil {
		return nil
	}
	return auth.CheckAdminPermission(ctx, h.authCfg.Policy)
}

// ---------------------------------------------------------------------------
// GetClusterTopology
// ---------------------------------------------------------------------------

// GetClusterTopology returns the responding peer's view of the cluster:
// node list with topology labels and liveness, plus per-partition
// assignments and epochs. The in-sync replicas and the offsets of each
// partition are asked of the node that leads it, at the time of the call:
// nothing else knows them. A partition whose leader does not answer is
// returned with LeaderReported false and no in-sync replicas.
//
// In standalone mode (cluster == nil), returns IsClusterMode=false, the local
// node, and its partitions with the node as leader and only replica.
//
// Authorization: requires Subject.Admin = true (see CheckAdminPermission).
func (h *AdminServiceHandler) GetClusterTopology(
	ctx context.Context,
	_ *types.GetClusterTopologyRequest,
) (*types.ClusterTopology, error) {
	if err := h.checkAdmin(ctx); err != nil {
		return nil, err
	}

	now := time.Now().UnixMilli()

	if h.cluster == nil {
		parts := h.standalonePartitions()
		return &types.ClusterTopology{
			LocalNodeId:      h.localNodeID,
			IsClusterMode:    false,
			TotalNodes:       1,
			AliveNodes:       1,
			TotalPartitions:  int32(len(parts)),
			LeaderPartitions: int32(len(parts)),
			Nodes: []*types.AdminNode{{
				NodeId:  h.localNodeID,
				Address: "",
				IsLocal: true,
				IsAlive: true,
				State:   "alive",
			}},
			Partitions:       parts,
			CapturedAtUnixMs: now,
		}, nil
	}

	stats := h.cluster.GetStats()
	membership := h.cluster.GetMembership()
	localNode := membership.GetLocalNode()
	localID := h.localNodeID
	if localNode != nil && localNode.ID != "" {
		localID = localNode.ID
	}

	nodes := membership.GetNodes()
	adminNodes := make([]*types.AdminNode, 0, len(nodes))
	aliveCount := int64(0)
	for _, n := range nodes {
		if n == nil {
			continue
		}
		isAlive := n.State == cluster.NodeStateAlive
		if isAlive {
			aliveCount++
		}
		adminNodes = append(adminNodes, &types.AdminNode{
			NodeId:  n.ID,
			Address: n.GossipAddr,
			IsLocal: n.ID == localID,
			IsAlive: isAlive,
			State:   n.State.String(),
			Rack:    n.Rack,
			Zone:    n.Zone,
			Region:  n.Region,
		})
	}
	if stats != nil {
		aliveCount = int64(stats.AliveNodes)
	}

	reports := h.collectLeaderReports(ctx, nodes, localID)
	adminParts := topologyPartitions(h.cluster.GetAllPartitionInfo(), reports)

	topo := &types.ClusterTopology{
		LocalNodeId:      localID,
		IsClusterMode:    true,
		TotalNodes:       int64(len(adminNodes)),
		AliveNodes:       aliveCount,
		TotalPartitions:  int32(len(adminParts)),
		LeaderPartitions: 0,
		Nodes:            adminNodes,
		Partitions:       adminParts,
		CapturedAtUnixMs: now,
	}
	if stats != nil {
		topo.LeaderPartitions = int32(stats.LeaderPartitions)
	}
	return topo, nil
}

// leaderReportTimeout bounds how long the topology waits for the nodes to
// report the partitions they lead.
const leaderReportTimeout = 2 * time.Second

// collectLeaderReports gathers the LeaderReport of every partition led by
// this node or by another node that is alive, keyed by the node that sent it
// and by partition. A node that does not answer in time is left out.
func (h *AdminServiceHandler) collectLeaderReports(ctx context.Context, nodes []*cluster.Node, localID string) map[string]map[int32]partition.LeaderReport {
	reports := make(map[string]map[int32]partition.LeaderReport)
	if h.pm == nil {
		return reports
	}
	add := func(nodeID string, list []partition.LeaderReport) {
		byPartition := make(map[int32]partition.LeaderReport, len(list))
		for _, report := range list {
			byPartition[report.PartitionID] = report
		}
		reports[nodeID] = byPartition
	}
	add(localID, h.pm.LeaderReports())

	ctx, cancel := context.WithTimeout(ctx, leaderReportTimeout)
	defer cancel()
	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, n := range nodes {
		if n == nil || n.ID == localID || n.State != cluster.NodeStateAlive || n.Address == "" {
			continue
		}
		wg.Add(1)
		go func(n *cluster.Node) {
			defer wg.Done()
			nodeID, list, err := h.pm.RemoteLeaderReports(ctx, n.Address)
			if err != nil {
				h.logger.Debug("node did not report the partitions it leads",
					slog.String("node_id", n.ID), slog.String("error", err.Error()))
				return
			}
			if nodeID == "" {
				nodeID = n.ID
			}
			mu.Lock()
			add(nodeID, list)
			mu.Unlock()
		}(n)
	}
	wg.Wait()
	return reports
}

// standalonePartitions lists the partitions of a node that runs without a
// cluster. No cluster state names a leader for them: the node itself answers
// for each, as their only replica.
func (h *AdminServiceHandler) standalonePartitions() []*types.AdminPartition {
	if h.pm == nil {
		return nil
	}
	var parts []*types.AdminPartition
	for _, p := range h.pm.ListPartitions() {
		if p == nil || p.Wal == nil {
			continue
		}
		end := p.Wal.GetHighWatermark()
		parts = append(parts, &types.AdminPartition{
			PartitionId:         p.ID,
			LeaderId:            h.localNodeID,
			Replicas:            []string{h.localNodeID},
			Isr:                 []string{h.localNodeID},
			Epoch:               p.Epoch(),
			LeaderHighWatermark: end,
			FollowerOffsets:     map[string]int64{h.localNodeID: end},
			InSyncCount:         1,
			LeaderReported:      true,
		})
	}
	sort.Slice(parts, func(i, j int) bool { return parts[i].PartitionId < parts[j].PartitionId })
	return parts
}

// topologyPartitions describes the partitions of the cluster view, sorted by
// ID. A partition's in-sync replicas and offsets are taken from the report of
// the node that leads it; any other node's report on it is out of date.
func topologyPartitions(infos map[int32]*cluster.PartitionInfo, reports map[string]map[int32]partition.LeaderReport) []*types.AdminPartition {
	parts := make([]*types.AdminPartition, 0, len(infos))
	for pid, p := range infos {
		if p == nil {
			continue
		}
		ap := &types.AdminPartition{
			PartitionId: pid,
			LeaderId:    p.LeaderID,
			Replicas:    p.Replicas,
			Epoch:       p.Epoch,
		}
		if report, ok := reports[p.LeaderID][pid]; ok {
			ap.LeaderReported = true
			ap.Isr = report.InSyncReplicas
			ap.InSyncCount = int32(len(report.InSyncReplicas))
			ap.FollowerOffsets = report.ReplicaOffsets
			ap.LeaderHighWatermark = report.ReplicaOffsets[p.LeaderID]
		}
		parts = append(parts, ap)
	}
	sort.Slice(parts, func(i, j int) bool { return parts[i].PartitionId < parts[j].PartitionId })
	return parts
}

// ---------------------------------------------------------------------------
// GetPartitionHealth
// ---------------------------------------------------------------------------

// GetPartitionHealth returns per-partition runtime stats (WAL segments,
// scheduler, dedup summary, replay status) for one partition. Partition
// must be locally owned (it is created via the partition manager, not
// the router — i.e. only partitions this node has materialized).
//
// Source APIs:
//
//   - partition.PartitionManager.GetInternalPartition (WAL, scheduler,
//     dispatcher, replay error, ConsumerGroup).
//   - storage.WAL.GetSegments, storage.WAL.GetHighWatermark.
//   - scheduler.Scheduler.GetStats, GetColdStoreCount.
//
// Deferred fields: first_offset / oldest_segment_ts / newest_segment_ts /
// disk_usage_bytes. The first three need segment header parsing; the
// fourth needs either a Segment size accessor or filesystem stat calls
// over private fields. None are exposed today; deferring per the
// step-2 "light composition, no new exports" rule.
func (h *AdminServiceHandler) GetPartitionHealth(
	ctx context.Context,
	req *types.PartitionHealth,
) (*types.PartitionHealthResponse, error) {
	if err := h.checkAdmin(ctx); err != nil {
		return nil, err
	}

	pid := req.GetPartitionId()
	if pid < 0 {
		return nil, status.Errorf(codes.InvalidArgument, "partition_id must not be negative (got %d)", pid)
	}
	p, err := h.pm.GetInternalPartition(pid)
	if err != nil {
		return nil, fmt.Errorf("partition %d not found: %w", pid, err)
	}

	resp := &types.PartitionHealthResponse{
		PartitionId:   pid,
		HighWatermark: p.Wal.GetHighWatermark(),
	}

	resp.FirstOffset = p.Wal.GetFirstOffset()
	segments := p.Wal.GetSegments()
	resp.SegmentCount = int32(len(segments))
	for _, segment := range segments {
		resp.DiskUsageBytes += segment.GetSize()
	}

	stats := p.Scheduler.GetStats()
	resp.ActiveTimers = stats.ActiveTimers
	resp.ReadyEvents = stats.ReadyEvents
	resp.ColdStoreEntries = p.Scheduler.GetColdStoreCount()

	if replayErr := p.GetReplayError(); replayErr != nil {
		resp.ReplayError = true
		resp.LastError = replayErr.Error()
	}

	return resp, nil
}

// ---------------------------------------------------------------------------
// GetReplicationLag
// ---------------------------------------------------------------------------

// GetReplicationLag returns leader HWM and per-follower lag for one or
// all locally-led partitions. partition_id=0 means "all local leaders";
// a non-zero ID scopes to one partition.
//
// Source APIs: partition.ReplLeader.GetHighWatermark, GetFollowerOffsets,
// GetInSyncReplicas. Partitions with no ReplLeader (RF=1 or follower
// replicas) are skipped.
//
// Deferred: lag_seconds is left at 0. The Prometheus gauge
// cronos_replication_lag_seconds already exists; surfacing it here would
// require exporting a getter on the metrics package, which is out of
// scope for step 2.
func (h *AdminServiceHandler) GetReplicationLag(
	ctx context.Context,
	req *types.ReplicationLag,
) (*types.ReplicationLagResponse, error) {
	// Unset means every partition this node leads; 0 is partition 0.
	return h.replicationLag(ctx, req.GetPartitionId(), req.PartitionId == nil)
}

// replicationLag answers GetReplicationLag. With all set it aggregates the
// partitions this node leads; otherwise it reports partition pid alone, which
// may be partition 0.
func (h *AdminServiceHandler) replicationLag(ctx context.Context, pid int32, all bool) (*types.ReplicationLagResponse, error) {
	if err := h.checkAdmin(ctx); err != nil {
		return nil, err
	}
	if pid < 0 {
		return nil, status.Errorf(codes.InvalidArgument, "partition_id must not be negative (got %d)", pid)
	}

	if !all {
		// Single-partition request: return only that one.
		p, err := h.pm.GetInternalPartition(pid)
		if err != nil {
			return nil, fmt.Errorf("partition %d not found: %w", pid, err)
		}
		leader := p.ReplicationLeader()
		if leader == nil {
			return &types.ReplicationLagResponse{PartitionId: pid}, nil
		}
		return buildLagResponse(p.ID, leader), nil
	}

	// All-partition request: aggregate per-leader follower lists into a
	// single response (partition_id 0 is the sentinel). The proto response
	// is a single ReplicationLagResponse; we flatten across leaders.
	resp := &types.ReplicationLagResponse{PartitionId: 0}
	for _, p := range h.pm.ListPartitions() {
		leader := p.ReplicationLeader()
		if leader == nil {
			continue
		}
		leaderLag := buildLagResponse(p.ID, leader)
		resp.LeaderHighWatermark += leaderLag.LeaderHighWatermark
		resp.Followers = append(resp.Followers, leaderLag.Followers...)
	}
	return resp, nil
}

// buildLagResponse constructs a ReplicationLagResponse for a single local
// partition leader. Exported only via package scope.
//
// Followers are measured against the end of the leader's log. The high
// watermark is where the slowest in-sync follower is: measured against that,
// followers were shown as nearly caught up, and all of them as caught up once
// none was in sync any more.
func buildLagResponse(pid int32, l interface {
	LogEnd() int64
	GetFollowerOffsets() map[string]int64
	GetInSyncReplicas() []string
}) *types.ReplicationLagResponse {
	hwm := l.LogEnd()
	isr := l.GetInSyncReplicas()
	isrSet := make(map[string]struct{}, len(isr))
	for _, id := range isr {
		isrSet[id] = struct{}{}
	}
	offsets := l.GetFollowerOffsets()
	followerIDs := make([]string, 0, len(offsets))
	for id := range offsets {
		followerIDs = append(followerIDs, id)
	}
	sort.Strings(followerIDs)

	leaderLag := &types.ReplicationLagResponse{
		PartitionId:         pid,
		LeaderHighWatermark: hwm,
	}
	for _, fid := range followerIDs {
		off, ok := offsets[fid]
		if !ok {
			continue
		}
		lag := hwm - off
		if lag < 0 {
			lag = 0
		}
		_, inSync := isrSet[fid]
		leaderLag.Followers = append(leaderLag.Followers, &types.FollowerLag{
			FollowerId: fid,
			Offset:     off,
			LagEvents:  lag,
			LagSeconds: 0, // deferred: see doc-comment
			InSync:     inSync,
		})
	}
	return leaderLag
}

// ---------------------------------------------------------------------------
// ListConsumerGroups / GetConsumerGroupLag
// ---------------------------------------------------------------------------

// ListConsumerGroups returns every consumer group known to this node,
// deduplicated across local partitions. partition_id is irrelevant on
// the local node — cluster-wide listing would need a separate fan-out
// path, which is out of scope for step 2.
//
// Source APIs: partition.PartitionManager.ListPartitions ->
// consumer.GroupManager.ListGroups. delivery.Dispatcher.OpenSubscriptions
// provides member_count.
func (h *AdminServiceHandler) ListConsumerGroups(
	ctx context.Context,
	_ *types.AdminListConsumerGroupsRequest,
) (*types.AdminListConsumerGroupsResponse, error) {
	if err := h.checkAdmin(ctx); err != nil {
		return nil, err
	}

	// Every partition keeps its own record of a group, which names only that
	// partition. The members in it are not counted: those of consumers that
	// were connected when the node was killed stay in it. The dispatcher knows
	// which subscriptions are open.
	type groupKey struct{ id, topic string }
	type groupUnion struct {
		partitions map[int32]struct{}
		open       int
	}
	seen := make(map[groupKey]*groupUnion)
	for _, p := range h.pm.ListPartitions() {
		if p.ConsumerGroup == nil {
			continue
		}
		var open map[string]int
		if p.Dispatcher != nil {
			open = p.Dispatcher.OpenSubscriptions()
		}
		for _, g := range p.ConsumerGroup.ListGroups() {
			if g == nil {
				continue
			}
			key := groupKey{id: g.GroupID, topic: g.Topic}
			union := seen[key]
			if union == nil {
				union = &groupUnion{partitions: make(map[int32]struct{})}
				seen[key] = union
			}
			for _, pid := range g.Partitions {
				union.partitions[pid] = struct{}{}
			}
			union.open += open[g.GroupID]
		}
	}

	groups := make([]*types.AdminConsumerGroupSummary, 0, len(seen))
	for key, union := range seen {
		groups = append(groups, &types.AdminConsumerGroupSummary{
			GroupId:     key.id,
			Topic:       key.topic,
			Partitions:  slices.Sorted(maps.Keys(union.partitions)),
			MemberCount: int32(union.open),
		})
	}
	sort.Slice(groups, func(i, j int) bool {
		if groups[i].Topic != groups[j].Topic {
			return groups[i].Topic < groups[j].Topic
		}
		return groups[i].GroupId < groups[j].GroupId
	})
	return &types.AdminListConsumerGroupsResponse{Groups: groups}, nil
}

// GetConsumerGroupLag returns how many entries of the partition's log the
// group has not finished with, for a single (group_id, partition_id) pair. Returns committed_offset = -1
// and lag = -1 when the group has not committed on this partition or
// the partition is not local.
func (h *AdminServiceHandler) GetConsumerGroupLag(
	ctx context.Context,
	req *types.AdminConsumerGroupLag,
) (*types.AdminConsumerGroupLagResponse, error) {
	if err := h.checkAdmin(ctx); err != nil {
		return nil, err
	}

	pid := req.GetPartitionId()
	groupID := req.GetGroupId()
	if pid < 0 || groupID == "" {
		return nil, status.Error(codes.InvalidArgument, "group_id and a partition_id that is not negative are required")
	}

	resp := &types.AdminConsumerGroupLagResponse{
		GroupId:                groupID,
		PartitionId:            pid,
		CommittedOffset:        -1,
		PartitionHighWatermark: -1,
		Lag:                    -1,
	}

	p, err := h.pm.GetInternalPartition(pid)
	if err != nil {
		// Partition not local — return the -1 sentinel response rather
		// than an error, so cluster-wide callers can iterate without
		// special-casing missing partitions.
		return resp, nil
	}
	resp.PartitionHighWatermark = p.Wal.GetHighWatermark()

	if p.ConsumerGroup == nil {
		return resp, nil
	}
	off, err := p.ConsumerGroup.GetCommittedOffset(groupID, pid)
	if err != nil {
		return resp, nil
	}
	resp.CommittedOffset = off
	resp.Lag = p.ConsumerLag(off)
	return resp, nil
}

// ---------------------------------------------------------------------------
// RunRetention (RBAC-gated mutating)
// ---------------------------------------------------------------------------

// RunRetention plans age/size retention and delegates deletion to live WALs.
// Without a partition_id it covers every local partition; partition_id=0 is
// partition 0. Completion checks always apply.
func (h *AdminServiceHandler) RunRetention(
	ctx context.Context,
	req *types.RunRetentionRequest,
) (*types.RunRetentionResponse, error) {
	if err := h.checkAdmin(ctx); err != nil {
		return nil, err
	}

	policy := compliance.RetentionPolicy{
		MaxAge:       time.Duration(req.GetMaxAgeHours()) * time.Hour,
		MaxSizeBytes: req.GetMaxSizeBytes(),
	}
	enforcer := compliance.NewManagedEnforcer(h.dataDir, policy, h.pm.RemoveRetainedSegment)

	resp := &types.RunRetentionResponse{Success: true}
	pid := req.GetPartitionId()
	if pid < 0 {
		return nil, status.Errorf(codes.InvalidArgument, "partition_id must not be negative (got %d)", pid)
	}
	if req.PartitionId == nil {
		stats, err := enforcer.RunWithStats(ctx)
		resp.SegmentsDeleted, resp.BytesFreed = stats.SegmentsDeleted, stats.BytesFreed
		if err != nil {
			resp.Success = false
			resp.Error = err.Error()
			return resp, nil
		}
	} else {
		p, err := h.pm.GetInternalPartition(pid)
		if err != nil {
			resp.Success = false
			resp.Error = fmt.Sprintf("partition %d not found: %v", pid, err)
			return resp, nil
		}
		if p.DataDir == "" {
			resp.Success = false
			resp.Error = fmt.Sprintf("partition %d has no DataDir", pid)
			return resp, nil
		}
		scoped := compliance.NewManagedEnforcer(p.DataDir, policy, h.pm.RemoveRetainedSegment)
		stats, err := scoped.RunWithStats(ctx)
		resp.SegmentsDeleted, resp.BytesFreed = stats.SegmentsDeleted, stats.BytesFreed
		if err != nil {
			resp.Success = false
			resp.Error = err.Error()
			return resp, nil
		}
	}
	return resp, nil
}

// ---------------------------------------------------------------------------
// RunCompaction (RBAC-gated mutating)
// ---------------------------------------------------------------------------

// RunCompaction removes only segments whose events are durably completed by
// every matching group. Without a partition_id it covers every local
// partition; partition_id=0 is partition 0.
func (h *AdminServiceHandler) RunCompaction(
	ctx context.Context,
	req *types.RunCompactionRequest,
) (*types.RunCompactionResponse, error) {
	if err := h.checkAdmin(ctx); err != nil {
		return nil, err
	}

	if req.GetPartitionId() < 0 {
		return nil, status.Errorf(codes.InvalidArgument, "partition_id must not be negative (got %d)", req.GetPartitionId())
	}
	// As for retention, no partition_id means every partition of this node.
	var partitions []*partition.Partition
	if req.PartitionId != nil && h.pm != nil {
		pid := req.GetPartitionId()
		p, err := h.pm.GetInternalPartition(pid)
		if err != nil {
			return &types.RunCompactionResponse{
				Success: false,
				Error:   fmt.Sprintf("partition %d not found: %v", pid, err),
			}, nil
		}
		partitions = append(partitions, p)
	} else if h.pm != nil {
		partitions = h.pm.ListPartitions()
	}
	if len(partitions) == 0 {
		return &types.RunCompactionResponse{Success: false, Error: "this node has no partitions"}, nil
	}
	resp := &types.RunCompactionResponse{Success: true}
	for _, p := range partitions {
		removed, err := p.PruneWAL(ctx, storage.PruneOptions{AllCompleted: true})
		resp.SegmentsCompacted += int64(removed)
		if err != nil {
			resp.Success = false
			resp.Error = fmt.Sprintf("partition %d: %v", p.ID, err)
			return resp, nil
		}
	}
	return resp, nil
}

// ---------------------------------------------------------------------------
// TriggerRebalance (RBAC-gated mutating)
// ---------------------------------------------------------------------------

// TriggerRebalance is unsupported; membership-driven reconciliation remains automatic.
func (h *AdminServiceHandler) TriggerRebalance(
	ctx context.Context,
	_ *types.RebalanceRequest,
) (*types.RebalanceResponse, error) {
	if err := h.checkAdmin(ctx); err != nil {
		return nil, err
	}
	return nil, status.Error(codes.Unimplemented, "manual rebalance is not supported; leadership reconciles automatically after membership changes")
}

// ---------------------------------------------------------------------------
// Schemas
// ---------------------------------------------------------------------------

// ListSchemas returns a summary of every topic registered in the schema
// registry. If the registry is not wired into this handler, the response
// is empty (Schemas: []).
func (h *AdminServiceHandler) ListSchemas(
	ctx context.Context,
	_ *types.ListSchemasRequest,
) (*types.ListSchemasResponse, error) {
	if err := h.checkAdmin(ctx); err != nil {
		return nil, err
	}
	if h.schemaRegistry == nil {
		return &types.ListSchemasResponse{Schemas: []*types.SchemaSummary{}}, nil
	}

	summaries := h.schemaRegistry.List()
	protoSummaries := make([]*types.SchemaSummary, 0, len(summaries))
	for _, s := range summaries {
		protoSummaries = append(protoSummaries, &types.SchemaSummary{
			Topic:             s.Topic,
			LatestVersion:     int32(s.LatestVersion),
			CompatibilityMode: string(s.CompatibilityMode),
		})
	}
	return &types.ListSchemasResponse{Schemas: protoSummaries}, nil
}

// GetSchema returns a specific schema version for a topic. version=0 means
// "latest". Returns NotFound when the topic or version is missing.
func (h *AdminServiceHandler) GetSchema(
	ctx context.Context,
	req *types.GetSchemaRequest,
) (*types.GetSchemaResponse, error) {
	if err := h.checkAdmin(ctx); err != nil {
		return nil, err
	}
	if h.schemaRegistry == nil {
		return nil, status.Error(codes.Unimplemented, "schema registry not available")
	}
	if req.GetTopic() == "" {
		return nil, status.Error(codes.InvalidArgument, "topic is required")
	}

	var sch schema.Schema
	var ok bool
	if req.GetVersion() == 0 {
		sch, ok = h.schemaRegistry.Get(req.GetTopic())
	} else {
		sch, ok = h.schemaRegistry.GetVersion(req.GetTopic(), int(req.GetVersion()))
	}
	if !ok {
		return nil, status.Errorf(codes.NotFound, "schema not found for topic %q version %d", req.GetTopic(), req.GetVersion())
	}

	return &types.GetSchemaResponse{
		Topic:      sch.Topic,
		Version:    int32(sch.Version),
		SchemaType: string(sch.Type),
		Definition: sch.Definition,
	}, nil
}

// RegisterSchema compiles, checks compatibility against any existing version,
// and durably registers a schema: in a cluster, for every node, through the
// cluster metadata log; otherwise on this node.
func (h *AdminServiceHandler) RegisterSchema(
	ctx context.Context,
	topic string,
	schemaType schema.Type,
	definition string,
	compatMode schema.CompatibilityMode,
) (int, schema.CompatibilityMode, error) {
	if err := h.checkAdmin(ctx); err != nil {
		return 0, "", err
	}
	if h.schemaRegistry == nil || h.schemaWriter == nil {
		return 0, "", status.Error(codes.Unimplemented, "schema registry not available")
	}
	if topic == "" {
		return 0, "", status.Error(codes.InvalidArgument, "topic is required")
	}
	if err := schema.ValidateDefinition(schemaType, definition); err != nil {
		return 0, "", status.Errorf(codes.InvalidArgument, "invalid schema definition: %v", err)
	}
	return h.schemaWriter.RegisterSchema(ctx, topic, schemaType, definition, compatMode)
}

// ValidateSchema dry-run validates a schema definition, optional compatibility
// against this node's registered schema for topic, and an optional sample payload.
func (h *AdminServiceHandler) ValidateSchema(
	ctx context.Context,
	topic string,
	schemaType schema.Type,
	definition string,
	compatMode schema.CompatibilityMode,
	payload []byte,
) error {
	if err := h.checkAdmin(ctx); err != nil {
		return err
	}
	if h.schemaRegistry == nil {
		return status.Error(codes.Unimplemented, "schema registry not available")
	}
	if err := h.schemaRegistry.ValidateRegistration(topic, schemaType, definition, compatMode); err != nil {
		return status.Errorf(codes.InvalidArgument, "%v", err)
	}
	if len(payload) > 0 {
		if err := schema.ValidatePayload(schemaType, definition, payload); err != nil {
			return status.Errorf(codes.InvalidArgument, "sample payload failed validation: %v", err)
		}
	}
	return nil
}

// SetSchemaCompatibility sets the evolution compatibility mode for topic: in a
// cluster, for every node, through the cluster metadata log; otherwise on
// this node.
func (h *AdminServiceHandler) SetSchemaCompatibility(
	ctx context.Context,
	topic string,
	compatMode schema.CompatibilityMode,
) error {
	if err := h.checkAdmin(ctx); err != nil {
		return err
	}
	if h.schemaRegistry == nil || h.schemaWriter == nil {
		return status.Error(codes.Unimplemented, "schema registry not available")
	}
	if topic == "" {
		return status.Error(codes.InvalidArgument, "topic is required")
	}
	if compatMode == "" {
		return status.Error(codes.InvalidArgument, "compatibility_mode is required")
	}
	return h.schemaWriter.SetSchemaCompatibility(ctx, topic, compatMode)
}

// GetTenantUsage returns current usage and configured limits for a tenant.
// An empty tenant_id aggregates usage across all known tenants.
func (h *AdminServiceHandler) GetTenantUsage(
	ctx context.Context,
	req *types.TenantUsage,
) (*types.TenantUsageResponse, error) {
	if err := h.checkAdmin(ctx); err != nil {
		return nil, err
	}
	if h.tenantAccountant == nil {
		return &types.TenantUsageResponse{
			TenantId:         req.GetTenantId(),
			LimitsConfigured: false,
		}, nil
	}

	tenantID := tenant.ID(req.GetTenantId())
	inFlight, storageBytes := h.tenantAccountant.GetUsage(tenantID)
	limits, hasLimits := h.tenantAccountant.GetLimits(tenantID)

	// If no specific tenant was requested, aggregate across all tenants.
	if req.GetTenantId() == "" {
		inFlight, storageBytes = 0, 0
		for _, id := range h.tenantAccountant.AllTenants() {
			ifInf, stor := h.tenantAccountant.GetUsage(id)
			inFlight += ifInf
			storageBytes += stor
		}
		limits, hasLimits = tenant.Limits{}, false
	}

	resp := &types.TenantUsageResponse{
		TenantId:         req.GetTenantId(),
		InFlight:         inFlight,
		StorageBytes:     storageBytes,
		LimitsConfigured: hasLimits,
	}
	if hasLimits {
		resp.PublishRatePerSec = int64(limits.MaxEventsPerSecond)
		resp.MaxInFlight = limits.MaxInFlight
	}
	return resp, nil
}
