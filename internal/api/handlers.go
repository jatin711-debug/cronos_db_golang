// Package api implements CronosDB's public and internal gRPC services, HTTP
// health/admin dashboard endpoints, TLS helpers, rate limiting, and interceptors
// for auth, audit, metrics, versioning, and SLO tracking.
package api

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/internal/audit"
	"github.com/jatin711-debug/cronos_db_golang/internal/auth"
	"github.com/jatin711-debug/cronos_db_golang/internal/consumer"
	"github.com/jatin711-debug/cronos_db_golang/internal/delivery"
	"github.com/jatin711-debug/cronos_db_golang/internal/partition"
	"github.com/jatin711-debug/cronos_db_golang/internal/schema"
	"github.com/jatin711-debug/cronos_db_golang/internal/tenant"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// EventServiceHandler implements the client-facing EventService gRPC API
// (publish, subscribe, ack, replay, and related operations).
type EventServiceHandler struct {
	types.UnimplementedEventServiceServer

	partitionManager *partition.PartitionManager
	dedupManager     DedupManager
	consumerManager  ConsumerManager
	clusterRouter    ClusterRouter // nil in standalone mode
	schemaRegistry   *schema.Registry
	tenantAccountant *tenant.Accountant
	auditLogger      *audit.Logger
	authPolicy       *auth.Policy
	authEnabled      bool // true when JWT authentication is active
	// maxScheduleAhead is how far ahead an event may be scheduled (0: no
	// limit; see SetMaxScheduleAhead).
	maxScheduleAhead time.Duration
}

// DedupManager is the interface EventService uses for message-ID deduplication.
type DedupManager interface {
	// IsDuplicate reports whether messageID was already accepted at offset.
	IsDuplicate(messageID string, offset int64) (bool, error)
	// IsDuplicateBatch checks a batch of message IDs for duplicates.
	IsDuplicateBatch(messageIDs []string, offsets []int64) ([]bool, error)
	// RollbackBatch undoes dedup claims when the durable write that followed the
	// claim failed, so a client retry is not dropped as a spurious duplicate.
	RollbackBatch(messageIDs []string) error
}

// ConsumerManager is the interface EventService uses for subscribe/ack and offset reads.
type ConsumerManager interface {
	// Subscribe creates a subscription for the given request.
	Subscribe(request *types.SubscribeRequest) (*consumer.Subscription, error)
	// Ack acknowledges a delivery and advances the committed offset.
	Ack(request *types.AckRequest) error
	// GetCommittedOffset returns the group's committed offset for a partition.
	GetCommittedOffset(groupID string, partitionID int32) (int64, error)
	// LeaveGroup removes a member from a consumer group.
	LeaveGroup(groupID, memberID string) error
}

// ClusterRouter provides cluster-aware partition routing for EventService.
// When non-nil, the handler checks partition locality and leadership before processing.
type ClusterRouter interface {
	// IsLocalPartition reports whether partitionID is hosted on this node.
	IsLocalPartition(partitionID int32) bool
	// IsPartitionLeader reports whether this node is the leader for partitionID.
	IsPartitionLeader(partitionID int32) bool
	// PartitionHasLeader reports whether any node is known to lead partitionID.
	PartitionHasLeader(partitionID int32) bool
	// IsPartitionWritable reports whether this node may accept publishes for
	// partitionID now: it leads it and is not handing leadership over.
	IsPartitionWritable(partitionID int32) bool
	// GetPartitionEpoch returns the cluster leadership epoch for partitionID.
	GetPartitionEpoch(partitionID int32) int64
}

// GRPCStream adapts a gRPC bidi Subscribe stream to the delivery.Stream interface.
type GRPCStream struct {
	stream grpc.BidiStreamingServer[types.SubscribeRequest, types.Delivery]
	// sendMu serializes Send: first deliveries and retries come from different
	// goroutines, and a gRPC stream allows only one sender at a time.
	sendMu sync.Mutex
}

// Send sends a delivery message to the subscriber over the gRPC stream.
func (s *GRPCStream) Send(delivery *delivery.DeliveryMessage) error {
	s.sendMu.Lock()
	defer s.sendMu.Unlock()
	// Convert delivery.DeliveryMessage to types.Delivery
	return s.stream.Send(&types.Delivery{
		DeliveryId:   delivery.DeliveryID,
		Event:        delivery.Event,
		Attempt:      delivery.Attempt,
		AckTimeoutMs: delivery.AckTimeout,
		Batch:        delivery.Batch,
	})
}

// Recv receives a control message from the subscriber.
// Currently not implemented — control messages (flow-control credits, etc.)
// are handled via the separate Ack streaming endpoint.
func (s *GRPCStream) Recv() (*delivery.Control, error) {
	return nil, fmt.Errorf("control message streaming not implemented: use the Ack endpoint for credits and flow control")
}

// Context returns the underlying gRPC stream context.
func (s *GRPCStream) Context() context.Context {
	return s.stream.Context()
}

// NewEventServiceHandler creates an EventService handler with the given dependencies.
func NewEventServiceHandler(
	pm *partition.PartitionManager,
	dm DedupManager,
	cm ConsumerManager,
) *EventServiceHandler {
	return &EventServiceHandler{
		partitionManager: pm,
		dedupManager:     dm,
		consumerManager:  cm,
	}
}

// SetMaxScheduleAhead sets how far in the future an event may be scheduled
// (0: no limit).
func (h *EventServiceHandler) SetMaxScheduleAhead(limit time.Duration) {
	h.maxScheduleAhead = limit
}

// checkScheduleAhead refuses a schedule time further ahead than the limit.
func (h *EventServiceHandler) checkScheduleAhead(scheduleTs int64) error {
	if h.maxScheduleAhead <= 0 {
		return nil
	}
	// Converting an arbitrary Unix millisecond difference to nanoseconds
	// can wrap into the past and bypass the limit.
	if scheduleTs <= time.Now().UnixMilli()+h.maxScheduleAhead.Milliseconds() {
		return nil
	}
	return fmt.Errorf("schedule_ts exceeds this node's --max-schedule-ahead of %s", h.maxScheduleAhead)
}

// SetClusterRouter sets the cluster router for partition-aware request routing.
// When set, Publish/Subscribe will reject requests for non-local partitions.
func (h *EventServiceHandler) SetClusterRouter(router ClusterRouter) {
	h.clusterRouter = router
}

// SetSchemaRegistry sets the schema registry for publish validation.
func (h *EventServiceHandler) SetSchemaRegistry(r *schema.Registry) {
	h.schemaRegistry = r
}

// SetTenantAccountant sets the tenant resource accountant.
func (h *EventServiceHandler) SetTenantAccountant(a *tenant.Accountant) {
	h.tenantAccountant = a
}

// SetAuditLogger sets the audit logger for handler-level events.
func (h *EventServiceHandler) SetAuditLogger(l *audit.Logger) {
	h.auditLogger = l
}

// SetAuthPolicy sets the RBAC policy for topic-level authorization.
// Call this only when auth is enabled. When auth is disabled, leave
// authPolicy nil and authEnabled false so topic checks are skipped.
func (h *EventServiceHandler) SetAuthPolicy(p *auth.Policy) {
	h.authPolicy = p
	h.authEnabled = true
}

// checkTopicAuth is a thin wrapper around auth.CheckTopicPermission that skips
// the check entirely when auth is disabled (dev mode). When auth is enabled,
// a nil policy is treated as a misconfiguration and fails closed.
func (h *EventServiceHandler) checkTopicAuth(ctx context.Context, topic string, op string) error {
	if !h.authEnabled {
		return nil // auth disabled — allow all
	}
	return auth.CheckTopicPermission(ctx, topic, op, h.authPolicy)
}

// ensureClusterPartitionWritable validates that this node should accept writes
// for the target partition when running in cluster mode or under active splits.
func (h *EventServiceHandler) ensureClusterPartitionWritable(partitionID int32) error {
	if err := h.ensureClusterPartitionLed(partitionID); err != nil {
		return err
	}
	return h.ensurePublishAllowed(partitionID)
}

// ensurePublishAllowed is the final check before a publish appends. The
// caller has already announced the publish with Partition.BeginPublish, which
// is what makes a refusal here definitive for a leadership handoff.
func (h *EventServiceHandler) ensurePublishAllowed(partitionID int32) error {
	if p, err := h.partitionManager.GetInternalPartition(partitionID); err == nil && p.GetReplayError() != nil {
		return status.Errorf(codes.Unavailable, "partition %d recovery failed: %v", partitionID, p.GetReplayError())
	}
	if h.clusterRouter != nil && !h.clusterRouter.IsPartitionWritable(partitionID) {
		return status.Errorf(codes.Unavailable,
			"partition %d does not take publishes on this node now: its leadership is moving, or this node cannot reach enough of its replicas; retry against the partition leader", partitionID)
	}
	return nil
}

// ensureClusterPartitionLed validates that this node leads the partition, for
// requests that read from it as well as for writes.
func (h *EventServiceHandler) ensureClusterPartitionLed(partitionID int32) error {
	if h.partitionManager.IsSplitting(partitionID) {
		return status.Errorf(codes.Unavailable,
			"partition %d is undergoing split, retry later", partitionID)
	}

	if h.clusterRouter == nil {
		return nil
	}

	if !h.clusterRouter.PartitionHasLeader(partitionID) {
		// A new cluster has not assigned leaders yet, or the leader was lost
		// and its replacement is not elected. Either way it passes by itself.
		return status.Errorf(codes.Unavailable,
			"partition %d has no leader yet; retry", partitionID)
	}

	if !h.clusterRouter.IsLocalPartition(partitionID) {
		return status.Errorf(codes.Unavailable,
			"partition %d is not owned by this node; retry against the partition leader", partitionID)
	}

	if !h.clusterRouter.IsPartitionLeader(partitionID) {
		return status.Errorf(codes.FailedPrecondition,
			"partition %d is local but this node is not the leader; retry against the partition leader", partitionID)
	}

	// Epoch fencing: reject writes if local partition epoch is behind cluster epoch.
	// This prevents a split-brain scenario where an old leader hasn't realized
	// it was demoted and continues accepting writes.
	clusterEpoch := h.clusterRouter.GetPartitionEpoch(partitionID)
	localEpoch := h.partitionManager.GetPartitionEpoch(partitionID)
	if localEpoch < clusterEpoch {
		return status.Errorf(codes.FailedPrecondition,
			"partition %d epoch mismatch: local=%d cluster=%d; possible stale leader, retry", partitionID, localEpoch, clusterEpoch)
	}
	// The other way round, the partition has taken the epoch of a newer
	// leader than the cluster's records on this node show. The records are
	// what is behind: this node was replaced, heard it from the partition's
	// other replicas, and has not heard it from the cluster yet, which can
	// take as long as the node stays cut off from where those records are
	// kept. It does not lead, and says so in the words that send a client to
	// look for the node that does.
	if localEpoch > clusterEpoch {
		return status.Errorf(codes.FailedPrecondition,
			"partition %d has a newer leader than this node's records of the cluster show (epoch %d here, %d there); retry against the partition leader", partitionID, localEpoch, clusterEpoch)
	}

	return nil
}

// ensureSubscriptionServed returns an error once this node has stopped
// leading the partition of a subscription it accepted.
//
// Deliveries are made by the partition's leader. A subscription left open on a
// node that no longer leads would wait there for good while the events are
// delivered, or wait to be, on another node; ending it sends the consumer to
// look for the node that leads now.
func (h *EventServiceHandler) ensureSubscriptionServed(p *partition.Partition) error {
	if h.clusterRouter == nil {
		return nil
	}
	if err := h.ensureClusterPartitionLed(p.ID); err != nil {
		return err
	}
	if !p.IsLeader() {
		// Stepped down for a newer leader that the cluster's records on this
		// node do not show yet.
		return status.Errorf(codes.FailedPrecondition,
			"partition %d is local but this node is not the leader any more; retry against the partition leader", p.ID)
	}
	return nil
}

func principal(ctx context.Context) string {
	if claims, ok := auth.ClaimsFromContext(ctx); ok {
		return claims.Subject
	}
	return ""
}
