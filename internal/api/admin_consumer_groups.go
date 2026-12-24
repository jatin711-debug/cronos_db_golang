package api

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/internal/consumer"
	"github.com/jatin711-debug/cronos_db_golang/internal/partition"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// groupDeletionWait is how long a deletion waits for the replicas to confirm
// it. They are told of it on the leader's next maintenance tick.
const groupDeletionWait = 5 * time.Second

// ledPartition returns a partition for a request that only its leader serves.
func (h *AdminServiceHandler) ledPartition(id int32) (*partition.Partition, error) {
	if id < 0 {
		return nil, status.Errorf(codes.InvalidArgument, "partition_id must not be negative (got %d)", id)
	}
	p, err := h.pm.GetInternalPartition(id)
	if err != nil || !p.IsLeader() {
		return nil, notLeading(id)
	}
	return p, nil
}

func notLeading(id int32) error {
	return status.Errorf(codes.FailedPrecondition, "this node does not lead partition %d; ask the node that does (cronos-admin admin topology)", id)
}

// DeleteConsumerGroup deletes a consumer group on one partition that this node
// leads, or on all of them, and waits a moment for their replicas.
func (h *AdminServiceHandler) DeleteConsumerGroup(ctx context.Context, req *types.DeleteConsumerGroupRequest) (*types.DeleteConsumerGroupResponse, error) {
	if err := h.checkAdmin(ctx); err != nil {
		return nil, err
	}
	group := req.GetGroupId()
	if err := consumer.ValidateGroupID(group); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	var partitions []*partition.Partition
	if req.PartitionId != nil {
		p, err := h.ledPartition(req.GetPartitionId())
		if err != nil {
			return nil, err
		}
		partitions = append(partitions, p)
	} else {
		for _, p := range h.pm.ListPartitions() {
			if p.IsLeader() {
				partitions = append(partitions, p)
			}
		}
	}
	// Refused on every partition if it is on one, rather than halfway.
	for _, p := range partitions {
		if p.HasConsumers(group) {
			return nil, status.Errorf(codes.FailedPrecondition, "partition %d: %v", p.ID, partition.ErrGroupConnected)
		}
	}

	ctx, cancel := context.WithTimeout(ctx, groupDeletionWait)
	defer cancel()
	unconfirmed := make([][]string, len(partitions))
	errs := make([]error, len(partitions))
	var wg sync.WaitGroup
	for i, p := range partitions {
		wg.Go(func() { unconfirmed[i], errs[i] = p.DeleteConsumerGroup(ctx, group) })
	}
	wg.Wait()

	resp := &types.DeleteConsumerGroupResponse{}
	for i, p := range partitions {
		switch {
		case errs[i] == nil:
			resp.Partitions = append(resp.Partitions, &types.DeletedGroupPartition{PartitionId: p.ID, UnconfirmedReplicas: unconfirmed[i]})
		case errors.Is(errs[i], consumer.ErrGroupNotFound):
		case errors.Is(errs[i], partition.ErrNotPartitionLeader):
			return nil, notLeading(p.ID)
		case errors.Is(errs[i], partition.ErrGroupConnected):
			return nil, status.Errorf(codes.FailedPrecondition, "partition %d: %v", p.ID, errs[i])
		default:
			return nil, status.Errorf(codes.Internal, "partition %d: %v", p.ID, errs[i])
		}
	}
	if len(resp.Partitions) == 0 {
		return nil, status.Errorf(codes.NotFound, "consumer group %q is on none of the partitions asked for", group)
	}
	h.logger.Info("consumer group deleted", slog.String("group", group), slog.Int("partitions", len(resp.Partitions)))
	return resp, nil
}
