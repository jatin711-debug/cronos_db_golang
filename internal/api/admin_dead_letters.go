package api

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/jatin711-debug/cronos_db_golang/internal/delivery"
	"github.com/jatin711-debug/cronos_db_golang/internal/partition"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	defaultDeadLetterPage = 100
	maxDeadLetterPage     = 1000
)

// deadLetterPartition returns the partition of a request about dead letters,
// which its leader serves: a follower's copy can lag, and what is removed from
// it would come back. The caller calls release when it is done.
func (h *AdminServiceHandler) deadLetterPartition(ctx context.Context, id int32) (p *partition.Partition, release func(), err error) {
	if err := h.checkAdmin(ctx); err != nil {
		return nil, nil, err
	}
	p, err = h.ledPartition(id)
	if err != nil {
		return nil, nil, err
	}
	if !p.HoldStores() {
		return nil, nil, status.Errorf(codes.Unavailable, "partition %d is closing; retry", id)
	}
	if p.DLQ == nil {
		p.ReleaseStores()
		return nil, nil, status.Errorf(codes.FailedPrecondition, "partition %d has no dead-letter queue", id)
	}
	return p, p.ReleaseStores, nil
}

func deadLetterError(err error) error {
	if errors.Is(err, delivery.ErrDeadLetterNotFound) {
		return status.Error(codes.NotFound, err.Error())
	}
	return status.Error(codes.Internal, err.Error())
}

func deadLetterSummary(e *delivery.DLQEntry) *types.DeadLetter {
	return &types.DeadLetter{
		Id:             e.ID(),
		PartitionId:    e.PartitionID,
		Offset:         e.Event.GetOffset(),
		MessageId:      e.Event.GetMessageId(),
		Topic:          e.Event.GetTopic(),
		ConsumerGroup:  e.ConsumerGroup,
		Subscriber:     e.Subscriber,
		Attempts:       e.Attempts,
		LastError:      e.LastError,
		FailedAtUnixMs: e.FailedAt,
		ScheduleTs:     e.Event.GetScheduleTs(),
		PayloadBytes:   int64(len(e.Event.GetPayload())),
	}
}

// ListDeadLetters returns a page of a partition's dead letters, oldest first.
func (h *AdminServiceHandler) ListDeadLetters(ctx context.Context, req *types.ListDeadLettersRequest) (*types.ListDeadLettersResponse, error) {
	p, release, err := h.deadLetterPartition(ctx, req.GetPartitionId())
	if err != nil {
		return nil, err
	}
	defer release()
	limit := int(req.GetPageSize())
	switch {
	case limit < 0:
		return nil, status.Error(codes.InvalidArgument, "page_size must not be negative")
	case limit == 0:
		limit = defaultDeadLetterPage
	}
	limit = min(limit, maxDeadLetterPage)
	var cursor types.DeadLetterCursor
	if token := req.GetPageToken(); token != "" {
		if n, err := fmt.Sscanf(token, "%d.%d", &cursor.Segment, &cursor.Position); n != 2 || err != nil || cursor.Segment < 0 || cursor.Position < 0 {
			return nil, status.Errorf(codes.InvalidArgument, "page_token %q did not come from this request", token)
		}
	}
	resp := &types.ListDeadLettersResponse{}
	next, done, err := p.DLQ.List(cursor, limit, func(e *delivery.DLQEntry) bool {
		if group := req.GetConsumerGroup(); group != "" && e.ConsumerGroup != group {
			return false
		}
		resp.DeadLetters = append(resp.DeadLetters, deadLetterSummary(e))
		return true
	})
	if err != nil {
		return nil, deadLetterError(err)
	}
	if !done {
		resp.NextPageToken = fmt.Sprintf("%d.%d", next.Segment, next.Position)
	}
	return resp, nil
}

// GetDeadLetter returns one dead letter with its payload.
func (h *AdminServiceHandler) GetDeadLetter(ctx context.Context, req *types.GetDeadLetterRequest) (*types.GetDeadLetterResponse, error) {
	p, release, err := h.deadLetterPartition(ctx, req.GetPartitionId())
	if err != nil {
		return nil, err
	}
	defer release()
	e, err := p.DLQ.Find(req.GetId())
	if err != nil {
		return nil, deadLetterError(err)
	}
	return &types.GetDeadLetterResponse{DeadLetter: deadLetterSummary(e), Payload: e.Event.GetPayload(), Meta: e.Event.GetMeta()}, nil
}

// checkSelection refuses a selection that names nothing, or two things.
func checkSelection(s *types.SelectDeadLetters) error {
	switch ids := len(s.GetIds()); {
	case s.GetAll() && ids > 0:
		return status.Error(codes.InvalidArgument, "give either ids or all")
	case !s.GetAll() && ids == 0:
		return status.Error(codes.InvalidArgument, "give the ids of the dead letters, or all")
	case !s.GetAll() && s.GetConsumerGroup() != "":
		return status.Error(codes.InvalidArgument, "consumer_group goes with all; ids name dead letters by themselves")
	case ids > maxDeadLetterPage:
		return status.Errorf(codes.InvalidArgument, "at most %d ids", maxDeadLetterPage)
	}
	return nil
}

// DeleteDeadLetters removes dead letters for good. The replicas follow.
func (h *AdminServiceHandler) DeleteDeadLetters(ctx context.Context, req *types.DeleteDeadLettersRequest) (*types.DeleteDeadLettersResponse, error) {
	selected := req.GetSelect()
	p, release, err := h.deadLetterPartition(ctx, selected.GetPartitionId())
	if err != nil {
		return nil, err
	}
	defer release()
	if err := checkSelection(selected); err != nil {
		return nil, err
	}
	var deleted int
	if selected.GetAll() {
		deleted, err = p.DLQ.DeleteAll(selected.GetConsumerGroup())
	} else {
		deleted, err = p.DLQ.Delete(selected.GetIds())
	}
	if deleted > 0 {
		h.logger.Info("dead letters deleted", slog.Int("partition", int(p.ID)), slog.Int("count", deleted), slog.String("group", selected.GetConsumerGroup()))
	}
	if err != nil {
		return nil, status.Errorf(codes.Internal, "%d dead letters were deleted, and then: %v", deleted, err)
	}
	return &types.DeleteDeadLettersResponse{Deleted: int32(deleted)}, nil
}
