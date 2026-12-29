package api

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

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

func deadLetterSummary(p *partition.Partition, e *delivery.DLQEntry) *types.DeadLetter {
	return &types.DeadLetter{
		Retrying:       p.Dispatcher != nil && p.Dispatcher.Redelivering(e),
		Id:             e.ID(),
		PartitionId:    e.PartitionID,
		Offset:         e.Event.GetOffset(),
		MessageId:      e.Event.GetMessageId(),
		Topic:          e.Event.GetTopic(),
		ConsumerGroup:  e.Group(),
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
		if group := req.GetConsumerGroup(); group != "" && e.Group() != group {
			return false
		}
		resp.DeadLetters = append(resp.DeadLetters, deadLetterSummary(p, e))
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
	return &types.GetDeadLetterResponse{DeadLetter: deadLetterSummary(p, e), Payload: e.Event.GetPayload(), Meta: e.Event.GetMeta()}, nil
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

// RetryDeadLetters has dead letters delivered to their consumer groups again. It
// returns when they are queued for that.
func (h *AdminServiceHandler) RetryDeadLetters(ctx context.Context, req *types.RetryDeadLettersRequest) (*types.RetryDeadLettersResponse, error) {
	selected := req.GetSelect()
	p, release, err := h.deadLetterPartition(ctx, selected.GetPartitionId())
	if err != nil {
		return nil, err
	}
	defer release()
	if err := checkSelection(selected); err != nil {
		return nil, err
	}
	if p.Dispatcher == nil {
		return nil, status.Errorf(codes.FailedPrecondition, "partition %d delivers nothing", p.ID)
	}
	resp := &types.RetryDeadLettersResponse{}
	groups := make(map[string]struct{})
	retry := func(e *delivery.DLQEntry) bool {
		if resp.More {
			return false
		}
		if _, resp.More = p.Dispatcher.RedeliverDeadLetter(e); resp.More {
			return false
		}
		resp.Retrying++
		groups[e.Group()] = struct{}{}
		return true
	}
	if selected.GetAll() {
		started := time.Now().UnixMilli()
		cursor, done := types.DeadLetterCursor{}, false
		for err == nil && !done && !resp.More && ctx.Err() == nil {
			cursor, done, err = p.DLQ.List(cursor, maxDeadLetterPage, func(e *delivery.DLQEntry) bool {
				group := selected.GetConsumerGroup()
				return e.FailedAt <= started && (group == "" || e.Group() == group) && retry(e)
			})
		}
	} else {
		once := slices.Clone(selected.GetIds())
		slices.Sort(once)
		for _, id := range slices.Compact(once) {
			var e *delivery.DLQEntry
			if e, err = p.DLQ.Find(id); errors.Is(err, delivery.ErrDeadLetterNotFound) {
				err = nil
				continue
			}
			if err != nil {
				break
			}
			retry(e)
		}
	}
	if resp.Retrying > 0 {
		h.logger.Info("dead letters are being retried", slog.Int("partition", int(p.ID)), slog.Int("count", int(resp.Retrying)), slog.String("group", selected.GetConsumerGroup()))
	}
	if _, moved := h.ledPartition(p.ID); moved != nil {
		// Whoever leads now has not been asked.
		p.Dispatcher.StopRedeliveries()
		return nil, moved
	}
	if err = cmp.Or(err, ctx.Err()); err != nil {
		return nil, status.Errorf(codes.Internal, "%d dead letters are being retried; the others could not be read: %v", resp.Retrying, err)
	}
	for group := range groups {
		if !p.HasConsumers(group) {
			resp.GroupsWithoutConsumers = append(resp.GroupsWithoutConsumers, group)
		}
	}
	slices.Sort(resp.GroupsWithoutConsumers)
	return resp, nil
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
	if _, moved := h.ledPartition(p.ID); moved != nil {
		// Whoever leads now keeps those it had not heard of.
		return nil, moved
	}
	return &types.DeleteDeadLettersResponse{Deleted: int32(deleted)}, nil
}
