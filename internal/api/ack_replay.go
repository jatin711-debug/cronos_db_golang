package api

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/jatin711-debug/cronos_db_golang/internal/consumer"
	"github.com/jatin711-debug/cronos_db_golang/internal/partition"
	"github.com/jatin711-debug/cronos_db_golang/internal/replay"
	"github.com/jatin711-debug/cronos_db_golang/internal/tracing"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"github.com/jatin711-debug/cronos_db_golang/pkg/utils"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Ack handles streaming ack requests
func (h *EventServiceHandler) Ack(stream types.EventService_AckServer) error {
	ctx, span := tracing.StartSpan(stream.Context(), "Ack")
	if span != nil {
		defer span.End()
	}
	_ = ctx

	if h.consumerManager == nil {
		return status.Error(codes.Unavailable, "consumer manager not initialized on this node")
	}

	// Acks are read ahead of processing. Recording a completion is a durable
	// write, so everything that queues up behind one write is committed
	// together by the next instead of paying for an fsync each. The credits
	// of an acknowledged delivery go back as it is read, so that more acks can
	// queue up: a consumer whose window is small would otherwise have nothing
	// more to acknowledge until the write had finished.
	incoming := make(chan *types.AckRequest, maxAckBatch)
	recvErr := make(chan error, 1)
	subject := principal(stream.Context())
	go func() {
		defer close(incoming)
		for {
			req, err := stream.Recv()
			if err != nil {
				recvErr <- err
				return
			}
			h.releaseAckedCredits(stream.Context(), subject, req)
			select {
			case incoming <- req:
			case <-stream.Context().Done():
				recvErr <- stream.Context().Err()
				return
			}
		}
	}()

	batch := make([]*types.AckRequest, 0, maxAckBatch)
	for {
		var first *types.AckRequest
		select {
		case req, ok := <-incoming:
			if !ok {
				return <-recvErr
			}
			first = req
		case <-stream.Context().Done():
			// The node is being stopped. Receiving does not end by itself then.
			return stream.Context().Err()
		}
		batch = append(batch[:0], first)
	fill:
		for len(batch) < maxAckBatch {
			select {
			case req, ok := <-incoming:
				if !ok {
					break fill
				}
				batch = append(batch, req)
			default:
				break fill
			}
		}
		for _, resp := range h.processAcks(ctx, batch) {
			if err := stream.Send(resp); err != nil {
				return err
			}
		}
	}
}

// maxAckBatch bounds how many acks of one stream share a durable commit.
const maxAckBatch = 256

// validateAck checks that an ack names a delivery that is on its way to the
// caller, and that the caller may still read its topic. It returns the
// partition, the consumer group and the records of the delivery.
func (h *EventServiceHandler) validateAck(ctx context.Context, subject string, req *types.AckRequest) (*partition.Partition, string, []*types.Event, error) {
	// The ID is <group>:<partition>:<subscription>-<offset>, and the names may
	// contain colons: the partition is the one that knows the delivery.
	parts := strings.Split(req.GetDeliveryId(), ":")
	refusal := fmt.Errorf("invalid delivery ID")
	for i := 1; i < len(parts)-1; i++ {
		pid, err := strconv.ParseInt(parts[i], 10, 32)
		if err != nil {
			continue
		}
		p, err := h.partitionManager.GetInternalPartition(int32(pid))
		if err == nil {
			var group, topic string
			var events []*types.Event
			group, topic, events, err = p.Dispatcher.ValidateAck(req.DeliveryId, subject, req.NextOffset, req.Success)
			if err == nil {
				if err := h.checkTopicAuth(ctx, topic, "subscribe"); err != nil {
					return nil, "", nil, err
				}
				return p, group, events, nil
			}
		}
		refusal = err
	}
	return nil, "", nil, refusal
}

// releaseAckedCredits gives back the credits of the delivery an ack names as
// soon as the ack is read, if it is one that will be recorded: the consumer
// is done with the delivery, and its next window can be on its way while the
// completions before it are written to disk (see
// delivery.Dispatcher.ReleaseAckedCredits).
func (h *EventServiceHandler) releaseAckedCredits(ctx context.Context, subject string, req *types.AckRequest) {
	if !req.GetSuccess() {
		return
	}
	if p, _, _, err := h.validateAck(ctx, subject, req); err == nil {
		p.Dispatcher.ReleaseAckedCredits(req.DeliveryId)
	}
}

// processAcks validates a run of acks from one stream, records the successful
// ones with one durable write per partition, and returns a response for each
// ack in order.
func (h *EventServiceHandler) processAcks(ctx context.Context, acks []*types.AckRequest) []*types.AckResponse {
	type ackState struct {
		partition *partition.Partition
		group     string
		events    []*types.Event
		err       error
	}
	states := make([]ackState, len(acks))
	successes := make(map[int32][]int) // partition ID -> indexes of acks to record

	subject := principal(ctx)
	for i, req := range acks {
		state := &states[i]
		p, group, events, err := h.validateAck(ctx, subject, req)
		if err != nil {
			state.err = err
			continue
		}
		state.partition, state.group, state.events = p, group, events
		if req.Success {
			successes[p.ID] = append(successes[p.ID], i)
		}
	}

	for pid, indexes := range successes {
		commits := make([]consumer.DeliveryCommit, len(indexes))
		for j, i := range indexes {
			commits[j] = consumer.DeliveryCommit{GroupID: states[i].group, Events: states[i].events}
		}
		for j, err := range states[indexes[0]].partition.ConsumerGroup.CommitDeliveries(pid, commits) {
			states[indexes[j]].err = err
		}
	}

	responses := make([]*types.AckResponse, len(acks))
	for i, req := range acks {
		state := &states[i]
		if state.err == nil {
			state.err = state.partition.Dispatcher.HandleAck(req.DeliveryId, req.Success, req.NextOffset)
		}
		if state.err != nil {
			responses[i] = &types.AckResponse{Success: false, Error: state.err.Error()}
			continue
		}
		committed, _ := state.partition.ConsumerGroup.GetCommittedOffset(state.group, state.partition.ID)
		responses[i] = &types.AckResponse{Success: true, CommittedOffset: committed}
	}
	return responses
}

// minReplaySpeed bounds the pause of a replay at speed s, 10 ms / s between
// events, to 10 s. A speed of 1e-9 asked for months.
const minReplaySpeed = 0.001

// Replay handles replay requests
func (h *EventServiceHandler) Replay(req *types.ReplayRequest, stream types.EventService_ReplayServer) error {
	if req.GetTopic() == "" {
		return status.Error(codes.InvalidArgument, "topic is required")
	}
	if speed := req.GetSpeed(); speed != 0 && (!(speed >= minReplaySpeed) || math.IsInf(speed, 1)) {
		return status.Errorf(codes.InvalidArgument, "speed must be 0 (as fast as possible) or at least %g", minReplaySpeed)
	}
	// Topic-level authorization: Replay reads full partition history, so it
	// requires at least subscribe permission on the topic. Skipped when auth is
	// disabled (checkTopicAuth is a no-op then).
	if err := h.checkTopicAuth(stream.Context(), req.GetTopic(), "subscribe"); err != nil {
		return err
	}

	// Get partition
	partitionID := req.GetPartitionId()
	if partitionID < 0 {
		return fmt.Errorf("partition_id is required for replay")
	}

	// Follower reads: if enabled, allow replay on any node that has the partition,
	// not just the leader. This offloads read traffic from leaders.
	if h.clusterRouter != nil {
		if !h.clusterRouter.IsLocalPartition(partitionID) {
			return status.Errorf(codes.Unavailable,
				"partition %d is not owned by this node", partitionID)
		}
		// If follower reads disabled, require leader
		if !h.clusterRouter.IsPartitionLeader(partitionID) {
			if !h.partitionManager.FollowerReadsEnabled() {
				return status.Errorf(codes.FailedPrecondition,
					"partition %d is not leader; follower reads not enabled", partitionID)
			}
		}
	}

	partitionInternal, err := h.partitionManager.GetInternalPartition(partitionID)
	if err != nil {
		return fmt.Errorf("get partition %d: %w", partitionID, err)
	}

	// Create replay engine for this partition's WAL
	replayEngine := replay.NewReplayEngine(partitionInternal.Wal)

	// Create replay request
	replayReq := &replay.ReplayRequest{
		Topic:          req.GetTopic(),
		PartitionID:    partitionID,
		StartTS:        req.GetStartTs(),
		EndTS:          req.GetEndTs(),
		StartOffset:    req.GetStartOffset(),
		Count:          req.GetCount(),
		ConsumerGroup:  req.GetConsumerGroup(),
		SubscriptionID: req.GetSubscriptionId(),
		Speed:          req.GetSpeed(),
	}

	// Create channel for replay events. It has no buffer: the engine reads the log
	// a chunk at a time, and events queued here would be held on top of that chunk.
	eventCh := make(chan *replay.ReplayEvent)

	// Start replay in goroutine
	errCh := make(chan error, 1)
	utils.GoSafe("replay-stream", func() {
		errCh <- replayEngine.ReplayStream(stream.Context(), replayReq, eventCh)
	})

	// Stream events to client
	for event := range eventCh {
		replayEvent := &types.ReplayEvent{
			Event:        event.Event,
			ReplayOffset: event.ReplayOffset,
		}
		if err := partitionInternal.WithActiveEvent(replayEvent.Event, func(e *types.Event) error { replayEvent.Event = e; return stream.Send(replayEvent) }); err != nil {
			return fmt.Errorf("send replay event: %w", err)
		}
	}

	// Check for replay errors
	if err := <-errCh; err != nil {
		return fmt.Errorf("replay: %w", err)
	}

	return nil
}
