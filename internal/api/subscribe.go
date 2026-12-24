package api

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/internal/consumer"
	"github.com/jatin711-debug/cronos_db_golang/internal/delivery"
	"github.com/jatin711-debug/cronos_db_golang/internal/partition"
	"github.com/jatin711-debug/cronos_db_golang/internal/tracing"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Subscribe handles streaming subscription
func (h *EventServiceHandler) Subscribe(stream grpc.BidiStreamingServer[types.SubscribeRequest, types.Delivery]) error {
	ctx, span := tracing.StartSpan(stream.Context(), "Subscribe")
	if span != nil {
		defer span.End()
	}
	_ = ctx

	if h.consumerManager == nil {
		return status.Error(codes.Unavailable, "consumer manager not initialized on this node")
	}

	// Receive subscription request
	req, err := stream.Recv()
	if err != nil {
		return err
	}

	if req.GetTopic() == "" {
		return status.Error(codes.InvalidArgument, "topic is required")
	}
	if err := consumer.ValidateGroupID(req.GetConsumerGroup()); err != nil {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	if err := consumer.ValidateMemberID(req.GetSubscriptionId()); err != nil {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	// Topic-level authorization
	if err := h.checkTopicAuth(ctx, req.GetTopic(), "subscribe"); err != nil {
		return err
	}

	// Handle partition auto-assignment
	partitionID := req.GetPartitionId()
	if partitionID < 0 {
		// Compute partition first so cluster checks do not trigger remote auto-creation.
		partitionID = h.partitionManager.GetPartitionIDForTopic(req.GetTopic())
	}

	if err := h.ensureClusterPartitionLed(partitionID); err != nil {
		return err
	}

	if req.GetPartitionId() < 0 {
		// Ensure local state exists for auto-assigned partition.
		partitionInfo, err := h.partitionManager.GetPartitionForTopic(req.GetTopic())
		if err != nil {
			return fmt.Errorf("auto-assign partition for topic %s: %w", req.GetTopic(), err)
		}
		partitionID = partitionInfo.ID
	}

	// Get internal partition
	partitionInternal, err := h.partitionManager.GetInternalPartition(partitionID)
	if err != nil {
		return fmt.Errorf("get partition %d: %w", partitionID, err)
	}

	cm := partitionInternal.ConsumerGroup
	// Get consumer group offset
	startOffset, err := cm.GetCommittedOffset(req.GetConsumerGroup(), partitionID)
	if err != nil {
		startOffset = -1 // Start from beginning if no offset
	}

	// Create subscription ID
	subID := fmt.Sprintf("%s:%d:%s", req.GetConsumerGroup(), partitionID, req.GetSubscriptionId())

	// The credit limit the subscriber asks for; without one the dispatcher
	// gives it the node's --max-credits.
	maxCredits := max(0, req.GetMaxBufferSize())
	if maxCredits > 50000 {
		maxCredits = 50000 // Hard cap to prevent memory abuse
	}

	// Create subscription object for dispatcher
	subscription := &delivery.Subscription{
		ID:            subID,
		ConsumerGroup: req.GetConsumerGroup(),
		Partition:     &types.Partition{ID: int32(partitionID)},
		NextOffset:    max(0, startOffset),
		Topic:         req.GetTopic(),
		Subject:       principal(ctx),
		MaxCredits:    maxCredits,
		CreatedTS:     time.Now().UnixMilli(),
		Stream:        &GRPCStream{stream: stream},
	}

	// The live scheduler can dispatch as soon as the subscription is visible.
	// Create its group first so an immediate ACK can record completion. Joining
	// under the registration lock also rejects duplicate IDs before changing an
	// existing member. Use the resolved partition for server-assigned requests.
	joinGroup := func() error {
		if err := cm.JoinGroup(req.GetConsumerGroup(), req.GetSubscriptionId(), "", req.GetTopic(), partitionID); err != nil {
			return fmt.Errorf("create consumer group: %w", err)
		}
		// Tell the consumer that it is subscribed. Without this it hears
		// nothing until there is something to deliver. An error means that it
		// has gone, which the stream's context says as well.
		_ = stream.SendHeader(nil)
		return nil
	}
	if partitionInternal.Dispatcher != nil {
		if err := partitionInternal.Dispatcher.SubscribeWithInit(subscription, joinGroup); err != nil {
			return groupStatus(fmt.Errorf("register subscription: %w", err))
		}
		// Ensure cleanup on disconnect
		defer func() {
			if err := partitionInternal.Dispatcher.Unsubscribe(subID); err != nil {
				// Log but don't fail - subscription may already be cleaned up
				slog.Warn("Failed to unsubscribe", "subscription_id", subID, "error", err)
			}
		}()
	} else if err := joinGroup(); err != nil {
		return groupStatus(err)
	}
	defer func() {
		if err := cm.LeaveGroup(req.GetConsumerGroup(), req.GetSubscriptionId()); err != nil {
			slog.Warn("Failed to leave consumer group", "group", req.GetConsumerGroup(), "member", req.GetSubscriptionId(), "error", err)
		}
	}()

	origin := max(int64(0), startOffset)
	if req.GetStartOffset() >= 0 {
		origin = max(origin, req.GetStartOffset())
	}
	return h.redriveRetained(stream.Context(), partitionInternal, subscription, origin)
}

// endedStatus says why the dispatcher ended a subscription.
func endedStatus(sub *delivery.Subscription) error {
	err := sub.EndReason()
	if errors.Is(err, delivery.ErrStreamStalled) {
		return status.Errorf(codes.ResourceExhausted, "subscription ended: %v", err)
	}
	return status.Errorf(codes.Unavailable, "subscription ended: %v", err)
}

// groupStatus gives a refused consumer group the status code that says why.
func groupStatus(err error) error {
	switch {
	case errors.Is(err, consumer.ErrInvalidGroup):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, consumer.ErrTooManyGroups):
		return status.Error(codes.ResourceExhausted, err.Error())
	}
	return err
}

const (
	// redriveBatchEvents is how many WAL records one redrive step offers.
	redriveBatchEvents = 512
	// redriveBatchBytes is how many bytes of them one step may read: events are
	// megabytes each, and 512 of them at once is gigabytes.
	redriveBatchBytes = 4 << 20
	// redriveBlockedWait bounds the wait for credits when no ack arrives.
	redriveBlockedWait = 250 * time.Millisecond
	// redriveSweepInterval and redriveSweepEvents pace the background sweep.
	redriveSweepInterval = 500 * time.Millisecond
	redriveSweepEvents   = 256
	// servedCheckInterval is how often an open subscription checks that this
	// node still leads its partition.
	servedCheckInterval = 250 * time.Millisecond
)

// redriveRetained delivers retained WAL records to one subscription's consumer
// group until ctx ends. Live events normally arrive through the scheduler; this
// covers everything that path could not hand over. It has three sources, in
// priority order:
//
//  1. ranges the dispatcher queued for redrive (flow control, a full worker
//     queue, an abandoned or failed delivery), re-read as soon as they are
//     reported;
//  2. the backlog that existed when the subscription started, read once at
//     the pace the group's credits allow (later events are the live path's);
//  3. a slow sweep from the group's first incomplete offset, as a safety net
//     for anything the first two did not cover.
//
// Only due records of the subscribed topic are eligible, and the dispatcher
// skips records already completed or in flight for the group.
//
// Nothing is read beyond what may be delivered (Partition.DeliverableThrough):
// the end of the log can hold entries that are not on enough replicas yet, or
// never will be. What is left of a range waits until they are.
//
// It also ends the subscription when the dispatcher has given it up, because
// its consumer stopped reading. The handler's return is what ends a send that
// waits for such a consumer: gRPC ends the stream then.
func (h *EventServiceHandler) redriveRetained(ctx context.Context, p *partition.Partition, sub *delivery.Subscription, origin int64) error {
	group, topic := sub.ConsumerGroup, sub.Topic
	requests := p.Dispatcher.RegisterRedrive(group)
	defer p.Dispatcher.UnregisterRedrive(requests)

	// offer hands the group [from, to], as far as one batch of the log reads
	// it: next is where the range goes on from. blocked means flow control held
	// some of it back and the same range must be offered again.
	var cached []*types.Event
	cachedFrom, cachedTo, cachedNext := int64(-1), int64(-1), int64(-1)
	offer := func(from, to int64) (next int64, blocked bool, err error) {
		if from != cachedFrom || to != cachedTo {
			cuts := uint64(0)
			if p.ConsumerGroup != nil {
				cuts = p.ConsumerGroup.LogCuts(p.ID)
			}
			events, err := p.Wal.ReadEventsWithin(from, to, redriveBatchBytes)
			if err != nil {
				return from, false, status.Errorf(codes.Internal, "replay retained events: %v", err)
			}
			cached, cachedFrom, cachedTo, cachedNext = events, from, to, to+1
			if len(events) > 0 {
				cachedNext = events[len(events)-1].Offset + 1
			}
			passOtherEntries(p, group, topic, events, cuts)
		}
		now := time.Now().UnixMilli()
		due := make([]*types.Event, 0, len(cached))
		for _, event := range cached {
			if event.Topic == topic && event.ScheduleTs <= now {
				due = append(due, event)
			}
		}
		_, blocked = p.Dispatcher.RedriveGroup(group, due)
		return cachedNext, blocked, nil
	}

	backlog := origin                   // next offset of the one-time backlog pass
	backlogEnd := p.Wal.GetLastOffset() // registered above, so later events are pushed or queued
	sweep := origin                     // next offset of the background sweep
	nextSweep := time.Now().Add(redriveSweepInterval)
	// retry holds the queued redrive ranges. They are worked through lowest
	// first, and each keeps its own progress: a range that joins below one
	// half done does not send the reader back over what it has already done.
	var retry delivery.OffsetRanges
	nextServedCheck := time.Now()

	for {
		if now := time.Now(); !now.Before(nextServedCheck) {
			if err := h.ensureSubscriptionServed(p); err != nil {
				return err
			}
			nextServedCheck = now.Add(servedCheckInterval)
		}
		for _, r := range requests.Take() {
			low, high := max(r.Low, origin), r.High
			// A range wholly inside the unread backlog is covered by that pass.
			if covered := low >= backlog && high <= backlogEnd; low <= high && !covered {
				retry.Add(low, high)
			}
		}

		deliverable := p.DeliverableThrough()
		end := min(p.Wal.GetLastOffset(), deliverable)
		first, retrying := retry.First()
		retryTo := min(first.Low+redriveBatchEvents-1, first.High, deliverable)
		backlogTo := min(backlog+redriveBatchEvents-1, backlogEnd, deliverable)
		var wait time.Duration
		switch {
		case retrying && first.Low <= retryTo:
			next, blocked, err := offer(first.Low, retryTo)
			if err != nil {
				return err
			}
			if blocked {
				wait = redriveBlockedWait
			} else {
				retry.RemoveBelow(next)
			}
		case backlog <= backlogTo:
			next, blocked, err := offer(backlog, backlogTo)
			if err != nil {
				return err
			}
			if blocked {
				wait = redriveBlockedWait
			} else {
				backlog = next
			}
		default:
			if now := time.Now(); now.Before(nextSweep) {
				wait = nextSweep.Sub(now)
			} else {
				nextSweep = now.Add(redriveSweepInterval)
				floor := origin
				if committed, err := p.ConsumerGroup.GetCommittedOffset(group, p.ID); err == nil {
					floor = max(floor, committed)
				}
				if sweep < floor || sweep > end {
					sweep = floor
				}
				if sweep <= end {
					to := min(sweep+redriveSweepEvents-1, end)
					next, blocked, err := offer(sweep, to)
					if err != nil {
						return err
					}
					if !blocked {
						sweep = next
					}
				}
				wait = redriveSweepInterval
			}
			if retrying || backlog <= backlogEnd {
				// The rest of these is not replicated yet; look again soon.
				wait = min(wait, redriveBlockedWait)
			}
		}

		if wait == 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-sub.Ended():
				return endedStatus(sub)
			default:
			}
			continue
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-sub.Ended():
			timer.Stop()
			return endedStatus(sub)
		case <-requests.Wake():
			timer.Stop()
		case <-timer.C:
		}
	}
}

// passOtherEntries raises a group's completion floor over what a read of the
// log from it found the group has nothing left to do with: entries of other
// topics, the log's own records, and the group's events it has completed (see
// consumer.GroupManager.PassOtherEntries). events are what the read returned,
// in order; cuts is the partition's LogCuts as noted before the read. A read
// that does not reach the floor, or starts above it, changes nothing.
//
// The read never goes beyond what may be delivered, so the floor does not pass
// an entry that is not on enough replicas yet and could still be replaced.
func passOtherEntries(p *partition.Partition, group, topic string, events []*types.Event, cuts uint64) {
	if p.ConsumerGroup == nil || len(events) == 0 {
		return
	}
	floor := p.ConsumerGroup.CompletionFloor(group, p.ID)
	if floor < events[0].Offset || floor > events[len(events)-1].Offset {
		return
	}
	next := floor
	var own []int64
	for _, event := range events {
		if event.Offset < floor {
			continue
		}
		if event.Offset != next {
			break // the read returned a gap; nothing is known about it
		}
		if event.Topic == topic {
			if !p.ConsumerGroup.IsCompleted(group, p.ID, event.Offset) {
				break
			}
			own = append(own, event.Offset)
		}
		next++
	}
	if next == floor {
		return
	}
	if _, err := p.ConsumerGroup.PassOtherEntries(group, p.ID, floor, next, own, cuts); err != nil {
		slog.Warn("Raising a completion floor over other entries failed", "group", group, "partition", p.ID, "from", floor, "to", next, "error", err)
	}
}
