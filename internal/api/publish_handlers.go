package api

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"

	"github.com/jatin711-debug/cronos_db_golang/internal/dedup"
	"github.com/jatin711-debug/cronos_db_golang/internal/lifecycle"
	"github.com/jatin711-debug/cronos_db_golang/internal/metrics"
	"github.com/jatin711-debug/cronos_db_golang/internal/partition"
	"github.com/jatin711-debug/cronos_db_golang/internal/tenant"
	"github.com/jatin711-debug/cronos_db_golang/internal/tracing"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Publish handles a single-event publish request: validate, authorize, dedup,
// append to the partition WAL, and optionally wait for durable ack.
func (h *EventServiceHandler) Publish(ctx context.Context, req *types.PublishRequest) (*types.PublishResponse, error) {
	ctx, span := tracing.StartSpan(ctx, "Publish")
	if span != nil {
		defer span.End()
	}

	if req == nil || req.Event == nil {
		return nil, status.Error(codes.InvalidArgument, "event is required")
	}
	event := req.Event
	if lifecycle.HasReservedMeta(event) {
		return nil, status.Error(codes.InvalidArgument, "cronos.internal.* metadata is reserved")
	}

	if err := h.validatePublishEvent(ctx, event); err != nil {
		return &types.PublishResponse{ErrorCode: int32(codes.InvalidArgument), Error: err.Error()}, nil
	}

	// Topic-level authorization
	if err := h.checkTopicAuth(ctx, event.Topic, "publish"); err != nil {
		return nil, err
	}

	// Schema validation
	if h.schemaRegistry != nil && event.Topic != "" {
		if err := h.schemaRegistry.Validate(event.Topic, event.Payload); err != nil {
			return &types.PublishResponse{
				ErrorCode: int32(codes.InvalidArgument),
				Success:   false,
				Error:     fmt.Sprintf("schema validation failed: %v", err),
			}, nil
		}
	}

	partitionKey := partitionKeyOf(event)
	partitionID := h.partitionManager.GetPartitionIDForKey(partitionKey)
	if err := h.ensureClusterPartitionWritable(partitionID); err != nil {
		return nil, err
	}

	if err := h.partitionManager.DiskAdmission(); err != nil {
		metrics.IncAdmissionRejected()
		return nil, status.Error(codes.ResourceExhausted, err.Error())
	}

	// Admission control: reject if partition is overloaded
	if !h.partitionManager.CanAccept(partitionID) {
		metrics.IncAdmissionRejected()
		return nil, status.Errorf(codes.ResourceExhausted,
			"partition %d is at capacity; retry with backoff", partitionID)
	}

	// A retry must find the same partition and its dedup store. Opening
	// another partition on an error would break key ordering as well.
	partitionInternal, token, err := h.partitionManager.AcquirePublish(partitionID, partitionKey)
	if err != nil {
		return &types.PublishResponse{
			ErrorCode: int32(codes.Internal),
			Error:     fmt.Sprintf("get partition %d: %v", partitionID, err),
		}, nil
	}
	defer partitionInternal.EndPublish(token)

	if !partitionInternal.IsKeyInBounds(partitionKey) {
		return &types.PublishResponse{
			ErrorCode: int32(codes.InvalidArgument),
			Success:   false,
			Error:     fmt.Sprintf("key %s is out of partition bounds [%s, %s)", partitionKey, partitionInternal.MinKey, partitionInternal.MaxKey),
		}, nil
	}

	if err := h.ensurePublishAllowed(partitionID); err != nil {
		return nil, err
	}
	if err := partitionInternal.Wal.Failure(); err != nil {
		return nil, status.Error(codes.Unavailable, err.Error())
	}

	if !req.AllowDuplicate {
		dedupMgr := partitionInternal.DedupStore
		if dedupMgr == nil {
			return nil, status.Error(codes.Unavailable, "dedup manager not initialized on this node")
		}

		isDuplicate, err := dedupMgr.IsDuplicate(dedup.EventKey(event), dedup.ClaimedOffset)
		if err != nil {
			return &types.PublishResponse{
				ErrorCode: int32(codes.Internal),
				Success:   false,
				Error:     fmt.Sprintf("check duplicate: %v", err),
			}, nil
		}
		if isDuplicate {
			kind, logged, err := classifyDuplicate(partitionInternal, event)
			switch {
			case err != nil:
				return &types.PublishResponse{
					ErrorCode: int32(codes.Internal),
					Success:   false,
					Error:     fmt.Sprintf("check duplicate: %v", err),
				}, nil
			case kind == duplicateAccepted:
				return &types.PublishResponse{
					ErrorCode: int32(codes.InvalidArgument),
					Success:   false,
					Error:     "duplicate message_id",
				}, nil
			case kind == duplicateInProgress:
				return &types.PublishResponse{
					ErrorCode: int32(codes.InvalidArgument),
					Success:   false,
					Error:     "duplicate message_id: an earlier publish with this ID is still in progress",
				}, nil
			case kind == duplicateAppended:
				// The earlier attempt reached the log and then failed. Finish
				// it; appending again would deliver the event twice.
				if err := h.finishPriorPublishes(ctx, partitionInternal, []*types.Event{logged}, durableAckEnabled(event)); err != nil {
					return &types.PublishResponse{
						ErrorCode: int32(codes.Internal),
						Success:   false,
						Error:     err.Error(),
					}, nil
				}
				metrics.AddEventsAccepted(partitionInternal.ID, 1)
				return &types.PublishResponse{
					Success:     true,
					Offset:      logged.Offset,
					PartitionId: partitionInternal.ID,
					ScheduleTs:  logged.GetScheduleTs(),
					Term:        logged.Term,
				}, nil
			}
			// duplicateReleased: this publish holds the ID and proceeds as new.
		}
	}

	events := []*types.Event{event}
	var reservation *tenant.PublishReservation
	// A retry of an accepted or appended event is never charged twice.
	if h.tenantAccountant != nil && h.tenantAccountant.HasConfiguredLimits() {
		tenantID := publishTenant(ctx)
		var allowed bool
		reservation, allowed = h.tenantAccountant.ReservePublishBatchWithReceipt(tenantID, 1, int64(len(event.Payload)))
		if !allowed {
			rollbackPublish(partitionInternal, events, !req.AllowDuplicate, nil)
			return nil, status.Error(codes.ResourceExhausted, "tenant quota exceeded")
		}
		tagPublishTenant(event, tenantID)
	}

	if err := h.publishNew(ctx, partitionInternal, events, !req.AllowDuplicate, reservation); err != nil {
		code := codes.Internal
		switch {
		case errors.Is(err, errRecordPublish):
			return nil, status.Error(codes.Internal, err.Error())
		case errors.Is(err, errReplicationUnavailable):
			code = codes.Unavailable
		}
		return &types.PublishResponse{ErrorCode: int32(code), Error: err.Error()}, nil
	}
	return &types.PublishResponse{
		Success:     true,
		Offset:      event.Offset,
		PartitionId: partitionInternal.ID,
		ScheduleTs:  event.GetScheduleTs(),
		Term:        event.Term,
	}, nil
}

// partitionEventsPool recycles the map[int32][]*types.Event used to group events
// by partition in PublishBatch. This removes one allocation per publish request.
var partitionEventsPool = sync.Pool{
	New: func() interface{} {
		return make(map[int32][]*types.Event, 8)
	},
}

func acquirePartitionEventsMap() map[int32][]*types.Event {
	m := partitionEventsPool.Get().(map[int32][]*types.Event)
	// Maps from the pool are returned empty, but guard against misuse.
	for k := range m {
		delete(m, k)
	}
	return m
}

func releasePartitionEventsMap(m map[int32][]*types.Event) {
	for k := range m {
		delete(m, k)
	}
	partitionEventsPool.Put(m)
}

// PublishBatch handles batch publish requests for high-throughput ingestion
func (h *EventServiceHandler) PublishBatch(ctx context.Context, req *types.PublishBatchRequest) (*types.PublishBatchResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "publish batch request is required")
	}
	if len(req.Events) == 0 {
		return &types.PublishBatchResponse{
			Success: true,
		}, nil
	}
	if err := h.partitionManager.DiskAdmission(); err != nil {
		metrics.IncAdmissionRejected()
		return nil, status.Error(codes.ResourceExhausted, err.Error())
	}

	var publishedCount, duplicateCount, errorCount int32
	var firstOffset, lastOffset int64 = -1, -1
	var references []*types.EventReference
	var lastError string
	var resultMu sync.Mutex

	setError := func(count int32, message string) {
		if count <= 0 {
			return
		}
		atomic.AddInt32(&errorCount, count)
		resultMu.Lock()
		if lastError == "" {
			lastError = message
		}
		resultMu.Unlock()
	}

	// Group events by partition for batch WAL writes. Reuse a pooled map to
	// avoid one allocation per request.
	partitionEvents := acquirePartitionEventsMap()
	defer releasePartitionEventsMap(partitionEvents)

	// Authorization is invariant for all events with the same topic and request
	// context. Avoid taking the policy locks once per event in a large batch.
	authResults := make(map[string]error, 4)

	for i, event := range req.Events {
		if i&255 == 0 {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			default:
			}
		}

		// Basic validation
		if lifecycle.HasReservedMeta(event) {
			setError(1, "cronos.internal.* metadata is reserved")
			continue
		}
		if err := h.validatePublishEvent(ctx, event); err != nil {
			setError(1, fmt.Sprintf("validation failed: msgId=%q: %v", event.GetMessageId(), err))
			continue
		}

		// Topic-level authorization
		authErr, checked := authResults[event.Topic]
		if !checked {
			authErr = h.checkTopicAuth(ctx, event.Topic, "publish")
			authResults[event.Topic] = authErr
		}
		if authErr != nil {
			setError(1, authErr.Error())
			continue
		}

		// Schema validation
		if h.schemaRegistry != nil && event.Topic != "" {
			if err := h.schemaRegistry.Validate(event.Topic, event.Payload); err != nil {
				setError(1, fmt.Sprintf("schema validation failed for %s: %v", event.GetMessageId(), err))
				continue
			}
		}

		partitionKey := partitionKeyOf(event)
		partitionID := h.partitionManager.GetPartitionIDForKey(partitionKey)
		partitionEvents[partitionID] = append(partitionEvents[partitionID], event)
	}

	// Materialize and validate each partition exactly once. This also ensures
	// deduplication uses the partition-owned store rather than a node-wide
	// fallback. Bounds and admission are evaluated before any dedup claim so a
	// rejected event does not consume an ID or quota.
	partitionInternals := make(map[int32]*partition.Partition, len(partitionEvents))
	for pid, events := range partitionEvents {
		if ownerErr := h.ensureClusterPartitionWritable(pid); ownerErr != nil {
			setError(int32(len(events)), ownerErr.Error())
			delete(partitionEvents, pid)
			continue
		}

		partitionInternal, token, err := h.partitionManager.AcquirePublish(pid, partitionKeyOf(events[0]))
		if err != nil {
			setError(int32(len(events)), fmt.Sprintf("get internal partition %d: %v", pid, err))
			delete(partitionEvents, pid)
			continue
		}
		defer partitionInternal.EndPublish(token)
		if err := partitionInternal.Wal.Failure(); err != nil {
			setError(int32(len(events)), err.Error())
			delete(partitionEvents, pid)
			continue
		}

		validEvents := events[:0]
		for _, event := range events {
			if !partitionInternal.IsKeyInBounds(partitionKeyOf(event)) {
				setError(1, fmt.Sprintf("key %s is out of partition bounds [%s, %s)", partitionKeyOf(event), partitionInternal.MinKey, partitionInternal.MaxKey))
				continue
			}
			validEvents = append(validEvents, event)
		}
		if len(validEvents) == 0 {
			delete(partitionEvents, pid)
			continue
		}

		if !h.partitionManager.CanAcceptBatch(pid, int64(len(validEvents))) {
			metrics.IncAdmissionRejected()
			setError(int32(len(validEvents)), fmt.Sprintf("partition %d is at capacity", pid))
			delete(partitionEvents, pid)
			continue
		}

		partitionEvents[pid] = validEvents
		partitionInternals[pid] = partitionInternal
	}

	// Batch dedup per partition. This turns N point lookups into one batched
	// bloom-filter + Pebble write-batch operation, which is much cheaper under
	// concurrent publish load. Each partition uses its OWN dedup store (bloom
	// filter + PebbleDB), so dedup throughput scales linearly with partition
	// count instead of funneling through a single global store.
	// priorPublishes holds, per partition, the logged events of earlier publishes
	// that this request retries and must finish rather than append again.
	priorPublishes := make(map[int32][]*types.Event)
	if !req.AllowDuplicate {
		for pid, evts := range partitionEvents {
			messageIDs := make([]string, len(evts))
			offsets := make([]int64, len(evts))
			for i, e := range evts {
				messageIDs[i] = dedup.EventKey(e)
				offsets[i] = dedup.ClaimedOffset
			}
			dedupMgr := partitionInternals[pid].DedupStore
			if dedupMgr == nil {
				setError(int32(len(evts)), fmt.Sprintf("dedup store not available for partition %d", pid))
				delete(partitionEvents, pid)
				continue
			}
			duplicates, err := dedupMgr.IsDuplicateBatch(messageIDs, offsets)
			if err != nil {
				// Treat a failed dedup check as an error for the whole partition batch.
				setError(int32(len(evts)), fmt.Sprintf("dedup check failed for partition %d: %v", pid, err))
				delete(partitionEvents, pid)
				continue
			}
			if len(duplicates) != len(evts) {
				setError(int32(len(evts)), fmt.Sprintf("dedup check returned %d results for %d events in partition %d", len(duplicates), len(evts), pid))
				delete(partitionEvents, pid)
				continue
			}
			kept := evts[:0]
			for i, e := range evts {
				if !duplicates[i] {
					kept = append(kept, e)
					continue
				}
				// A recorded ID alone does not prove the previous publish was
				// replicated or scheduled. Only an accepted one is a duplicate
				// that needs nothing more.
				kind, logged, err := classifyDuplicate(partitionInternals[pid], e)
				if kind == duplicateReleased {
					kept = append(kept, e)
					continue
				}
				atomic.AddInt32(&duplicateCount, 1)
				metrics.AddEventsDuplicate(pid, 1)
				switch {
				case err != nil:
					setError(1, fmt.Sprintf("duplicate message_id: previous outcome unknown: %v", err))
				case kind == duplicateInProgress:
					setError(1, "duplicate message_id: an earlier publish with this ID is still in progress")
				case kind == duplicateAppended:
					priorPublishes[pid] = append(priorPublishes[pid], logged)
				}
			}
			if len(kept) == 0 {
				delete(partitionEvents, pid)
			} else {
				partitionEvents[pid] = kept
			}
		}
	}

	var batchReservation *tenant.PublishReservation
	// Tenant accounting is disabled unless at least one tenant has configured
	// limits. In the common unrestricted case this removes a map lookup,
	// atomic increment, and metadata allocation from every event.
	if h.tenantAccountant != nil && h.tenantAccountant.HasConfiguredLimits() && len(partitionEvents) > 0 {
		tenantID := publishTenant(ctx)
		var eventCount, payloadBytes int64
		for _, events := range partitionEvents {
			eventCount += int64(len(events))
			for _, event := range events {
				payloadBytes += int64(len(event.Payload))
			}
		}
		var allowed bool
		batchReservation, allowed = h.tenantAccountant.ReservePublishBatchWithReceipt(tenantID, eventCount, payloadBytes)
		if !allowed {
			setError(int32(eventCount), "tenant quota exceeded")
			for pid, events := range partitionEvents {
				rollbackPublish(partitionInternals[pid], events, !req.AllowDuplicate, nil)
				delete(partitionEvents, pid)
			}
		} else {
			for _, events := range partitionEvents {
				for _, event := range events {
					tagPublishTenant(event, tenantID)
				}
			}
		}
	}

	// Parallel batch write to each partition's WAL and schedule
	var wg sync.WaitGroup

	// Finish the earlier publishes this request retries. Their events are in
	// the log already, so this replicates and schedules without appending.
	durableRetry := len(priorPublishes) > 0 && anyDurableAck(req.Events)
	for partitionID, logged := range priorPublishes {
		wg.Add(1)
		go func(pid int32, logged []*types.Event) {
			defer wg.Done()
			partitionInternal := partitionInternals[pid]
			err := h.ensurePublishAllowed(pid)
			if err == nil {
				err = h.finishPriorPublishes(ctx, partitionInternal, logged, durableRetry)
			}
			if err != nil {
				setError(int32(len(logged)), fmt.Sprintf("finishing earlier publish for partition %d: %v", pid, err))
			} else if req.ReturnReferences {
				resultMu.Lock()
				for _, event := range logged {
					references = append(references, lifecycle.Reference(event))
				}
				resultMu.Unlock()
			}
		}(partitionID, logged)
	}

	for partitionID, events := range partitionEvents {
		wg.Add(1)
		go func(pid int32, evts []*types.Event) {
			defer wg.Done()

			partitionInternal := partitionInternals[pid]
			// The publish was registered before dedup. Check again after
			// admission in case leadership is moving.
			if err := h.ensurePublishAllowed(pid); err != nil {
				rollbackPublish(partitionInternal, evts, !req.AllowDuplicate, batchReservation)
				setError(int32(len(evts)), err.Error())
				return
			}
			if err := h.publishNew(ctx, partitionInternal, evts, !req.AllowDuplicate, batchReservation); err != nil {
				setError(int32(len(evts)), fmt.Sprintf("partition %d: %v", pid, err))
				return
			}

			// Update stats
			localPublished := int32(len(evts))
			atomic.AddInt32(&publishedCount, localPublished)

			resultMu.Lock()
			for _, event := range evts {
				if req.ReturnReferences {
					references = append(references, lifecycle.Reference(event))
				}
				if firstOffset == -1 || event.Offset < firstOffset {
					firstOffset = event.Offset
				}
				if event.Offset > lastOffset {
					lastOffset = event.Offset
				}
			}
			resultMu.Unlock()
		}(partitionID, events)
	}

	wg.Wait()

	// Read counters atomically because partition writers update them in parallel.
	finalPublishedCount := atomic.LoadInt32(&publishedCount)
	finalDuplicateCount := atomic.LoadInt32(&duplicateCount)
	finalErrorCount := atomic.LoadInt32(&errorCount)

	// Log errors periodically to help debug
	if finalErrorCount > 0 && finalErrorCount%1000 == 0 {
		slog.Warn("batch publish errors",
			"errorCount", finalErrorCount,
			"duplicateCount", finalDuplicateCount,
			"lastError", lastError)
	}

	resultMu.Lock()
	responseError := lastError
	responseFirstOffset := firstOffset
	responseLastOffset := lastOffset
	resultMu.Unlock()

	return &types.PublishBatchResponse{
		// Duplicate IDs are an idempotent result, not a failed RPC. This is
		// important because clients must not retry an entire batch when only
		// some IDs were already accepted.
		Success:        finalErrorCount == 0,
		Error:          responseError,
		PublishedCount: finalPublishedCount,
		DuplicateCount: finalDuplicateCount,
		ErrorCount:     finalErrorCount,
		FirstOffset:    responseFirstOffset,
		LastOffset:     responseLastOffset,
		References:     references,
	}, nil
}
