package api

import (
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	// maxIDLists is how many replicas are sent message IDs at the same time. Each
	// of them has the whole duplicate store of its partition read.
	maxIDLists = 2
	// idListTurn is how often one that waits for its turn hears of it.
	idListTurn = 5 * time.Second
)

// MessageIDs sends the message IDs that this node has recorded for entries which
// are not in the log any more. A replica that never had the entries asks for
// them.
func (h *ReplicationServiceHandler) MessageIDs(req *types.ReplicationMessageIDsRequest, stream types.ReplicationService_MessageIDsServer) error {
	if req.GetPartitionId() < 0 || req.GetFromOffset() < 0 || req.GetNextOffset() <= req.GetFromOffset() {
		return status.Error(codes.InvalidArgument, "a partition_id and a range of offsets are required")
	}
	if h.partitionManager == nil {
		return status.Error(codes.Unavailable, "partition manager not initialized")
	}
	for waiting := true; waiting; {
		select {
		case h.idLists <- struct{}{}:
			defer func() { <-h.idLists }()
			waiting = false
		case <-time.After(idListTurn):
			if err := stream.Send(&types.ReplicationMessageIDs{After: req.GetAfter(), Complete: true}); err != nil {
				return err
			}
		case <-stream.Context().Done():
			return stream.Context().Err()
		}
	}
	after := string(req.GetAfter())
	for {
		ids, last, complete, err := h.partitionManager.RecordedIDs(req.GetPartitionId(), after, req.GetFromOffset(), req.GetNextOffset())
		if err != nil {
			return status.Error(codes.FailedPrecondition, err.Error())
		}
		if last != "" {
			after = last
		}
		part := &types.ReplicationMessageIDs{After: []byte(after), Done: last == "", Complete: complete, Ids: make([]*types.RecordedMessageID, 0, len(ids))}
		for _, id := range ids {
			part.Ids = append(part.Ids, &types.RecordedMessageID{Key: []byte(id.Key), Offset: id.Offset, CreatedTs: id.CreatedTS, ExpiresTs: id.ExpiresTS})
		}
		if err := stream.Send(part); err != nil || part.Done {
			return err
		}
	}
}
