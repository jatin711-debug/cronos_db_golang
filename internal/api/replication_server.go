package api

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"log/slog"
	"maps"
	"os"
	"path/filepath"

	"github.com/jatin711-debug/cronos_db_golang/internal/lifecycle"
	"github.com/jatin711-debug/cronos_db_golang/internal/logcontrol"
	"github.com/jatin711-debug/cronos_db_golang/internal/partition"
	"github.com/jatin711-debug/cronos_db_golang/internal/recoverystate"
	"github.com/jatin711-debug/cronos_db_golang/internal/replication"
	"github.com/jatin711-debug/cronos_db_golang/internal/storage"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ReplicationServiceHandler implements internal leader/follower replication RPCs.
type ReplicationServiceHandler struct {
	types.UnimplementedReplicationServiceServer
	partitionManager *partition.PartitionManager
	idLists          chan struct{} // holds an entry for each MessageIDs under way
}

// acceptLeader applies the fencing rules for a request from leaderID at term.
// The caller holds p.ReplicateMu.
func (h *ReplicationServiceHandler) acceptLeader(p *partition.Partition, term int64, leaderID string) error {
	if term <= 0 || term < p.Epoch() {
		return fmt.Errorf("invalid or stale term %d; current %d", term, p.Epoch())
	}
	if term > p.Epoch() && p.IsLeader() {
		// A newer leader exists. Stop leading before taking its writes, so this
		// node cannot keep acknowledging publishes under the old term.
		if err := h.partitionManager.DemoteFromLeader(p.ID); err != nil {
			return fmt.Errorf("step down for term %d: %w", term, err)
		}
	}
	return p.AcceptLeadership(term, leaderID)
}

// NewReplicationServiceHandler creates a replication service handler.
func NewReplicationServiceHandler(pm *partition.PartitionManager) *ReplicationServiceHandler {
	return &ReplicationServiceHandler{partitionManager: pm, idLists: make(chan struct{}, maxIDLists)}
}

// Append appends a leader-provided batch into the local follower WAL.
func (h *ReplicationServiceHandler) Append(ctx context.Context, req *types.ReplicationAppendRequest) (*types.ReplicationAppendResponse, error) {
	_ = ctx
	for _, event := range req.GetEvents() {
		if lifecycle.HasReservedMeta(event) {
			return nil, status.Error(codes.FailedPrecondition, "lifecycle records require a versioned replication protocol")
		}
	}
	return h.appendBatch(req, false, false)
}

// AppendLifecycle appends a batch of a partition that requires the lifecycle
// format, whose records may include lifecycle records. Everything is checked
// before anything is written: the format version, the cluster's record that
// the partition requires the format, and every lifecycle record. The first
// such request puts the partition into lifecycle mode.
func (h *ReplicationServiceHandler) AppendLifecycle(ctx context.Context, lreq *types.ReplicationLifecycleAppendRequest) (*types.ReplicationAppendResponse, error) {
	_ = ctx
	if format := lreq.GetLifecycleFormat(); format != partition.LifecycleFormat {
		return nil, status.Errorf(codes.FailedPrecondition, "lifecycle format %d is not supported; this build reads format %d", format, partition.LifecycleFormat)
	}
	req := lreq.GetAppend()
	if req == nil || req.GetPartitionId() < 0 {
		return nil, status.Error(codes.InvalidArgument, "an append with a valid partition_id is required")
	}
	if h.partitionManager == nil || !h.partitionManager.LifecycleRequired(req.GetPartitionId()) {
		return nil, status.Errorf(codes.FailedPrecondition, "partition %d does not require the lifecycle format on this node", req.GetPartitionId())
	}
	for _, event := range req.GetEvents() {
		if logcontrol.IsTermStart(event) {
			return nil, status.Error(codes.FailedPrecondition, "term-start records require AppendTermStart")
		}
		if event == nil || !lifecycle.HasReservedMeta(event) {
			continue
		}
		if event.GetPartitionId() != req.GetPartitionId() {
			return nil, status.Errorf(codes.InvalidArgument, "lifecycle record at offset %d belongs to partition %d", event.GetOffset(), event.GetPartitionId())
		}
		if _, err := lifecycle.Decode(event); err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "lifecycle record at offset %d: %v", event.GetOffset(), err)
		}
	}
	return h.appendBatch(req, true, false)
}

func (h *ReplicationServiceHandler) AppendTermStart(ctx context.Context, treq *types.ReplicationTermAppendRequest) (*types.ReplicationAppendResponse, error) {
	if treq.GetTermStartFormat() != logcontrol.TermStartFormat {
		return nil, status.Error(codes.FailedPrecondition, "unsupported term-start format")
	}
	req := treq.GetAppend()
	if req == nil || req.GetPartitionId() < 0 {
		return nil, status.Error(codes.InvalidArgument, "an append with a valid partition_id is required")
	}
	if h.partitionManager == nil || !h.partitionManager.TermStartRequired(req.PartitionId) {
		return nil, status.Error(codes.FailedPrecondition, "partition does not require the term-start format on this node")
	}
	life := treq.GetLifecycleFormat()
	if life != 0 && (life != partition.LifecycleFormat || !h.partitionManager.LifecycleRequired(req.PartitionId)) {
		return nil, status.Error(codes.FailedPrecondition, "lifecycle format is unsupported or not required on this node")
	}
	for _, e := range req.GetEvents() {
		if e == nil || !lifecycle.HasReservedMeta(e) {
			continue
		}
		if e.PartitionId != req.PartitionId {
			return nil, status.Error(codes.InvalidArgument, "internal record belongs to another partition")
		}
		if logcontrol.IsTermStart(e) {
			if err := logcontrol.ValidateTermStart(e); err != nil {
				return nil, status.Error(codes.InvalidArgument, err.Error())
			}
		} else if life == 0 {
			return nil, status.Error(codes.FailedPrecondition, "lifecycle records require a lifecycle format")
		} else if _, err := lifecycle.Decode(e); err != nil {
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}
	}
	return h.appendBatch(req, life != 0, true)
}

// appendBatch applies a request after its RPC's format and envelope checks.
// Once a format is required, every request must use its versioned protocol,
// including batches of ordinary events and empty probes.
func (h *ReplicationServiceHandler) appendBatch(req *types.ReplicationAppendRequest, lifecycleAppend, termAppend bool) (*types.ReplicationAppendResponse, error) {
	if req == nil || req.GetPartitionId() < 0 {
		return nil, status.Error(codes.InvalidArgument, "valid partition_id is required")
	}

	if h.partitionManager == nil {
		return nil, status.Error(codes.Unavailable, "partition manager not initialized")
	}

	topic := fmt.Sprintf("partition-%d", req.GetPartitionId())
	if events := req.GetEvents(); len(events) > 0 && events[0] != nil && events[0].GetTopic() != "" {
		topic = events[0].GetTopic()
	}

	p, err := h.partitionManager.GetOrCreateInternalPartition(req.GetPartitionId(), topic)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "get partition %d: %v", req.GetPartitionId(), err)
	}
	if p.Wal == nil {
		return nil, status.Errorf(codes.Internal, "partition %d WAL not initialized", req.GetPartitionId())
	}
	if !termAppend && h.partitionManager.TermStartRequired(req.GetPartitionId()) {
		return nil, status.Error(codes.FailedPrecondition, "the committed partition format requires AppendTermStart")
	}
	if p.LifecycleEnabled() && !lifecycleAppend {
		return nil, status.Error(codes.FailedPrecondition, "a partition in lifecycle mode accepts appends only through AppendLifecycle")
	}

	if !p.HoldStores() {
		return nil, status.Errorf(codes.Unavailable, "partition %d is closing", req.GetPartitionId())
	}
	defer p.ReleaseStores()

	p.ReplicateMu.Lock()
	defer p.ReplicateMu.Unlock()
	if p.TermStartEnabled() && !termAppend {
		return nil, status.Error(codes.FailedPrecondition, "this partition requires AppendTermStart, including probes")
	}
	if p.LifecycleEnabled() && !lifecycleAppend {
		return nil, status.Error(codes.FailedPrecondition, "this partition requires a lifecycle append format")
	}
	if termAppend {
		if err := p.EnableReplicatedTermStart(); err != nil {
			return nil, status.Error(codes.Unavailable, err.Error())
		}
	}
	if lifecycleAppend {
		if err := h.partitionManager.EnableReplicatedLifecycle(p); err != nil {
			return nil, status.Errorf(codes.FailedPrecondition, "partition %d cannot switch to lifecycle mode: %v", p.ID, err)
		}
	}
	reject := func(reason string) (*types.ReplicationAppendResponse, error) {
		return &types.ReplicationAppendResponse{Success: false, Error: reason, LastOffset: p.Wal.GetLastOffset(), NextOffset: p.Wal.GetNextOffset(), Term: p.Epoch()}, nil
	}
	// A replica whose log failed cannot say that it holds anything durably,
	// not even entries it holds already and would skip below.
	if err := p.Wal.Failure(); err != nil {
		return reject(err.Error())
	}
	if req.GetTerm() <= 0 || req.GetTerm() < p.Epoch() {
		return reject(fmt.Sprintf("invalid or stale term %d; current %d", req.GetTerm(), p.Epoch()))
	}
	events := req.GetEvents()
	if len(events) > 0 {
		h := crc32.NewIEEE()
		var buf [20]byte
		for i, e := range events {
			if e == nil || e.Offset < 0 || e.Term < 0 || e.Term > req.GetTerm() || (i > 0 && e.Offset != events[i-1].Offset+1) {
				return reject("batch offsets must be nonnegative and contiguous")
			}
			checksum := crc32.ChecksumIEEE(e.Payload)
			if e.Checksum != 0 && checksum != e.Checksum {
				return reject("payload checksum mismatch")
			}
			binary.BigEndian.PutUint64(buf[0:8], uint64(e.Offset))
			binary.BigEndian.PutUint64(buf[8:16], uint64(e.Term))
			binary.BigEndian.PutUint32(buf[16:20], checksum)
			h.Write(buf[:])
			h.Write(e.Payload)
		}
		if req.Checksum != 0 && req.Checksum != h.Sum32() {
			return reject("batch checksum mismatch")
		}
		if req.ExpectedNextOffset != 0 && req.ExpectedNextOffset != events[0].Offset {
			return reject("expected offset does not match batch")
		}
	}
	// The request is well formed; now decide whether its sender may write.
	// This persists a newer term (and steps a superseded local leader down)
	// before any of the sender's entries are applied.
	if err := h.acceptLeader(p, req.GetTerm(), req.GetLeaderId()); err != nil {
		return reject(err.Error())
	}
	// A replica far behind copies the leader's log as a snapshot instead of
	// having it replayed. The append is turned away while the copy runs; the
	// copy takes the replication lock this append holds once it returns.
	if threshold, request := h.partitionManager.SnapshotCatchUp(); request != nil && !p.IsLeader() &&
		replication.NeedsSnapshot(p.Wal.GetNextOffset()-1, req.GetLogStartOffset(), req.GetLeaderLogEnd()-1, threshold) &&
		request(p.ID, req.GetLeaderId()) {
		return reject("this replica is far behind and is copying the leader's log as a snapshot")
	}
	// The accepted leader says where its log starts. Following it comes first:
	// it can change where this replica's own log ends.
	if err := p.FollowLogStart(req.GetLogStartOffset()); err != nil {
		return reject(fmt.Sprintf("follow log start %d: %v", req.GetLogStartOffset(), err))
	}
	if mismatch := logMismatch(p, req); mismatch != nil {
		return mismatch, nil
	}
	if len(events) > 0 && events[0].Offset > p.Wal.GetNextOffset() {
		return reject("log gap: catch-up required")
	}
	consumed := 0
	if len(events) > 0 {
		// Entries this replica already holds are compared with the leader's. The
		// same offset and term is the same entry: a retry, skipped. A different
		// term means the local entry and everything after it were written under
		// another leader and never became part of this leader's log, so they are
		// removed and replaced. Only the accepted leader of the current term gets
		// this far, and elections pick the most complete replica, so such a tail
		// was never acknowledged by a quorum.
		for _, e := range events {
			if e.Offset >= p.Wal.GetNextOffset() {
				break
			}
			existing, err := p.Wal.ReadEvent(e.Offset)
			if err != nil {
				return reject(fmt.Sprintf("log conflict: read offset %d: %v", e.Offset, err))
			}
			if existing.Term != e.Term {
				removed, err := p.CutLog(e.Offset)
				if err != nil {
					return reject(fmt.Sprintf("truncate divergent log at offset %d: %v", e.Offset, err))
				}
				slog.Warn("Removed divergent log tail written under another leader",
					"partition", p.ID, "from_offset", e.Offset, "local_term", existing.Term, "leader_term", e.Term, "entries", removed)
				break
			}
			if existing.MessageId != e.MessageId || existing.Topic != e.Topic || existing.ScheduleTs != e.ScheduleTs || !bytes.Equal(existing.Payload, e.Payload) || !maps.Equal(existing.Meta, e.Meta) {
				return reject(fmt.Sprintf("log conflict: offset %d differs within term %d; snapshot reconciliation required", e.Offset, e.Term))
			}
			consumed++
		}
		events = events[consumed:]
		if consumed == 0 {
			if err := dropUnknownPrefix(p, req); err != nil {
				return reject(err.Error())
			}
		}
	}
	if len(events) > 0 {
		if err := h.partitionManager.DiskAdmission(); err != nil {
			return reject(err.Error())
		}
		if err := p.Wal.AppendReplicatedBatch(events); err != nil {
			return reject(err.Error())
		}
		if err := p.IndexReplicatedLifecycle(events); err != nil {
			return reject(err.Error())
		}
		for _, event := range events {
			if durableAckEnabled(event) || logcontrol.IsTermStart(event) {
				if err := p.Wal.Flush(); err != nil {
					return reject(err.Error())
				}
				break
			}
		}
	}

	if err := dropForeignTail(p, req); err != nil {
		return reject(err.Error())
	}
	if len(req.GetEvents()) == 0 {
		if err := dropUnknownPrefix(p, req); err != nil {
			return reject(err.Error())
		}
	}

	// The logs agree up to the last entry of the request, or without one up to
	// the entry it follows. What the leader has removed was accepted and
	// delivered, also where it does not say what is committed.
	committed := max(req.GetCommittedEnd(), req.GetLogStartOffset())
	if sent := req.GetEvents(); len(sent) > 0 {
		p.NoteAgreed(committed, sent[len(sent)-1].GetOffset())
	} else if prev := req.GetPrevLogOffset(); req.GetHasPrevLog() && prev < p.Wal.GetNextOffset() {
		p.NoteAgreed(committed, prev)
	}

	return &types.ReplicationAppendResponse{
		Success:    true,
		LastOffset: p.Wal.GetLastOffset(),
		NextOffset: p.Wal.GetNextOffset(),
		Term:       p.Epoch(),
	}, nil
}

// dropForeignTail removes what this replica holds beyond the end of the
// leader's log, if another leader wrote it.
//
// Entries that reach a replica are compared with the leader's one by one,
// and a tail of another term is replaced then. But a leader sends entries
// only when it has some, and a replica can hold a tail the leader never had:
// an old leader's unreplicated appends, or, after a restore, the last entry
// of a backup that was cut a moment later than the others. Until somebody
// published, that replica's log stayed longer than the leader's. A handoff
// of leadership waits for the two logs to be equal and refuses publishes
// while it waits, so it could neither finish nor let the publish through
// that would have ended the difference.
//
// The entry at the leader's end decides. An entry there of the leader's own
// term arrived with a later request than this one, which may be an old one
// delivered late, and stays. An entry of another term is not in the leader's
// log and never will be: the leader writes its own term there next. Terms do
// not decrease along a log, so everything after that entry goes with it.
func dropForeignTail(p *partition.Partition, req *types.ReplicationAppendRequest) error {
	end := req.GetLeaderLogEnd()
	if end <= 0 || end >= p.Wal.GetNextOffset() || end < p.Wal.GetFirstOffset() {
		return nil
	}
	localTerm, err := p.Wal.GetTermForOffset(end)
	if err != nil {
		return fmt.Errorf("read offset %d, beyond the end of the leader's log: %w", end, err)
	}
	if localTerm <= 0 || localTerm == req.GetTerm() {
		return nil // written before terms were kept, or by this leader
	}
	removed, err := p.CutLog(end)
	if err != nil {
		return fmt.Errorf("remove the log tail beyond the leader's end at offset %d: %w", end, err)
	}
	slog.Warn("Removed log tail beyond the end of the leader's log, written under another leader",
		"partition", p.ID, "from_offset", end, "local_term", localTerm, "leader_term", req.GetTerm(), "entries", removed)
	return nil
}

// dropUnknownPrefix removes what this replica holds below the start of the
// leader's log, unless it is known to be the leader's as well.
//
// The leader cannot say in which term the entry before its first one was
// written, once it has removed that. A replica may hold entries of another
// leader there: appends that nobody accepted, at offsets which this leader has
// used for others since, and finished and removed. As long as they are in the
// log their message IDs count as those of published events, and a retry of one
// would be told that the event is stored. An event of this leader that the
// replica does not have either would be taken for a new one. So the replica
// restarts its log at the leader's start, and asks for the IDs of what lies
// before, as one does whose log ends before that.
func dropUnknownPrefix(p *partition.Partition, req *types.ReplicationAppendRequest) error {
	prev := req.GetPrevLogOffset()
	if !req.GetHasPrevLog() || req.GetPrevLogTerm() > 0 || prev < p.Wal.GetFirstOffset() || prev != p.Wal.GetLastOffset() || p.AgreesThrough(prev) {
		return nil
	}
	if term, err := p.Wal.GetTermForOffset(prev); err != nil || term <= 0 {
		return err // term 0: written before terms were kept, here as on the leader
	}
	if req.GetLogStartOffset() != prev+1 {
		// It does not say so yet while this replica lacks its dead letters.
		return fmt.Errorf("the leader does not know the entry at offset %d any more, and has not said that its log starts after it", prev)
	}
	return p.RestartLogAt(prev + 1)
}

// logMismatch checks that this replica's log agrees with the leader's at the
// entry the request follows. Entries are compared one by one only where the
// leader sends them, and it sends from where it believes this replica's log
// ends. A replica that kept entries of an older leader there, an old leader
// returning with a tail it never replicated for instance, would otherwise have
// the new entries appended after them and keep a log that differs from the
// leader's in the middle.
//
// Two logs that hold an entry of the same term at the same offset agree on
// everything before it, because each term has one writer and every append is
// checked this way. A different term at prev therefore means the logs part at
// or before prev, and the leader is told where this replica's run of that
// term starts so that it can resend from the point where they still agree.
func logMismatch(p *partition.Partition, req *types.ReplicationAppendRequest) *types.ReplicationAppendResponse {
	prev := req.GetPrevLogOffset()
	if !req.GetHasPrevLog() || req.GetPrevLogTerm() <= 0 || prev < 0 || prev >= p.Wal.GetNextOffset() {
		return nil
	}
	// The WAL remembers the terms of the entries appended since it was opened.
	// Reading the entry instead found it from the nearest index entry, up to an
	// index interval of records each read and decrypted, on every append.
	localTerm, err := p.Wal.GetTermForOffset(prev)
	if err != nil || localTerm <= 0 || localTerm == req.GetPrevLogTerm() {
		return nil // not held any more, written before terms were kept, or the same entry
	}
	return &types.ReplicationAppendResponse{
		Error:               fmt.Sprintf("log mismatch at offset %d: written in term %d here, term %d on the leader", prev, localTerm, req.GetPrevLogTerm()),
		LastOffset:          p.Wal.GetLastOffset(),
		NextOffset:          p.Wal.GetNextOffset(),
		Term:                p.Epoch(),
		LogMismatch:         true,
		ConflictTerm:        localTerm,
		ConflictFirstOffset: p.Wal.FirstOffsetOfTerm(localTerm, prev),
	}
}

// Position reports where this replica's log ends, for elections and for
// checking that a leadership transfer target has caught up.
func (h *ReplicationServiceHandler) Position(ctx context.Context, req *types.ReplicationPositionRequest) (*types.ReplicationPositionResponse, error) {
	_ = ctx
	if req == nil || req.GetPartitionId() < 0 {
		return nil, status.Error(codes.InvalidArgument, "valid partition_id is required")
	}
	if h.partitionManager == nil {
		return nil, status.Error(codes.Unavailable, "partition manager not initialized")
	}
	position := h.partitionManager.LocalReplicaPosition(req.GetPartitionId())
	if p, err := h.partitionManager.GetInternalPartition(req.GetPartitionId()); err == nil && p.LifecycleEnabled() && !p.Replicated() {
		return nil, status.Error(codes.FailedPrecondition, "standalone lifecycle partitions do not accept election fences")
	}
	if fence := req.GetFenceEpoch(); fence > 0 {
		var err error
		if position, err = h.partitionManager.FenceLocalReplica(req.GetPartitionId(), fence); err != nil {
			return nil, status.Errorf(codes.Internal, "fence partition %d at epoch %d: %v", req.GetPartitionId(), fence, err)
		}
	}
	return &types.ReplicationPositionResponse{
		Found:           position.Found,
		LastOffset:      position.LastOffset,
		LastTerm:        position.LastTerm,
		Epoch:           position.Epoch,
		AcceptingWrites: position.AcceptingWrites,
		LogStart:        position.LogStart,

		ProgressReported:  position.ProgressReported,
		ProgressFollowers: position.ProgressFollowers,
		MetadataIndex:     position.MetadataIndex,
		MessageIdsNext:    position.IDsNext,
		MessageIdsMissing: position.IDsMissing,
	}, nil
}

// LeaderReport reports the in-sync replicas and the offsets of every
// partition this node leads. The cluster topology is assembled from these:
// which replicas are in sync is known to a partition's leader alone.
func (h *ReplicationServiceHandler) LeaderReport(ctx context.Context, _ *types.ReplicationLeaderReportRequest) (*types.ReplicationLeaderReportResponse, error) {
	_ = ctx
	if h.partitionManager == nil {
		return nil, status.Error(codes.Unavailable, "partition manager not initialized")
	}
	reports := h.partitionManager.LeaderReports()
	resp := &types.ReplicationLeaderReportResponse{
		NodeId:     h.partitionManager.NodeID(),
		Partitions: make([]*types.LeaderPartitionReport, 0, len(reports)),
	}
	for _, report := range reports {
		resp.Partitions = append(resp.Partitions, &types.LeaderPartitionReport{
			PartitionId:    report.PartitionID,
			Epoch:          report.Epoch,
			InSyncReplicas: report.InSyncReplicas,
			ReplicaOffsets: report.ReplicaOffsets,
		})
	}
	return resp, nil
}

// SyncConsumerProgress installs the leader's consumer group progress so this
// replica can take over without redelivering work that consumers finished.
func (h *ReplicationServiceHandler) SyncConsumerProgress(ctx context.Context, req *types.ReplicationProgressRequest) (*types.ReplicationProgressResponse, error) {
	_ = ctx
	if req == nil || req.GetPartitionId() < 0 {
		return nil, status.Error(codes.InvalidArgument, "valid partition_id is required")
	}
	if h.partitionManager == nil {
		return nil, status.Error(codes.Unavailable, "partition manager not initialized")
	}
	p, err := h.partitionManager.GetOrCreateInternalPartition(req.GetPartitionId(), fmt.Sprintf("partition-%d", req.GetPartitionId()))
	if err != nil {
		return nil, status.Errorf(codes.Internal, "get partition %d: %v", req.GetPartitionId(), err)
	}
	if p.LifecycleEnabled() && !p.Replicated() {
		return nil, status.Error(codes.FailedPrecondition, "standalone lifecycle partitions do not accept replicated progress")
	}

	if !p.HoldStores() {
		return nil, status.Errorf(codes.Unavailable, "partition %d is closing", req.GetPartitionId())
	}

	p.ReplicateMu.Lock()
	if err := h.acceptLeader(p, req.GetTerm(), req.GetLeaderId()); err != nil {
		p.ReplicateMu.Unlock()
		p.ReleaseStores()
		return &types.ReplicationProgressResponse{Error: err.Error()}, nil
	}
	if p.ConsumerGroup == nil {
		p.ReplicateMu.Unlock()
		p.ReleaseStores()
		return &types.ReplicationProgressResponse{Error: "consumer state not initialized"}, nil
	}
	if req.GetRequireDeadLetterAck() || len(req.GetDeadLetters()) > 0 || req.GetCompactDeadLetters() {
		if p.DLQ == nil {
			p.ReplicateMu.Unlock()
			p.ReleaseStores()
			return &types.ReplicationProgressResponse{Error: "dead-letter queue not initialized"}, nil
		}
		if len(req.GetDeadLetters()) > 0 {
			if err := p.DLQ.ApplyReplica(req.GetPartitionId(), req.GetDeadLetters()); err != nil {
				p.ReplicateMu.Unlock()
				p.ReleaseStores()
				return &types.ReplicationProgressResponse{Error: err.Error()}, nil
			}
		}
	}
	if len(req.GetDeletedGroups()) > 0 {
		if err := p.ConsumerGroup.ApplyReplicatedDeletions(req.GetDeletedGroups()); err != nil {
			p.ReplicateMu.Unlock()
			p.ReleaseStores()
			return &types.ReplicationProgressResponse{Error: err.Error()}, nil
		}
	}
	if err := p.ConsumerGroup.ApplyReplicatedProgress(req.GetPartitionId(), p.Wal.GetNextOffset(), req.GetGroups()); err != nil {
		p.ReplicateMu.Unlock()
		p.ReleaseStores()
		return &types.ReplicationProgressResponse{Error: err.Error()}, nil
	}
	// Dead letters are shipped in a request of their own, which carries no
	// feed position. Taken for word from a leader without a feed, it moved this
	// replica's position to the end of its log, past events the leader had not
	// exported yet; a takeover then skipped them. Only a progress request, or a
	// dead-letter request that names a position, says where the feed is.
	if !req.GetRequireDeadLetterAck() || req.GetHasChangeFeedOffset() {
		p.NoteLeaderFeedPosition(req.GetChangeFeedOffset(), req.GetHasChangeFeedOffset())
	}
	var compactVersion uint64
	compactDLQ := req.GetCompactDeadLetters() && p.DLQ != nil && p.DLQ.NeedsCompaction()
	if compactDLQ {
		compactVersion = p.DLQ.Version()
	}
	p.ReplicateMu.Unlock()
	p.ReleaseStores()

	if compactDLQ {
		if err := p.CompactFollowerDLQ(compactVersion); err != nil {
			slog.Warn("Follower DLQ compaction failed",
				"partition", req.GetPartitionId(),
				"error", err)
		}
	}
	return &types.ReplicationProgressResponse{Success: true, DeadLettersDurable: req.GetRequireDeadLetterAck(), GroupsDeleted: true}, nil
}

// Sync streams events from local WAL to followers for catch-up replication.
func (h *ReplicationServiceHandler) Sync(req *types.ReplicationSyncRequest, stream grpc.ServerStreamingServer[types.ReplicationSyncResponse]) error {
	if req == nil || req.GetPartitionId() < 0 {
		return status.Error(codes.InvalidArgument, "valid partition_id is required")
	}

	if h.partitionManager == nil {
		return status.Error(codes.Unavailable, "partition manager not initialized")
	}

	p, err := h.partitionManager.GetInternalPartition(req.GetPartitionId())
	if err != nil || p.Wal == nil {
		return status.Errorf(codes.NotFound, "partition %d not found", req.GetPartitionId())
	}
	if p.LifecycleEnabled() || p.TermStartEnabled() {
		return status.Error(codes.FailedPrecondition, "internal log records require a versioned replication protocol")
	}

	const batchSize int64 = 100
	offset := req.GetStartOffset()
	maxBytes := req.GetMaxBytes()
	if maxBytes <= 0 {
		maxBytes = 10 << 20 // 10MB default
	}

	var sentBytes int64
	for sentBytes < maxBytes {
		events, err := p.Wal.ReadEventsWithin(offset, offset+batchSize, maxBytes-sentBytes)
		if err != nil {
			return status.Errorf(codes.Internal, "read events: %v", err)
		}
		if len(events) == 0 {
			break
		}

		sendEvents := make([]*types.Event, 0, len(events))
		for _, event := range events {
			eventSize := int64(len(event.GetPayload()))
			// A format switch can race this legacy stream after its entry
			// check. No later chunk may carry a newly appended control.
			if lifecycle.HasReservedMeta(event) {
				return status.Error(codes.FailedPrecondition, "internal records require versioned replication")
			}
			if len(sendEvents) > 0 && sentBytes+eventSize > maxBytes {
				break
			}
			sendEvents = append(sendEvents, event)
			sentBytes += eventSize
			if sentBytes >= maxBytes {
				break
			}
		}

		if len(sendEvents) == 0 {
			break
		}

		nextOffset := offset + int64(len(sendEvents))
		hasMore := len(sendEvents) < len(events)
		if !hasMore {
			nextEvents, _ := p.Wal.ReadEventsWithin(nextOffset, nextOffset+1, 1)
			hasMore = len(nextEvents) > 0
		}

		if err := stream.Send(&types.ReplicationSyncResponse{
			Success: true,
			Events:  sendEvents,
			HasMore: hasMore,
		}); err != nil {
			return status.Errorf(codes.Internal, "send: %v", err)
		}

		offset = nextOffset
		if !hasMore {
			break
		}
	}

	return nil
}

// snapshotFile describes one file (segment log or index) to stream to a follower.
type snapshotFile struct {
	filename    string
	path        string
	firstOffset int64
	lastOffset  int64
	fileSize    int64
	crc32       uint32
	isIndex     bool
}

// Snapshot streams a replica's segment files and sparse indexes for a partition
// so a follower can install them as a bulk snapshot, together with its recovery
// state or its dead letters. The log is cut at one instant (storage.CutCheckpoints)
// and sent as it was then.
func (h *ReplicationServiceHandler) Snapshot(req *types.ReplicationSnapshotRequest, stream grpc.ServerStreamingServer[types.ReplicationSnapshotChunk]) error {
	if req == nil || req.GetPartitionId() < 0 {
		return status.Error(codes.InvalidArgument, "valid partition_id is required")
	}
	if h.partitionManager == nil {
		return status.Error(codes.Unavailable, "partition manager not initialized")
	}

	p, err := h.partitionManager.GetInternalPartition(req.GetPartitionId())
	if err != nil || p == nil || p.Wal == nil {
		return status.Errorf(codes.NotFound, "partition %d not found", req.GetPartitionId())
	}
	if !p.HoldStores() {
		return status.Errorf(codes.Unavailable, "partition %d is closing", req.GetPartitionId())
	}
	defer p.ReleaseStores()
	// The files are linked, or copied, on the partition's own filesystem. A
	// copy in the system's temporary directory needed as much room there as
	// the partition takes here.
	serving := filepath.Join(p.DataDir, storage.ServedSnapshotDir)
	if err := os.MkdirAll(serving, 0700); err != nil {
		return status.Errorf(codes.Internal, "prepare snapshot: %v", err)
	}
	checkpointDir, err := os.MkdirTemp(serving, "snapshot-")
	if err != nil {
		return status.Errorf(codes.Internal, "prepare snapshot: %v", err)
	}
	defer os.RemoveAll(checkpointDir)

	// A format switch and its first append cannot race the snapshot cut and
	// leave a control record in files advertised as a legacy snapshot, and the
	// epoch, the formats and the recovery state describe the log that is cut.
	//
	// The lock is the one every publish takes, and every promotion: the node's
	// one leadership loop asks for it for each partition it leads. It is held
	// until the log is cut, not while its files are read: they were copied
	// under it, and publishes to the partition, and this node's part in every
	// election and handoff, stood still for as long as that took.
	p.ReplicateMu.Lock()
	cutLocked := true
	defer func() {
		if cutLocked {
			p.ReplicateMu.Unlock()
		}
	}()
	// Snapshot serves a consistent physical checkpoint under HoldStores +
	// ReplicateMu from both leaders and followers (used by physical log
	// verification on every replica). Epoch and rewind safety are enforced by
	// cutEpoch + receiver fencing in SyncPartitionFromLeader / InstallSnapshot.
	termFormat := uint32(0)
	if p.TermStartEnabled() {
		termFormat = logcontrol.TermStartFormat
		if req.GetTermStartFormat() != termFormat {
			return status.Error(codes.FailedPrecondition, "snapshot receiver does not support the term-start format")
		}
	}
	format := uint32(0)
	if p.LifecycleEnabled() {
		// The snapshot may hold lifecycle records; a receiver that cannot
		// read them would install them as ordinary events.
		if !p.Replicated() {
			return status.Error(codes.FailedPrecondition, "standalone lifecycle partitions do not serve replica snapshots")
		}
		format = partition.LifecycleFormat
		if req.GetLifecycleFormat() != format {
			return status.Errorf(codes.FailedPrecondition, "the snapshot holds lifecycle records of format %d, which the receiver does not read (it reads %d)", format, req.GetLifecycleFormat())
		}
		if req.GetRecoveryFormat() != recoverystate.Format {
			return status.Error(codes.FailedPrecondition, "lifecycle snapshots require a consistent recovery manifest")
		}
	}
	recoveryFormat := req.GetRecoveryFormat()
	if recoveryFormat != 0 && recoveryFormat != recoverystate.Format {
		return status.Error(codes.FailedPrecondition, "unsupported recovery format")
	}
	cutEpoch := p.Epoch()

	cuts, err := storage.CutCheckpoints([]*storage.WAL{p.Wal})
	if err != nil {
		return status.Errorf(codes.Internal, "checkpoint: %v", err)
	}
	cut := cuts[0]
	defer cut.Release()
	var recovery []storage.CheckpointFile
	if recoveryFormat > 0 {
		path := filepath.Join(checkpointDir, recoverystate.Filename)
		if err := p.WriteRecoverySnapshot(path, cut.LastOffset()); err != nil {
			return status.Errorf(codes.Internal, "checkpoint: %v", err)
		}
		info, err := os.Stat(path)
		if err != nil {
			return status.Errorf(codes.Internal, "checkpoint: %v", err)
		}
		recovery = append(recovery, storage.CheckpointFile{Path: path, Filename: recoverystate.Filename, Size: info.Size()})
	}
	p.ReplicateMu.Unlock()
	cutLocked = false
	checkpoint, lastOffset, err := cut.LinkTo(checkpointDir)
	if err != nil {
		return status.Errorf(codes.Internal, "checkpoint: %v", err)
	}
	checkpoint = append(checkpoint, recovery...)
	// Capture the WAL first: every failed delivery already removed from
	// that checkpoint's prefix must be durable in this journal. Apply the
	// journal before installing the WAL, including for brand-new replicas.
	if recoveryFormat == 0 && p.DLQ != nil && p.DLQ.Version() > 0 {
		if !req.GetSupportsDeadLetters() {
			return status.Error(codes.FailedPrecondition, "snapshot requires a follower with dead-letter replication support")
		}
		cursor := types.DeadLetterCursor{}
		for {
			records, next, done, err := p.DLQ.ExportPage(cursor)
			if err != nil {
				return status.Errorf(codes.Internal, "dead-letter checkpoint: %v", err)
			}
			if err := stream.Send(&types.ReplicationSnapshotChunk{Payload: &types.ReplicationSnapshotChunk_DeadLetters{DeadLetters: &types.ReplicationSnapshotDeadLetters{Records: records, Epoch: cutEpoch}}}); err != nil {
				return err
			}
			if done {
				break
			}
			cursor = next
		}
	}
	maxBytes := req.GetMaxBytes()
	if maxBytes <= 0 {
		maxBytes = 1<<63 - 1
	}
	var files []snapshotFile
	for _, file := range checkpoint {
		checksum, err := prefixCRC32(file.Path, file.Size)
		if err != nil {
			return status.Errorf(codes.Internal, "read snapshot file %s: %v", file.Filename, err)
		}
		files = append(files, snapshotFile{filename: file.Filename, path: file.Path, firstOffset: file.FirstOffset, lastOffset: file.LastOffset, fileSize: file.Size, crc32: checksum, isIndex: file.IsIndex})
	}

	// Files the follower kept from an interrupted transfer are not sent again
	// when they are unchanged. Closed segments never change, so a retry sends
	// only what the earlier attempt did not finish and what was written since.
	held := make(map[string]*types.ReplicationSnapshotHeader, len(req.GetHave()))
	for _, have := range req.GetHave() {
		held[snapshotFileKey(have.GetFilename(), have.GetIsIndex())] = have
	}

	const chunkSize = 1 << 20 // 1MB
	var sentBytes int64

	for _, f := range files {
		if have := held[snapshotFileKey(f.filename, f.isIndex)]; have != nil && have.GetFileSize() == f.fileSize && have.GetCrc32() == f.crc32 {
			if sendErr := stream.Send(&types.ReplicationSnapshotChunk{
				Payload: &types.ReplicationSnapshotChunk_Header{
					Header: &types.ReplicationSnapshotHeader{
						Filename:    f.filename,
						FirstOffset: f.firstOffset,
						LastOffset:  f.lastOffset,
						FileSize:    f.fileSize,
						Crc32:       f.crc32,
						IsIndex:     f.isIndex,
						Reuse:       true,
					},
				},
			}); sendErr != nil {
				return status.Errorf(codes.Internal, "send header: %v", sendErr)
			}
			continue
		}
		if sentBytes+f.fileSize > maxBytes {
			_ = stream.Send(&types.ReplicationSnapshotChunk{
				Payload: &types.ReplicationSnapshotChunk_Trailer{
					Trailer: &types.ReplicationSnapshotTrailer{
						Success:    false,
						Error:      fmt.Sprintf("snapshot exceeded max_bytes limit %d", maxBytes),
						LastOffset: lastOffset,
						Epoch:      cutEpoch,
					},
				},
			})
			return status.Errorf(codes.ResourceExhausted, "snapshot exceeded max_bytes limit %d", maxBytes)
		}

		// Send header.
		if sendErr := stream.Send(&types.ReplicationSnapshotChunk{
			Payload: &types.ReplicationSnapshotChunk_Header{
				Header: &types.ReplicationSnapshotHeader{
					Filename:    f.filename,
					FirstOffset: f.firstOffset,
					LastOffset:  f.lastOffset,
					FileSize:    f.fileSize,
					Crc32:       f.crc32,
					IsIndex:     f.isIndex,
				},
			},
		}); sendErr != nil {
			return status.Errorf(codes.Internal, "send header: %v", sendErr)
		}

		// Stream file contents in chunks.
		file, openErr := os.Open(f.path)
		if openErr != nil {
			return status.Errorf(codes.Internal, "open snapshot file %s: %v", f.filename, openErr)
		}
		// The file may be in use by the log still: what belongs to the
		// snapshot is its first fileSize bytes (see CheckpointCut.LinkTo).
		content := io.LimitReader(file, f.fileSize)
		buf := make([]byte, chunkSize)
		var fileBytes int64
		for {
			n, readErr := content.Read(buf)
			if n > 0 {
				if sendErr := stream.Send(&types.ReplicationSnapshotChunk{
					Payload: &types.ReplicationSnapshotChunk_Data{Data: buf[:n]},
				}); sendErr != nil {
					_ = file.Close()
					return status.Errorf(codes.Internal, "send data: %v", sendErr)
				}
				sentBytes += int64(n)
				fileBytes += int64(n)
			}
			if readErr == io.EOF {
				break
			}
			if readErr != nil {
				_ = file.Close()
				return status.Errorf(codes.Internal, "read snapshot file %s: %v", f.filename, readErr)
			}
		}
		_ = file.Close()
		if fileBytes != f.fileSize {
			return status.Errorf(codes.Aborted, "snapshot file %s: %v; try again", f.filename, errSnapshotCutShort)
		}
	}

	return stream.Send(&types.ReplicationSnapshotChunk{
		Payload: &types.ReplicationSnapshotChunk_Trailer{
			Trailer: &types.ReplicationSnapshotTrailer{
				Success:         true,
				LastOffset:      lastOffset,
				Epoch:           cutEpoch,
				LifecycleFormat: format,
				TermStartFormat: termFormat,
				RecoveryFormat:  recoveryFormat,
			},
		},
	})
}

// snapshotFileKey identifies a snapshot file: a segment and its index have
// different names, but the kind is part of the identity all the same.
func snapshotFileKey(filename string, isIndex bool) string {
	if isIndex {
		return "index/" + filename
	}
	return "segments/" + filename
}

// errSnapshotCutShort is why a snapshot ends before it is complete when the
// replica that sends it has discarded entries at the end of its log since the
// log was cut.
var errSnapshotCutShort = errors.New("the log was cut short after the snapshot of it was taken")

// prefixCRC32 computes the IEEE CRC32 of the first size bytes of a file.
func prefixCRC32(path string, size int64) (uint32, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer f.Close()

	h := crc32.NewIEEE()
	if _, err := io.CopyN(h, f, size); err == io.EOF {
		return 0, errSnapshotCutShort
	} else if err != nil {
		return 0, err
	}
	return h.Sum32(), nil
}
