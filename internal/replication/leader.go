// Package replication implements leader-to-follower WAL streaming, bulk snapshot
// install for catch-up, optional mTLS between nodes, and async cross-region
// event fan-out for CronosDB.
package replication

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"github.com/jatin711-debug/cronos_db_golang/internal/storage"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"hash/crc32"
	"log"
	"sync"
	"sync/atomic"
	"time"
)

var replicationLag = promauto.NewGaugeVec(
	prometheus.GaugeOpts{
		Name: "cronos_replication_lag",
		Help: "Replication lag per follower in events",
	},
	[]string{"follower", "partition"},
)

// Leader replicates a partition's WAL to its followers over gRPC
// (ReplicationService.Append). It sends synchronously and waits for a quorum of
// in-sync replicas (including itself) before returning success, so a publish
// that requires min-insync-replicas durability blocks until that many replicas
// have the data.
type Leader struct {
	mu                sync.RWMutex
	partitionID       int32
	nodeID            string // identity of this leader node
	epoch             int64
	followers         map[string]*FollowerInfo
	batchSize         int32         // catch-up chunk size
	flushInterval     time.Duration // reconnect/maintenance tick
	replicateTimeout  time.Duration
	minInSyncReplicas int // minimum ISR size (including leader) required to ack a write
	quit              chan struct{}
	startOnce         sync.Once
	quitOnce          sync.Once
	workers           sync.WaitGroup // sends and maintenance that may read partition stores
	wal               *storage.WAL
	tlsConfig         *MTLSConfig // optional mTLS for replication connections

	// progressSource returns the partition's consumer progress and a version
	// that changes whenever it does. Nil disables progress replication.
	progressSource  func() (uint64, []*types.ConsumerGroupProgress)
	progressVersion func() uint64
	progressPage    func(types.ProgressCursor) ([]*types.ConsumerGroupProgress, types.ProgressCursor, bool, error)
	// progressDelta returns what changed after a version, or ok=false when
	// only the full copy will do. Nil sends the full copy every time.
	progressDelta            func(since uint64) (groups []*types.ConsumerGroupProgress, version uint64, ok bool)
	deadLetterVersion        func() uint64
	deadLetterPage           func(types.DeadLetterCursor) ([]*types.DeadLetterRecord, types.DeadLetterCursor, bool, error)
	deadLetterCompactVersion uint64
	// quorumObserver is told, on every maintenance tick, how far the log is
	// replicated to a quorum. Nil when nothing needs to know.
	quorumObserver func(offset int64)
	// changeFeedSource returns how far the partition's change feed has got;
	// known is false when it has none. Nil sends nothing about it.
	changeFeedSource func() (offset int64, known bool)

	// newerTerm is the term of a newer leader that a follower has named, 0
	// while none has. See noteNewerTerm.
	newerTerm atomic.Int64
	// lifecycleFormat is the lifecycle record format of the partition's log,
	// 0 while it holds none. Versioned appends carry it with every request.
	lifecycleFormat atomic.Uint32
	termStartFormat atomic.Uint32
	termCommit      atomic.Pointer[termCommitState]
	// replicatedNext is one past the highest offset QuorumOffset has
	// returned, 0 while it has returned none. See ReplicatedThrough.
	replicatedNext atomic.Int64
	// supersededObserver is told once when newerTerm is first set.
	supersededObserver func(term int64)
}

// A separate generation prevents an old quorum calculation finishing after an
// epoch change from publishing its result as a commitment in the new term.
type termCommitState struct {
	epoch int64
	next  atomic.Int64
	// One past the fsynced local term-start offset, 0 before it is installed.
	// Every append after this point belongs to this leader's term, so quorum
	// checks need no disk read or flush on the publish/delivery paths.
	firstNext atomic.Int64
}

// FollowerInfo tracks a follower replica and its gRPC replication client state.
type FollowerInfo struct {
	mu sync.Mutex
	// ID is the follower's node identifier.
	ID string
	// Address is the follower's cluster gRPC address (serves ReplicationService).
	Address string
	// NextOffset is the next WAL offset the leader will send to this follower.
	NextOffset int64
	// LastAckTS is the unix timestamp of the last successful ack from the follower.
	LastAckTS int64
	// HighWatermark is the highest offset the follower has acknowledged.
	HighWatermark int64
	// Connected is true when a gRPC client is currently configured for the follower.
	Connected bool
	// LastError is the most recent replication error for this follower, if any.
	LastError error
	// InSync is true when the follower has acknowledged the leader's latest sends.
	InSync bool
	conn   *grpc.ClientConn
	client types.ReplicationServiceClient

	// sendTail is closed when the most recently queued send to this follower
	// finishes; the next send waits on it so batches reach the follower in
	// offset order even after Replicate has returned on quorum. Guarded by mu.
	sendTail chan struct{}
	// queued holds the batches queued for this follower and not sent yet, in
	// offset order. A send takes the ones queued behind it along (see
	// takeQueued). Guarded by mu.
	queued [][]*types.Event
	// pendingSends counts queued and in-flight sends. Guarded by mu.
	pendingSends int

	// progressSent is the consumer-progress version this follower last
	// acknowledged; progressSending marks a send in flight. Guarded by mu.
	progressSent         uint64
	progressSentAt       time.Time
	progressSending      bool
	progressCursor       types.ProgressCursor
	progressRoundVersion uint64
	progressRoundActive  bool
	progressRoundLogEnd  int64
	progressRoundReach   int64
	// progressRoundCarry holds, per group, the completions of the round that
	// lay at or beyond where the follower's log ended as their page was sent:
	// the follower left those, and they go with the next delta
	// (progressCarry). progressRoundShort is set when they are more than a
	// delta should carry, or a floor lay beyond the follower's log: it is
	// then sent the copy again once its log has grown.
	progressRoundCarry     map[string][]int64
	progressRoundCarried   int
	progressRoundShort     bool
	progressSentReach      int64
	deadLetterCursor       types.DeadLetterCursor
	deadLetterRoundVersion uint64
	deadLetterActive       bool
	deadLetterSent         uint64
	deadLetterSentAt       time.Time
	deadLetterCompactSent  uint64
	// progressSentLogEnd is where this follower's log ended, as far as the
	// leader knew, when that progress was sent. Guarded by mu.
	progressSentLogEnd int64
	// progressFullAt is when this follower last took a full copy of the
	// progress; zero means it has to be sent one before any delta. Guarded by
	// mu.
	progressFullAt time.Time
	// progressCarry holds, per group, completions a delta sent beyond the
	// follower's log end. The follower leaves those for later, so they go
	// again with the next delta once its log has grown. Guarded by mu.
	progressCarry map[string][]int64
	// feedSent is the change feed position sent with it, feedSentKnown whether
	// there was one. Guarded by mu.
	feedSent      int64
	feedSentKnown bool
	// progressFailing is set while sends keep failing, so that an unreachable
	// follower is logged once rather than on every maintenance tick.
	progressFailing bool
	// sendFailing does the same for log entries: it is set by the first failed
	// send and cleared by the next acknowledged append. Guarded by mu.
	sendFailing bool
	// logStartSent is the log start this follower was last told and
	// acknowledged. Guarded by mu.
	logStartSent int64
}

// progressResendInterval bounds how long a follower can go without a fresh
// copy of consumer progress even when nothing changed, which repairs a
// follower that lost its copy without the leader noticing.
const progressResendInterval = 30 * time.Second

// progressFullInterval bounds how long a follower is sent only deltas of the
// consumer progress before it gets the full copy again. Followers apply
// progress without syncing it, so a crash can lose a tail of it that no delta
// would send again. A follower that restarts normally gets the full copy at
// once: the leader's calls to it fail, and it is connected again. This is the
// backstop for a restart the leader did not notice. It is long because the
// full copy can be large: it holds every completion above each group's floor,
// and an event scheduled hours ahead holds the floor for those hours. What a
// follower lacks costs redeliveries if it comes to lead, never lost events.
const progressFullInterval = 30 * time.Minute

// maxPendingSendsPerFollower bounds the batches a slow follower may hold in
// memory. Beyond it the follower is skipped and later caught up from the WAL.
// Publishes wait for their quorum outside the partition's publish lock (see
// StartReplication), so a follower has a batch queued for every publish in
// flight on the partition; the bound leaves room for them.
const maxPendingSendsPerFollower = 64

// catchUpBytes bounds what one catch-up request carries, in bytes as well as
// in events. Events are up to megabytes each, and a request of five hundred of
// them is over the transport's message limit: a follower that cannot take what
// its leader sends it never catches up. A single event is not split, so a
// request can exceed the bound by one event.
const catchUpBytes = 8 << 20

// NewLeader creates a new leader. minInSyncReplicas is the minimum ISR size
// (including the leader itself) required to acknowledge a write as durable;
// 0 is treated as 1 (single-replica mode). nodeID is this leader's identity;
// tlsConfig may be nil for plaintext dev mode.
func NewLeader(partitionID int32, batchSize int32, flushInterval time.Duration, wal *storage.WAL, minInSyncReplicas int, nodeID string, tlsConfig *MTLSConfig) *Leader {
	if minInSyncReplicas <= 0 {
		minInSyncReplicas = 1
	}
	if batchSize <= 0 {
		batchSize = 500
	}
	if flushInterval <= 0 {
		flushInterval = 500 * time.Millisecond
	}
	if nodeID == "" {
		nodeID = "leader"
	}
	if wal != nil {
		wal.SetCurrentTerm(1)
	}
	return &Leader{
		partitionID:       partitionID,
		nodeID:            nodeID,
		epoch:             1,
		followers:         make(map[string]*FollowerInfo),
		batchSize:         batchSize,
		flushInterval:     flushInterval,
		replicateTimeout:  10 * time.Second,
		minInSyncReplicas: minInSyncReplicas,
		quit:              make(chan struct{}),
		wal:               wal,
		tlsConfig:         tlsConfig,
	}
}

// dialCredentials returns the gRPC transport credentials for replication:
// mTLS when configured, otherwise insecure (dev mode).
func (l *Leader) dialCredentials() (credentials.TransportCredentials, error) {
	if l.tlsConfig != nil && l.tlsConfig.Enabled {
		client, err := BuildClientTLS(l.tlsConfig)
		if err != nil {
			return nil, err
		}
		return client.Credentials(), nil
	}
	return insecure.NewCredentials(), nil
}

// AddFollower registers a follower and establishes its gRPC client. address is
// the follower's cluster gRPC address (where ReplicationService is served).
func (l *Leader) AddFollower(id, address string) error {
	l.mu.Lock()
	if l.stopped() {
		l.mu.Unlock()
		return errLeaderStopped
	}
	if existing, ok := l.followers[id]; ok {
		// Update the address if it changed; otherwise idempotent no-op so the
		// cluster reconcile loop can call this repeatedly.
		if existing.Address == address {
			l.mu.Unlock()
			return nil
		}
		existing.Address = address
		l.mu.Unlock()
		l.connectFollower(id, address)
		return nil
	}

	nextOffset := int64(0)
	if l.wal != nil {
		nextOffset = l.wal.GetNextOffset()
	}
	l.followers[id] = &FollowerInfo{
		ID:         id,
		Address:    address,
		NextOffset: nextOffset,
		Connected:  false,
		InSync:     false,
	}
	l.mu.Unlock()

	l.connectFollower(id, address)
	return nil
}

// connectFollower creates (or recreates) the gRPC client for a follower. The
// gRPC client dials lazily, so connectivity is confirmed on the first Append.
func (l *Leader) connectFollower(id, address string) {
	creds, err := l.dialCredentials()
	if err != nil {
		log.Printf("[LEADER] Failed to build replication credentials for follower %s: %v", id, err)
		return
	}

	conn, err := grpc.NewClient(address,
		grpc.WithTransportCredentials(creds),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallRecvMsgSize(64*1024*1024),
			grpc.MaxCallSendMsgSize(64*1024*1024),
		),
	)
	if err != nil {
		log.Printf("[LEADER] Failed to create replication client to follower %s at %s: %v", id, address, err)
		return
	}
	client := types.NewReplicationServiceClient(conn)

	l.mu.RLock()
	f, ok := l.followers[id]
	if !ok || l.stopped() || f.Address != address {
		l.mu.RUnlock()
		_ = conn.Close()
		return
	}

	// A concurrent Stop or RemoveFollower must see this connection before
	// closing the follower. Otherwise a late dial can reopen a stopped node.
	f.mu.Lock()
	l.mu.RUnlock()
	if f.conn != nil {
		_ = f.conn.Close()
	}
	f.conn = conn
	f.client = client
	f.Connected = true
	f.progressSentAt = time.Time{} // a reconnected follower gets progress again
	f.progressFullAt = time.Time{} // in full: it may have lost what it had
	f.progressCarry = nil
	f.progressRoundActive = false
	f.deadLetterActive = false
	f.deadLetterSentAt = time.Time{}
	f.deadLetterCompactSent = 0
	f.mu.Unlock()

	log.Printf("[LEADER] Connected to follower %s at %s (gRPC replication)", id, address)
}

// FollowerIDs returns the IDs of the followers this leader replicates to.
func (l *Leader) FollowerIDs() []string {
	l.mu.RLock()
	defer l.mu.RUnlock()
	ids := make([]string, 0, len(l.followers))
	for id := range l.followers {
		ids = append(ids, id)
	}
	return ids
}

// RemoveFollower removes a follower and closes its connection.
func (l *Leader) RemoveFollower(id string) error {
	l.mu.Lock()
	follower, exists := l.followers[id]
	if !exists {
		l.mu.Unlock()
		return fmt.Errorf("follower %s not found", id)
	}
	delete(l.followers, id)
	replicationLag.DeleteLabelValues(id, l.partitionLabel())
	l.mu.Unlock()

	follower.mu.Lock()
	if follower.conn != nil {
		_ = follower.conn.Close()
		follower.conn = nil
		follower.client = nil
	}
	follower.Connected = false
	follower.mu.Unlock()
	return nil
}

// SetLifecycleFormat marks the partition's log as one that may hold lifecycle
// records of the given format. Every append, catch-up and probe uses a versioned
// RPC: AppendLifecycle, or AppendTermStart carrying both formats. A follower of
// an older build answers Unimplemented and receives nothing more of this log.
func (l *Leader) SetLifecycleFormat(format uint32) {
	l.lifecycleFormat.Store(format)
}

func (l *Leader) SetTermStartFormat(format uint32) {
	if format > 0 && l.termCommit.Load() == nil {
		l.termCommit.CompareAndSwap(nil, &termCommitState{epoch: l.GetEpoch()})
	}
	l.termStartFormat.Store(format)
}

func (l *Leader) SetTermStartOffset(offset, epoch int64) {
	if state := l.termCommit.Load(); state != nil && state.epoch == epoch && l.GetEpoch() == epoch && offset >= 0 {
		state.firstNext.CompareAndSwap(0, offset+1)
	}
}

// SetReplicateTimeout sets the deadline for one Append RPC to a follower.
// Non-positive values keep the current setting.
func (l *Leader) SetReplicateTimeout(timeout time.Duration) {
	if timeout <= 0 {
		return
	}
	l.mu.Lock()
	l.replicateTimeout = timeout
	l.mu.Unlock()
}

func (l *Leader) getReplicateTimeout() time.Duration {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.replicateTimeout
}

// GetEpoch returns the current epoch.
func (l *Leader) GetEpoch() int64 {
	return atomic.LoadInt64(&l.epoch)
}

// SetEpoch sets the epoch (used during leader election) and propagates the term
// to the WAL so new records carry it. epoch is stored atomically to match the
// atomic reads in appendToFollower/GetTerm (mixing a mutex write with atomic
// reads is a data race).
func (l *Leader) SetEpoch(epoch int64) {
	if l.GetEpoch() != epoch && l.termCommit.Load() != nil {
		l.termCommit.Store(&termCommitState{epoch: epoch})
	}
	atomic.StoreInt64(&l.epoch, epoch)
	if l.wal != nil {
		l.wal.SetCurrentTerm(epoch)
	}
	// Given a term at least as new as the one a follower named, this is the
	// leader again.
	if newer := l.newerTerm.Load(); newer > 0 && epoch >= newer {
		l.newerTerm.CompareAndSwap(newer, 0)
	}
}

// GetFollowerOffsets returns the high watermark offset for each follower.
func (l *Leader) GetFollowerOffsets() map[string]int64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	offsets := make(map[string]int64, len(l.followers))
	for id, follower := range l.followers {
		follower.mu.Lock()
		offsets[id] = follower.HighWatermark
		follower.mu.Unlock()
	}
	return offsets
}

// QueryPosition asks the replica at addr where its log for a partition ends.
//
// With fenceEpoch above zero the replica first stops accepting leaders of an
// older epoch (see partition.PartitionManager.FenceLocalReplica).
func QueryPosition(ctx context.Context, addr string, partitionID int32, fenceEpoch int64, tlsConfig *MTLSConfig) (*types.ReplicationPositionResponse, error) {
	conn, err := dialReplica(addr, tlsConfig)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	return types.NewReplicationServiceClient(conn).Position(ctx, &types.ReplicationPositionRequest{PartitionId: partitionID, FenceEpoch: fenceEpoch})
}

// QueryLeaderReport asks the node at addr for the in-sync replicas and the
// offsets of every partition it leads.
func QueryLeaderReport(ctx context.Context, addr string, tlsConfig *MTLSConfig) (*types.ReplicationLeaderReportResponse, error) {
	conn, err := dialReplica(addr, tlsConfig)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	return types.NewReplicationServiceClient(conn).LeaderReport(ctx, &types.ReplicationLeaderReportRequest{})
}

// dialReplica opens a connection to the replication service of the node at
// addr, with the cluster's certificates when replication TLS is on.
func dialReplica(addr string, tlsConfig *MTLSConfig) (*grpc.ClientConn, error) {
	var creds credentials.TransportCredentials = insecure.NewCredentials()
	if tlsConfig != nil && tlsConfig.Enabled {
		client, err := BuildClientTLS(tlsConfig)
		if err != nil {
			return nil, err
		}
		creds = client.Credentials()
	}
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(creds))
	if err != nil {
		return nil, fmt.Errorf("dial replica %s: %w", addr, err)
	}
	return conn, nil
}

var errLeaderStopped = errors.New("replication leader stopped; retry against the partition leader")

func (l *Leader) stopped() bool {
	select {
	case <-l.quit:
		return true
	default:
		return false
	}
}

// Stop interrupts follower RPCs and waits until no maintenance task or send
// can still read the partition stores. Safe to call multiple times.
func (l *Leader) Stop() {
	l.quitOnce.Do(func() {
		l.mu.Lock()
		close(l.quit)
		for _, f := range l.followers {
			f.mu.Lock()
			if f.conn != nil {
				_ = f.conn.Close()
			}
			f.conn, f.client = nil, nil
			f.Connected, f.InSync = false, false
			f.mu.Unlock()
		}
		l.mu.Unlock()
		l.workers.Wait()
	})
}

// GetStats returns leader statistics.
func (l *Leader) GetStats() *LeaderStats {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return &LeaderStats{
		Followers:          int64(len(l.followers)),
		ConnectedFollowers: l.countConnectedFollowers(),
		InSyncFollowers:    l.countInSyncFollowers(),
		HighWatermark:      l.getHighWatermarkLocked(),
		Epoch:              l.GetEpoch(),
	}
}

func (l *Leader) countConnectedFollowers() int64 {
	var count int64
	for _, follower := range l.followers {
		follower.mu.Lock()
		ok := follower.Connected
		follower.mu.Unlock()
		if ok {
			count++
		}
	}
	return count
}

func (l *Leader) countInSyncFollowers() int64 {
	var count int64
	for _, follower := range l.followers {
		follower.mu.Lock()
		ok := follower.InSync
		follower.mu.Unlock()
		if ok {
			count++
		}
	}
	return count
}

// computeBatchChecksum returns a CRC32 over the event payloads, offsets, and
// terms in a replication batch. It also ensures each event has a per-payload
// checksum populated.
func computeBatchChecksum(events []*types.Event) uint32 {
	h := crc32.NewIEEE()
	buf := make([]byte, 20)
	for _, e := range events {
		if e.Checksum == 0 {
			e.Checksum = crc32.ChecksumIEEE(e.Payload)
		}
		binary.BigEndian.PutUint64(buf[0:8], uint64(e.Offset))
		binary.BigEndian.PutUint64(buf[8:16], uint64(e.Term))
		binary.BigEndian.PutUint32(buf[16:20], e.Checksum)
		h.Write(buf)
		h.Write(e.Payload)
	}
	return h.Sum32()
}

// LeaderStats is a snapshot of replication leader health for a partition.
type LeaderStats struct {
	// Followers is the number of registered followers.
	Followers int64
	// ConnectedFollowers is how many followers currently have a live client connection.
	ConnectedFollowers int64
	// InSyncFollowers is how many followers are in the in-sync replica set.
	InSyncFollowers int64
	// HighWatermark is the quorum-committed high-watermark offset.
	HighWatermark int64
	// Epoch is the current leadership epoch for the partition.
	Epoch int64
}
