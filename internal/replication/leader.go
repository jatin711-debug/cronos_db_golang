// Package replication implements leader-to-follower WAL streaming, bulk snapshot
// install for catch-up, optional mTLS between nodes, and async cross-region
// event fan-out for CronosDB.
package replication

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"log"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/internal/lifecycle"
	"github.com/jatin711-debug/cronos_db_golang/internal/logcontrol"
	"github.com/jatin711-debug/cronos_db_golang/internal/storage"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"github.com/jatin711-debug/cronos_db_golang/pkg/utils"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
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

// Replicate sends an event batch to all connected followers and returns as
// soon as a quorum (min-insync-replicas, counting the leader) has acked, or as
// soon as that quorum can no longer be reached. Sends still in flight continue
// in the background, so one slow follower does not hold every publish for the
// full replication timeout. events must be contiguous and start at the offset
// the followers expect; the caller (publish path) serializes appends and
// replication per partition. RF=1 (no followers, minISR<=1) is a no-op.
func (l *Leader) Replicate(events []*types.Event) error {
	pending, err := l.StartReplication(events)
	if err != nil {
		return err
	}
	return pending.Wait()
}

// PendingReplication is a batch whose sends to the followers are queued in log
// order. Wait reports when a quorum holds it.
type PendingReplication struct {
	l        *Leader
	results  chan error
	queued   int
	minISR   int
	settled  bool // nothing to wait for
	lastSent int64
}

// StartReplication queues events for every connected follower, after what is
// already queued for it, and returns without waiting for them. The caller
// serializes appends and StartReplication per partition, which keeps the
// sends in offset order; the wait for the quorum can then happen outside that
// lock. A publish used to hold it for the whole round trip: the leader took
// one publish per partition at a time, each paying its own fsync, the
// network and a follower's fsync in turn.
func (l *Leader) StartReplication(events []*types.Event) (*PendingReplication, error) {
	if l.stopped() {
		return nil, errLeaderStopped
	}
	if len(events) == 0 {
		return &PendingReplication{settled: true}, nil
	}
	if term := l.newerTerm.Load(); term > 0 {
		return nil, fmt.Errorf("partition %d has a leader of term %d; this one, of term %d, takes no more publishes", l.partitionID, term, l.GetEpoch())
	}
	start, err := l.termStartAfter(events[len(events)-1].Offset)
	if err != nil {
		return nil, err
	}
	if start != nil {
		events = []*types.Event{start}
	}

	l.mu.RLock()
	followers := make([]*FollowerInfo, 0, len(l.followers))
	for _, f := range l.followers {
		followers = append(followers, f)
	}
	minISR := l.minInSyncReplicas
	l.mu.RUnlock()
	if minISR <= 0 {
		minISR = 1
	}

	// Connected followers are those with a live gRPC client.
	connected := make([]*FollowerInfo, 0, len(followers))
	for _, f := range followers {
		f.mu.Lock()
		ok := f.client != nil
		f.mu.Unlock()
		if ok {
			connected = append(connected, f)
		}
	}

	if len(connected) == 0 {
		// No followers to replicate to. Only acceptable when the leader alone
		// satisfies the durability requirement (RF=1 / minISR<=1).
		if minISR > 1 {
			return nil, fmt.Errorf("not enough replicas: min-insync-replicas=%d but no connected followers for partition %d", minISR, l.partitionID)
		}
		return &PendingReplication{settled: true}, nil
	}

	// Checksums are filled in once, before any send starts: the per-follower
	// sends run concurrently and share these events.
	checksum := computeBatchChecksum(events)

	pending := &PendingReplication{l: l, results: make(chan error, len(connected)), minISR: minISR, lastSent: events[len(events)-1].Offset}
	for _, f := range connected {
		if l.queueSend(f, events, checksum, pending.results) {
			pending.queued++
		}
	}
	return pending, nil
}

// Wait returns once a quorum (min-insync-replicas, counting the leader) has
// acknowledged the batch, or as soon as that quorum can no longer be reached.
// Sends still in flight continue in the background.
//
// The leader is counted as holding the batch. A caller that appended it
// without waiting for its sync (storage.WAL.AppendBatchDeferred) waits for
// that sync as well before it takes the batch for replicated.
func (p *PendingReplication) Wait() error {
	if p.settled {
		return nil
	}
	l := p.l
	acks := 1 // the leader itself has the data in its WAL
	for outstanding := p.queued; acks < p.minISR && outstanding > 0 && acks+outstanding >= p.minISR; outstanding-- {
		if err := <-p.results; err == nil {
			acks++
		} else if term := l.newerTerm.Load(); term > 0 {
			// A follower has just answered for a newer leader. The others
			// will say the same or nothing; a leader that waited for one it
			// cannot reach held its publisher for the whole timeout.
			return fmt.Errorf("partition %d has a leader of term %d; this one, of term %d, takes no more publishes", l.partitionID, term, l.GetEpoch())
		}
	}

	if acks < p.minISR {
		return fmt.Errorf("replication quorum not met: %d of %d required in-sync replicas acked (partition %d, offset %d)",
			acks, p.minISR, l.partitionID, p.lastSent)
	}
	return nil
}

// termStartAfter returns this term's start record when it comes after offset
// last, and nil otherwise. In term-start mode an entry of an earlier term is
// committed only together with an entry of the current one (see
// docs/REPLICATION_TERM_START.md), and the first of those is the start record.
// A publish retried after this node took over leadership can concern such an
// entry: replicating it alone put it on a quorum without committing it, and
// the publisher was told it was committed. Replicating through the start
// record covers it, as followers hold a prefix of this log.
func (l *Leader) termStartAfter(last int64) (*types.Event, error) {
	state := l.termCommit.Load()
	if state == nil || state.epoch != l.GetEpoch() || l.wal == nil {
		return nil, nil
	}
	first := state.firstNext.Load()
	if first <= 0 || first-1 <= last {
		return nil, nil
	}
	start, err := l.wal.ReadEvent(first - 1)
	if err != nil {
		return nil, fmt.Errorf("read the start of term %d at offset %d: %w", state.epoch, first-1, err)
	}
	return start, nil
}

// queueSend starts an ordered send of events to one follower and reports its
// outcome on results. It returns false, without sending, when the follower
// already has maxPendingSendsPerFollower batches outstanding; that follower is
// caught up from the WAL by a later send or by the maintenance loop.
func (l *Leader) queueSend(f *FollowerInfo, events []*types.Event, checksum uint32, results chan<- error) bool {
	return l.queueFollowerWork(f, events, results, func() error {
		batch, batchChecksum := l.takeQueued(f, events, checksum)
		if batch == nil {
			return nil // an earlier send carried it
		}
		err := l.sendToFollower(f, batch, batchChecksum)
		if err != nil {
			l.logSendFailure(f, "Replicate to", err)
		}
		return err
	})
}

// takeQueued returns what a send to a follower carries: its own batch and the
// batches queued behind it that continue it, up to catchUpBytes, so a
// follower with publishes waiting takes them in one append and one sync.
// Those batches' own sends then find the follower has them and finish
// without a request: takeQueued returns nothing for a batch the follower has
// acknowledged. The batches are shared by every follower's send, so they are
// copied, not extended.
//
// A send used to carry its own batch alone. Publishes wait for their quorum
// outside the partition's publish lock, so a follower can have many queued,
// and each cost it a round trip and a sync.
//
// And a send whose batch had been carried already used to take what was
// queued behind it all the same, and send what of that was new. Its publish
// was replicated, and was told so only after that request, and after one more
// for every send still ahead of it in the queue: with sixteen publishers a
// publish waited about ten round trips for an answer its follower had given
// in the first, and each request carried one or two events.
func (l *Leader) takeQueued(f *FollowerInfo, own []*types.Event, checksum uint32) ([]*types.Event, uint32) {
	f.mu.Lock()
	defer f.mu.Unlock()
	// Everything before this batch has been sent: sends run in queue order.
	for i, batch := range f.queued {
		if &batch[0] == &own[0] {
			clear(f.queued[:i+1])
			f.queued = f.queued[i+1:]
			break
		}
	}
	// What decides is how far the follower has acknowledged this log, as in
	// sendToFollower.
	if f.LastAckTS > 0 && f.NextOffset >= 0 && f.HighWatermark >= own[len(own)-1].Offset {
		return nil, 0
	}
	next := own[len(own)-1].Offset + 1
	size := eventsSize(own)
	var merged []*types.Event
	for _, batch := range f.queued {
		batchSize := eventsSize(batch)
		if batch[0].Offset != next || size+batchSize > catchUpBytes {
			break
		}
		if merged == nil {
			merged = append(make([]*types.Event, 0, 2*len(own)), own...)
		}
		merged = append(merged, batch...)
		next, size = batch[len(batch)-1].Offset+1, size+batchSize
	}
	if merged == nil {
		return own, checksum
	}
	return merged, computeBatchChecksum(merged)
}

// eventsSize approximates what events take in a replication request.
func eventsSize(events []*types.Event) int {
	n := 0
	for _, e := range events {
		n += 128 + len(e.Payload) + len(e.MessageId) + len(e.Topic)
	}
	return n
}

// logSendFailure reports a failed send to a follower once per outage. A busy
// leader with a dead follower would otherwise log every batch it publishes
// and every maintenance tick until the follower returns or is removed.
func (l *Leader) logSendFailure(f *FollowerInfo, what string, err error) {
	f.mu.Lock()
	first := !f.sendFailing
	f.sendFailing = true
	f.mu.Unlock()
	if first {
		log.Printf("[LEADER] %s follower %s failed (partition %d); further failures are not logged until it acknowledges again: %v", what, f.ID, l.partitionID, err)
	}
}

// queueFollowerWork runs work after everything already queued for the
// follower, so its appends stay in offset order. Maintenance passes nil
// for both events and results.
func (l *Leader) queueFollowerWork(f *FollowerInfo, events []*types.Event, results chan<- error, work func() error) bool {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if l.stopped() {
		return false
	}
	f.mu.Lock()
	if f.pendingSends >= maxPendingSendsPerFollower {
		f.InSync = false
		f.mu.Unlock()
		return false
	}
	f.pendingSends++
	// Publish the batch before its goroutine can call takeQueued. Otherwise
	// a fast send can finish first and leave its payload stuck in the queue.
	if len(events) > 0 {
		f.queued = append(f.queued, events)
	}
	prev := f.sendTail
	done := make(chan struct{})
	f.sendTail = done
	f.mu.Unlock()

	l.workers.Go(func() {
		if prev != nil {
			<-prev
		}
		err := work()
		f.mu.Lock()
		f.pendingSends--
		f.mu.Unlock()
		close(done)
		if results != nil {
			results <- err
		}
	})
	return true
}

// sendToFollower delivers events to one follower, catching it up first if it is
// behind the batch's starting offset (e.g. a follower that joined after the
// leader already had data, or one that was skipped while it was slow).
func (l *Leader) sendToFollower(f *FollowerInfo, events []*types.Event, checksum uint32) error {
	startOffset := events[0].Offset

	// A follower that has acked before has reported its own next offset.
	f.mu.Lock()
	known := f.LastAckTS > 0 && f.NextOffset >= 0
	next := f.NextOffset
	held := f.HighWatermark
	f.mu.Unlock()
	switch {
	case !known:
	case next < startOffset && l.wal != nil:
		// Behind this batch: the append would only be rejected after shipping
		// the whole payload, so fill the gap from the WAL first.
		if err := l.catchUpFollower(f, next, startOffset); err != nil {
			return err
		}
	case held >= startOffset:
		// A catch-up read from the WAL already delivered the start of this
		// batch, and the follower acknowledged it. Send only what is missing.
		//
		// What decides is how far the follower has acknowledged this log, not
		// where its own log ends. A follower that has gone over to a newer
		// leader reports, with its refusal, a log that may reach past this
		// batch and holds other entries there; taking that for this batch
		// counted a publish as replicated that the follower never had.
		if held >= events[len(events)-1].Offset {
			return nil
		}
		events = events[held+1-startOffset:]
		startOffset = held + 1
		checksum = computeBatchChecksum(events)
	}

	err := l.appendToFollower(f, events, checksum)
	if err == nil {
		return nil
	}

	// The follower rejected the append and reported where it actually is. If it
	// is behind, ship the missing range from the leader WAL, then retry once.
	f.mu.Lock()
	next = f.NextOffset
	client := f.client
	f.mu.Unlock()
	if client != nil && next >= 0 && next < startOffset {
		if cuErr := l.catchUpFollower(f, next, startOffset); cuErr != nil {
			return cuErr
		}
		return l.appendToFollower(f, events, checksum)
	}
	return err
}

// noAnswer reports whether a call failed without the follower having answered
// it: it ran out of time, or the connection was lost.
func noAnswer(err error) bool {
	switch status.Code(err) {
	case codes.DeadlineExceeded, codes.Unavailable:
		return true
	}
	return false
}

// catchUpFollower ships events in [from, to) from the leader's WAL to the
// follower in chunks, advancing on each ack.
func (l *Leader) catchUpFollower(f *FollowerInfo, from, to int64) error {
	if l.wal == nil {
		return fmt.Errorf("no WAL available for catch-up")
	}
	chunk := int64(l.batchSize)
	if chunk <= 0 {
		chunk = 500
	}
	if start := l.wal.GetFirstOffset(); from < start {
		// The follower needs entries this log no longer holds. It is told
		// where the log starts: if its own ends before that, it restarts there.
		// Sending then begins at the start of this log, whatever the follower
		// answered about its own; it compares what it holds from there on
		// entry by entry.
		err := l.appendToFollower(f, nil, 0)
		f.mu.Lock()
		reachable := f.Connected
		f.mu.Unlock()
		if err != nil && !reachable {
			return err
		}
		from = start
	}
	for from < to {
		end := from + chunk
		if end > to {
			end = to
		}
		events, err := l.wal.ReadEventsWithin(from, end-1, catchUpBytes)
		if err != nil {
			return fmt.Errorf("catch-up read [%d,%d) for follower %s: %w", from, end, f.ID, err)
		}
		if len(events) == 0 {
			break
		}
		if err := l.appendToFollower(f, events, computeBatchChecksum(events)); err != nil {
			return err
		}
		f.mu.Lock()
		next := f.NextOffset
		f.mu.Unlock()
		if next <= from {
			return fmt.Errorf("catch-up for follower %s made no progress at offset %d", f.ID, from)
		}
		from = next
	}
	return nil
}

// appendToFollower performs one ReplicationService.Append RPC for a contiguous
// batch and updates the follower's tracked offsets/in-sync state from the reply.
func (l *Leader) appendToFollower(f *FollowerInfo, events []*types.Event, checksum uint32) error {
	f.mu.Lock()
	client := f.client
	f.mu.Unlock()
	if client == nil {
		return fmt.Errorf("follower %s has no replication client", f.ID)
	}

	req := &types.ReplicationAppendRequest{
		PartitionId: l.partitionID,
		Events:      events,
		Term:        atomic.LoadInt64(&l.epoch),
		LeaderId:    l.nodeID,
		Checksum:    checksum,
	}
	// Every request names the entry it follows, so the follower can tell
	// whether its log still agrees with this one there. A request without
	// events is a probe: it asks about the end of this leader's log.
	prev, lastSent := int64(-1), int64(-1)
	if len(events) > 0 {
		req.ExpectedNextOffset = events[0].Offset
		prev, lastSent = events[0].Offset-1, events[len(events)-1].Offset
	} else if l.wal != nil {
		prev = l.wal.GetLastOffset()
	}
	if prev >= 0 {
		req.HasPrevLog, req.PrevLogOffset, req.PrevLogTerm = true, prev, l.getPrevLogTerm(prev)
	}
	if l.wal != nil {
		// A new replica cannot skip the discarded WAL prefix until it has
		// durable copies of the failed deliveries that prefix contained.
		if l.followerHasDeadLetters(f) {
			req.LogStartOffset = l.wal.GetFirstOffset()
		}
		// Where this log ends. A follower that holds more, written under
		// another leader, drops it: a new leader that takes no publishes
		// would otherwise never send anything that replaces such a tail.
		req.LeaderLogEnd = max(l.wal.GetNextOffset(), lastSent+1)
	}

	ctx, cancel := context.WithTimeout(context.Background(), l.getReplicateTimeout())
	defer cancel()
	resp, err := l.sendAppend(ctx, client, req)
	if err != nil {
		f.mu.Lock()
		// A follower that does not implement AppendLifecycle answered, and its
		// connection is fine; it cannot hold this log. Nothing was sent at all
		// when a lifecycle record had no versioned append to go in.
		refused := status.Code(err) == codes.Unimplemented || errors.Is(err, errLifecycleWithoutFormat)
		f.Connected = refused && f.Connected
		f.InSync = false
		f.LastError = err
		// A call that got no answer may have gone into a connection that
		// carries nothing any more. When the network returns, such a
		// connection does not at once: what waits in it is resent at
		// intervals that have grown to as much as minutes. The next call
		// gets a connection of its own (see reconnectDeadFollowers).
		if f.client == client && f.conn != nil && noAnswer(err) {
			_ = f.conn.Close()
			f.conn, f.client = nil, nil
		}
		f.mu.Unlock()
		return fmt.Errorf("append RPC to follower %s: %w", f.ID, err)
	}
	if !resp.GetSuccess() {
		f.mu.Lock()
		switch {
		case resp.GetLogMismatch():
			// The follower's log departs from this one at or before prev: it
			// kept entries written under another leader. Send again from where
			// the two still agree; the follower replaces what differs. Until
			// then nothing of its log counts as a copy of this one.
			f.NextOffset = l.resendFrom(resp.GetConflictTerm(), resp.GetConflictFirstOffset(), prev)
			f.HighWatermark = -1
			f.LastAckTS = time.Now().UnixMilli() // it has answered: catch-up may start
		case resp.GetNextOffset() > 0 || resp.GetLastOffset() < 0:
			// A rejection reports where the follower's log ends. Next offset 0 is
			// only believed together with last offset -1, an explicitly empty log;
			// on its own it is indistinguishable from a reply that carries nothing.
			f.NextOffset = resp.GetNextOffset()
			// That is where sending resumes, and no more: it says nothing of
			// what the follower's log holds. A log that now ends earlier than
			// was acknowledged does say that less of this one is held.
			f.HighWatermark = min(f.HighWatermark, resp.GetNextOffset()-1)
		}
		f.InSync = false
		f.LastError = fmt.Errorf("%s", resp.GetError())
		f.mu.Unlock()
		if resp.GetTerm() > req.GetTerm() {
			l.noteNewerTerm(resp.GetTerm())
		}
		return fmt.Errorf("follower %s rejected append: %s", f.ID, resp.GetError())
	}

	// The follower's log is known to match this one only as far as this
	// request reached: through its last entry, or for a probe through prev if
	// the follower holds that entry. Beyond that the follower may hold entries
	// of an older leader, which must neither count as replicated nor be taken
	// for a reason to skip sending.
	matched := lastSent
	if len(events) == 0 {
		matched = -1
		if resp.GetLastOffset() >= prev {
			matched = prev
		}
	}
	next := resp.GetNextOffset()
	if matched >= 0 {
		next = min(next, matched+1)
	}
	// A follower that answers with an empty log while this leader's log is
	// empty too holds all of it, though there is no entry it could match.
	// Without this a partition nobody had written to showed its followers
	// out of sync. Only reports of the in-sync replicas read InSync; what is
	// replicated is decided from what followers acknowledged.
	bothEmpty := matched < 0 && resp.GetLastOffset() < 0 && l.wal != nil && l.wal.GetLastOffset() < 0

	f.mu.Lock()
	if f.client != client {
		f.mu.Unlock()
		return fmt.Errorf("replication connection to follower %s changed during append", f.ID)
	}
	if len(events) == 0 && matched < 0 {
		// An empty probe from a leader whose log grew past the follower does
		// not match prev, but must not clobber already-acknowledged progress to -1.
		f.HighWatermark = min(f.HighWatermark, resp.GetLastOffset())
	} else {
		f.HighWatermark = min(resp.GetLastOffset(), matched)
	}
	f.NextOffset = next
	f.InSync = matched >= 0 || bothEmpty
	f.Connected = true
	f.LastAckTS = time.Now().UnixMilli()
	f.LastError = nil
	f.logStartSent = max(f.logStartSent, req.GetLogStartOffset())
	recovered := f.sendFailing
	f.sendFailing = false
	f.mu.Unlock()
	if recovered {
		log.Printf("[LEADER] Follower %s acknowledges appends again (partition %d, through offset %d)", f.ID, l.partitionID, resp.GetLastOffset())
	}

	if l.wal != nil {
		lag := l.wal.GetHighWatermark() - resp.GetLastOffset()
		if lag < 0 {
			lag = 0
		}
		replicationLag.WithLabelValues(f.ID, fmt.Sprintf("%d", l.partitionID)).Set(float64(lag))
	}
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

// errLifecycleWithoutFormat is the refusal to send a lifecycle record through
// the plain append: a follower of an older build would store it as an event.
var errLifecycleWithoutFormat = errors.New("lifecycle records in a log without a lifecycle format; refusing to send them through the plain append")

// sendAppend uses the versioned protocol required by this partition's log,
// including for empty probes. It never falls back to a legacy append.
func (l *Leader) sendAppend(ctx context.Context, client types.ReplicationServiceClient, req *types.ReplicationAppendRequest) (*types.ReplicationAppendResponse, error) {
	if format := l.termStartFormat.Load(); format > 0 {
		return client.AppendTermStart(ctx, &types.ReplicationTermAppendRequest{TermStartFormat: format, LifecycleFormat: l.lifecycleFormat.Load(), Append: req})
	}
	for _, e := range req.GetEvents() {
		if logcontrol.IsTermStart(e) {
			return nil, errLifecycleWithoutFormat
		}
	}
	if format := l.lifecycleFormat.Load(); format > 0 {
		return client.AppendLifecycle(ctx, &types.ReplicationLifecycleAppendRequest{LifecycleFormat: format, Append: req})
	}
	for _, e := range req.GetEvents() {
		if lifecycle.HasReservedMeta(e) {
			return nil, errLifecycleWithoutFormat
		}
	}
	return client.Append(ctx, req)
}

// getPrevLogTerm returns the term of the log entry at the given offset, or 0
// when it cannot be read, which tells the follower not to compare.
func (l *Leader) getPrevLogTerm(offset int64) int64 {
	if offset < 0 || l.wal == nil {
		return 0
	}
	if term, err := l.wal.GetTermForOffset(offset); err == nil && term > 0 {
		return term
	}
	return 0
}

// resendFrom is where to resume a follower whose entry at prev was written in
// conflictTerm, a different term than this leader's entry there. If this log
// has entries of that term the follower may share them, and sending resumes
// after the last one; otherwise it resumes at the follower's first entry of
// that term. Either way it resumes no later than prev, so every round goes
// further back until the logs agree.
func (l *Leader) resendFrom(conflictTerm, conflictFirstOffset, prev int64) int64 {
	from := conflictFirstOffset
	if l.wal != nil {
		if last := l.wal.LastOffsetOfTerm(conflictTerm); last >= 0 {
			from = last + 1
		}
	}
	return max(min(from, prev), 0)
}

// GetHighWatermark returns the minimum high watermark across in-sync followers.
func (l *Leader) GetHighWatermark() int64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.getHighWatermarkLocked()
}

func (l *Leader) getHighWatermarkLocked() int64 {
	if len(l.followers) == 0 {
		return 0
	}
	minWatermark := int64(-1)
	for _, follower := range l.followers {
		follower.mu.Lock()
		inSync := follower.InSync
		hw := follower.HighWatermark
		follower.mu.Unlock()
		if !inSync {
			continue
		}
		if minWatermark == -1 || hw < minWatermark {
			minWatermark = hw
		}
	}
	if minWatermark == -1 {
		return 0
	}
	return minWatermark
}

// QuorumOffset returns the committed offset, or -1 before any commitment is
// proved. Term-start mode requires current-term replication and preserves the
// proof after quorum loss. Legacy mode returns the current replica-count bound.
func (l *Leader) QuorumOffset() int64 {
	state := l.termCommit.Load()
	if state == nil {
		return l.replicaCountOffset()
	}
	if state.epoch != l.GetEpoch() || l.newerTerm.Load() > 0 {
		return -1
	}
	candidate := l.replicaCountOffset()
	if first := state.firstNext.Load(); first > 0 && candidate+1 >= first {
		for known := state.next.Load(); candidate+1 > known; known = state.next.Load() {
			if state.next.CompareAndSwap(known, candidate+1) {
				break
			}
		}
	}
	if l.termCommit.Load() != state || state.epoch != l.GetEpoch() || l.newerTerm.Load() > 0 {
		return -1
	}
	return state.next.Load() - 1
}

// replicaCountOffset is replication evidence, not by itself a commit proof for
// an older-term entry. Legacy partitions retain it during rolling upgrades.
func (l *Leader) replicaCountOffset() int64 {
	if l.newerTerm.Load() > 0 {
		return -1 // what the followers hold now is another leader's log
	}
	// The leader is one of the replicas counted, and holds an entry once it is
	// durable in its own log. A publish sends its entries to the followers
	// while the leader's disk still works on them, so a follower can have
	// acknowledged an entry that the leader could yet lose.
	last := int64(-1)
	if l.wal != nil {
		last = l.wal.DurableThrough()
	}

	l.mu.RLock()
	defer l.mu.RUnlock()
	need := l.minInSyncReplicas - 1 // followers required besides the leader
	if need <= 0 {
		return last
	}
	acked := make([]int64, 0, len(l.followers))
	for _, f := range l.followers {
		f.mu.Lock()
		if f.LastAckTS > 0 {
			acked = append(acked, f.HighWatermark)
		}
		f.mu.Unlock()
	}
	if len(acked) < need {
		return -1
	}
	sort.Slice(acked, func(i, j int) bool { return acked[i] > acked[j] })
	return min(acked[need-1], last)
}

// ReplicatedThrough is the boundary used for delivery. In term-start mode it
// is the current term's latched commit proof. Legacy partitions retain their
// former behavior: remember the highest replica-count bound this leader saw.
func (l *Leader) ReplicatedThrough() int64 {
	if l.termCommit.Load() != nil {
		return l.QuorumOffset()
	}
	if l.newerTerm.Load() > 0 {
		return -1
	}
	now := l.QuorumOffset() + 1
	for {
		known := l.replicatedNext.Load()
		if now <= known {
			return known - 1
		}
		if l.replicatedNext.CompareAndSwap(known, now) {
			return now - 1
		}
	}
}

// SetQuorumObserver registers a function the maintenance loop calls with
// QuorumOffset. The partition uses it to finish publishes whose replication
// failed at first and was completed later by catch-up.
func (l *Leader) SetQuorumObserver(observe func(offset int64)) {
	l.mu.Lock()
	l.quorumObserver = observe
	l.mu.Unlock()
}

// SetSupersededObserver registers a function that is called, once, when a
// follower names a term newer than this leader's. It is called on a
// goroutine of this leader and must not wait for one.
func (l *Leader) SetSupersededObserver(observe func(term int64)) {
	l.mu.Lock()
	l.supersededObserver = observe
	l.mu.Unlock()
}

// NewerTerm returns the term of a newer leader that a follower has named, or
// 0 when none has.
func (l *Leader) NewerTerm() int64 { return l.newerTerm.Load() }

// noteNewerTerm records that a follower follows a leader of term, which is
// newer than this one's.
//
// A term is given to one leader, and a follower takes a newer term only from
// the node that holds it. So this leader has been replaced, whatever this
// node has heard from the cluster so far: after a network failure that news
// arrives seconds later than the followers' answers do. Until it stopped on
// its own, a replaced leader went on taking publishes for that long, and went
// on handing its consumers entries that only it held.
func (l *Leader) noteNewerTerm(term int64) {
	if term <= l.GetEpoch() {
		return
	}
	for {
		known := l.newerTerm.Load()
		if known >= term {
			return
		}
		if l.newerTerm.CompareAndSwap(known, term) {
			if known > 0 {
				return // already reported
			}
			break
		}
	}
	log.Printf("[LEADER] Partition %d has a leader of term %d; this one, of term %d, stops", l.partitionID, term, l.GetEpoch())
	l.mu.RLock()
	observe := l.supersededObserver
	l.mu.RUnlock()
	if observe != nil {
		observe(term)
	}
}

func (l *Leader) reportQuorumOffset() {
	l.mu.RLock()
	observe := l.quorumObserver
	l.mu.RUnlock()
	if observe != nil {
		observe(l.QuorumOffset())
	}
}

// GetInSyncReplicas returns the IDs of followers currently in sync and connected.
func (l *Leader) GetInSyncReplicas() []string {
	l.mu.RLock()
	defer l.mu.RUnlock()
	var isr []string
	var dlqVersion uint64
	if l.deadLetterVersion != nil {
		dlqVersion = l.deadLetterVersion()
	}
	for id, follower := range l.followers {
		follower.mu.Lock()
		ok := follower.InSync && follower.Connected && (dlqVersion == 0 || (follower.deadLetterSent >= dlqVersion && !follower.deadLetterSentAt.IsZero()))
		follower.mu.Unlock()
		if ok {
			isr = append(isr, id)
		}
	}
	return isr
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

// Start begins the leader maintenance loop (reconnecting dead follower clients).
func (l *Leader) Start() {
	l.startOnce.Do(func() {
		l.mu.RLock()
		defer l.mu.RUnlock()
		if !l.stopped() {
			l.workers.Add(1)
			utils.GoSafe("leader-replication", func() {
				defer l.workers.Done()
				l.maintenanceLoop()
			})
		}
	})
}

// runProgress registers a reader before starting it. Stop closes the gate
// under mu before waiting, so no new reader can start after the last exits.
func (l *Leader) runProgress(send func()) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if !l.stopped() {
		l.workers.Go(send)
	}
}

func (l *Leader) maintenanceLoop() {
	ticker := time.NewTicker(l.flushInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			l.reconnectDeadFollowers()
			l.probeNewFollowers()
			l.catchUpIdleFollowers()
			l.announceLogStart()
			l.shipConsumerProgress()
			l.reportQuorumOffset()
		case <-l.quit:
			return
		}
	}
}

// reconnectDeadFollowers re-establishes gRPC clients for followers whose client
// was torn down (e.g. after a transport error).
func (l *Leader) reconnectDeadFollowers() {
	l.mu.RLock()
	type reconn struct{ id, addr string }
	var dead []reconn
	for id, f := range l.followers {
		f.mu.Lock()
		if f.client == nil {
			dead = append(dead, reconn{id: id, addr: f.Address})
		}
		f.mu.Unlock()
	}
	l.mu.RUnlock()
	for _, r := range dead {
		l.connectFollower(r.id, r.addr)
	}
}

// probeNewFollowers asks every follower that has not acknowledged anything yet
// where its log ends, with an append that carries no entries.
//
// Until a follower has answered once the leader knows nothing about it: it is
// not caught up, and nothing counts as replicated to it. On a partition that
// takes publishes that resolves itself with the first one. On an idle one,
// after a failover for instance, a follower that is behind would stay behind,
// and the offset known to be on a quorum would stay unknown, until somebody
// published again.
func (l *Leader) probeNewFollowers() {
	l.mu.RLock()
	followers := make([]*FollowerInfo, 0, len(l.followers))
	for _, f := range l.followers {
		followers = append(followers, f)
	}
	l.mu.RUnlock()

	for _, f := range followers {
		f.mu.Lock()
		unknown := f.client != nil && f.pendingSends == 0 && f.LastAckTS == 0
		f.mu.Unlock()
		if !unknown {
			continue
		}
		l.queueFollowerWork(f, nil, nil, func() error {
			err := l.appendToFollower(f, nil, 0)
			if err != nil {
				l.logSendFailure(f, "Probe of", err)
			}
			return err
		})
	}
}

// catchUpIdleFollowers brings followers that are behind the leader's log, and
// have nothing queued, up to date from the WAL. Replicate returns on quorum, so
// a follower that was slow or skipped may otherwise stay behind until the next
// publish to this partition.
func (l *Leader) catchUpIdleFollowers() {
	if l.wal == nil {
		return
	}
	end := l.wal.GetLastOffset() + 1

	l.mu.RLock()
	followers := make([]*FollowerInfo, 0, len(l.followers))
	for _, f := range l.followers {
		followers = append(followers, f)
	}
	l.mu.RUnlock()

	for _, f := range followers {
		f.mu.Lock()
		behind := f.client != nil && f.pendingSends == 0 && f.LastAckTS > 0 && f.NextOffset >= 0 && f.NextOffset < end
		f.mu.Unlock()
		if !behind {
			continue
		}
		l.queueFollowerWork(f, nil, nil, func() error {
			f.mu.Lock()
			next := f.NextOffset
			f.mu.Unlock()
			to := l.wal.GetLastOffset() + 1
			if next >= to {
				return nil
			}
			err := l.catchUpFollower(f, next, to)
			if err != nil {
				l.logSendFailure(f, "Catch-up of", err)
			}
			return err
		})
	}
}

// announceLogStart tells followers that have nothing else coming to them where
// the log starts now. Every append says it, so a partition that takes
// publishes needs nothing more; on an idle one the followers would keep what
// the leader has removed until somebody published.
func (l *Leader) announceLogStart() {
	if l.wal == nil {
		return
	}
	start := l.wal.GetFirstOffset()
	if start <= 0 {
		return
	}

	l.mu.RLock()
	followers := make([]*FollowerInfo, 0, len(l.followers))
	for _, f := range l.followers {
		followers = append(followers, f)
	}
	l.mu.RUnlock()

	for _, f := range followers {
		f.mu.Lock()
		due := f.client != nil && f.pendingSends == 0 && f.LastAckTS > 0 && f.logStartSent < start
		f.mu.Unlock()
		if !due {
			continue
		}
		l.queueFollowerWork(f, nil, nil, func() error {
			err := l.appendToFollower(f, nil, 0)
			if err != nil {
				l.logSendFailure(f, "Log start for", err)
			}
			return err
		})
	}
}

// SetChangeFeedSource has the change feed's position sent to followers along
// with the consumer progress. source reports known=false for a partition
// without a feed.
func (l *Leader) SetChangeFeedSource(source func() (offset int64, known bool)) {
	l.mu.Lock()
	l.changeFeedSource = source
	l.mu.Unlock()
}

// SetProgressSource enables consumer-progress replication. source returns the
// partition's current group progress and a version that changes with it.
func (l *Leader) SetProgressSource(source func() (uint64, []*types.ConsumerGroupProgress)) {
	l.mu.Lock()
	l.progressSource = source
	l.mu.Unlock()
}

// progressReach returns the offset just past the last one that groups say
// anything about.
func progressReach(groups []*types.ConsumerGroupProgress) int64 {
	reach := int64(0)
	for _, group := range groups {
		reach = max(reach, group.GetCommittedOffset())
		if completed := group.GetCompletedOffsets(); len(completed) > 0 {
			reach = max(reach, completed[len(completed)-1]+1)
		}
	}
	return reach
}

// shipConsumerProgress sends the partition's consumer progress to every
// follower that does not have the current version yet. The whole state is
// sent each time, so a follower that missed rounds, restarted, or was just
// added converges on the next one.
//
// A follower takes progress only as far as its own log reaches. One that was
// behind when it was sent the current version is sent it again once its log
// has caught up with what the progress is about.
func (l *Leader) shipConsumerProgress() {
	l.mu.RLock()
	if l.progressPage != nil {
		l.mu.RUnlock()
		l.shipPagedConsumerProgress()
		return
	}
	source := l.progressSource
	feedSource := l.changeFeedSource
	followers := make([]*FollowerInfo, 0, len(l.followers))
	for _, f := range l.followers {
		followers = append(followers, f)
	}
	l.mu.RUnlock()
	if source == nil || len(followers) == 0 {
		return
	}

	version, groups := source()
	reach := progressReach(groups)
	if l.wal != nil {
		reach = min(reach, l.wal.GetNextOffset())
	}
	var feedOffset int64
	var feedKnown bool
	if feedSource != nil {
		feedOffset, feedKnown = feedSource()
	}
	for _, f := range followers {
		f.mu.Lock()
		client := f.client
		// Until a follower has answered, where its log ends is a guess.
		logEnd := int64(-1)
		if f.LastAckTS > 0 {
			logEnd = f.NextOffset
		}
		tookAll := f.progressSentLogEnd >= reach || logEnd < reach
		current := f.progressSent == version && time.Since(f.progressSentAt) < progressResendInterval && tookAll &&
			f.feedSentKnown == feedKnown && (!feedKnown || f.feedSent == feedOffset)
		if client == nil || current || f.progressSending {
			f.mu.Unlock()
			continue
		}
		f.progressSending = true
		f.mu.Unlock()

		l.runProgress(func() {
			ctx, cancel := context.WithTimeout(context.Background(), l.getReplicateTimeout())
			resp, err := client.SyncConsumerProgress(ctx, &types.ReplicationProgressRequest{
				PartitionId:         l.partitionID,
				Term:                atomic.LoadInt64(&l.epoch),
				LeaderId:            l.nodeID,
				Groups:              groups,
				HasChangeFeedOffset: feedKnown,
				ChangeFeedOffset:    feedOffset,
			})
			cancel()
			if err == nil && !resp.GetSuccess() {
				err = fmt.Errorf("%s", resp.GetError())
			}
			f.mu.Lock()
			f.progressSending = false
			if err == nil {
				f.progressSent, f.progressSentAt, f.progressSentLogEnd = version, time.Now(), logEnd
				f.feedSent, f.feedSentKnown = feedOffset, feedKnown
			}
			firstFailure := err != nil && !f.progressFailing
			f.progressFailing = err != nil
			f.mu.Unlock()
			if firstFailure {
				log.Printf("[LEADER] Consumer progress to follower %s failed (partition %d), retrying: %v", f.ID, l.partitionID, err)
			}
		})
	}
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
