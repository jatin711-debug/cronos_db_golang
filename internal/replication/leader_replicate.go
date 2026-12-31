package replication

import (
	"context"
	"errors"
	"fmt"
	"github.com/jatin711-debug/cronos_db_golang/internal/lifecycle"
	"github.com/jatin711-debug/cronos_db_golang/internal/logcontrol"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"log"
	"slices"
	"sync/atomic"
	"time"
)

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
	return pending.Wait(context.Background())
}

// PendingReplication is a batch whose sends to the followers are queued in log
// order. Wait reports when a quorum holds it.
type PendingReplication struct {
	l        *Leader
	results  chan error
	queued   int
	minISR   int
	settled  bool  // nothing to wait for
	epoch    int64 // the leader's when the batch was queued
	lastSent int64
	answered atomic.Bool // nobody reads results any more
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

	pending := &PendingReplication{l: l, results: make(chan error, len(connected)), minISR: minISR, epoch: l.GetEpoch(), lastSent: events[len(events)-1].Offset}
	for _, f := range connected {
		if l.queueSend(f, events, checksum, pending) {
			pending.queued++
		}
	}
	return pending, nil
}

// quorumCheckInterval is how often a publish that still waits looks whether its
// batch is committed by other sends than its own.
const quorumCheckInterval = 100 * time.Millisecond

// Wait returns once a quorum (min-insync-replicas, counting the leader) has
// acknowledged the batch, or as soon as that quorum can no longer be reached, or
// ctx ends. Sends still in flight continue in the background, so a batch that
// Wait returns an error for can be replicated all the same.
//
// It does not matter which send took the batch to a follower. One that was not
// connected when the batch was queued gets it from the log with a later one,
// and the publish used to go on waiting for the followers it had been queued
// for: with one of them being filled again, for as long as that took.
//
// Acknowledgements count by themselves only while this leader is in the term
// that the batch was queued in. In a later one a follower may hold the batch and
// still be passed over for one with an entry of a term in between, and it is
// committed together with this term's start record (see QuorumOffset).
//
// The leader is counted as holding the batch. A caller that appended it
// without waiting for its sync (storage.WAL.AppendBatchDeferred) waits for
// that sync as well before it takes the batch for replicated.
func (p *PendingReplication) Wait(ctx context.Context) error {
	defer p.answered.Store(true)
	if p.settled || p.minISR <= 1 {
		return nil
	}
	l := p.l
	check := time.NewTicker(quorumCheckInterval)
	defer check.Stop()
	// Both end the wait of a batch that was acknowledged in a later term.
	var unproven <-chan time.Time
	var stopped <-chan struct{}
	acks := 1 // the leader itself has the data in its WAL
	for outstanding := p.queued; ; {
		if acks >= p.minISR {
			if l.GetEpoch() == p.epoch {
				return nil
			}
			if unproven == nil {
				unproven, stopped = time.After(l.getReplicateTimeout()), l.quit
				check.Reset(quorumCheckInterval / 20) // the start of the term is on its way
			}
		} else if acks+outstanding < p.minISR {
			break
		}
		select {
		case err := <-p.results:
			outstanding--
			if err == nil {
				acks++
				continue
			}
		case <-check.C:
			if l.QuorumOffset() >= p.lastSent {
				return nil
			}
		case <-ctx.Done():
			return fmt.Errorf("the request ended before %d in-sync replicas had acknowledged offset %d of partition %d: %w", p.minISR, p.lastSent, l.partitionID, ctx.Err())
		case <-stopped:
			return errLeaderStopped
		case <-unproven:
			return fmt.Errorf("offset %d of partition %d is not committed: its leader began term %d meanwhile, and too few replicas have the start of that", p.lastSent, l.partitionID, l.GetEpoch())
		}
		if term := l.newerTerm.Load(); term > 0 {
			// A follower has just answered for a newer leader. The others
			// will say the same or nothing; a leader that waited for one it
			// cannot reach held its publisher for the whole timeout.
			return fmt.Errorf("partition %d has a leader of term %d; this one, of term %d, takes no more publishes", l.partitionID, term, l.GetEpoch())
		}
	}
	if l.QuorumOffset() >= p.lastSent {
		return nil
	}
	return fmt.Errorf("replication quorum not met: %d of %d required in-sync replicas acked (partition %d, offset %d)",
		acks, p.minISR, l.partitionID, p.lastSent)
}

// Announce sends entries of the log to the followers without anybody waiting for
// them. The caller serializes it with appends, as StartReplication.
func (l *Leader) Announce(events []*types.Event) {
	// Whoever is not reached gets them from the maintenance loop.
	if pending, err := l.StartReplication(events); err == nil {
		pending.answered.Store(true)
	}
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
// outcome on results. When the follower already has maxPendingSendsPerFollower
// batches outstanding, this one is sent from the log after them. It returns
// false when nothing will be sent.
func (l *Leader) queueSend(f *FollowerInfo, events []*types.Event, checksum uint32, pending *PendingReplication) bool {
	queued := l.queueFollowerWork(f, events, pending.results, func() error {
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
	return queued || l.queueOwed(f, pending)
}

// maxOwedPerFollower bounds the publishes that wait for a follower beyond its
// queue. The rest are not sent to it, and are refused when it is needed.
const maxOwedPerFollower = 4096

// queueOwed has a batch that the follower's queue has no room for sent from the
// log. One send, behind those in the queue, serves all such batches that have
// come together until it starts. The leader keeps nothing of them but who waits,
// and no more of those that another follower has answered than of the others.
//
// The follower used to be skipped. With more publishes in flight on a partition
// than the queue has room for, that was every follower, and the publish failed
// for want of a quorum although all of them kept up: after a change of leader,
// with everybody publishing who had waited for it, a publish was refused up to
// six times in a row.
func (l *Leader) queueOwed(f *FollowerInfo, pending *PendingReplication) bool {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if l.stopped() || l.wal == nil {
		return false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	first := len(f.owed) == 0
	if len(f.owed) == cap(f.owed) || len(f.owed) >= maxOwedPerFollower {
		f.owed = slices.DeleteFunc(f.owed, func(p *PendingReplication) bool { return p.answered.Load() })
		if len(f.owed) >= maxOwedPerFollower {
			return false
		}
		f.owed = slices.Grow(f.owed, len(f.owed)+1) // so that this is not done for every one
	}
	f.owed = append(f.owed, pending)
	if first {
		l.startFollowerWorkLocked(f, nil, func() error {
			l.sendOwed(f)
			return nil
		})
	}
	return true
}

// sendOwed sends a follower what it is owed, and tells every publish that waits
// for it whether the follower has its batch.
func (l *Leader) sendOwed(f *FollowerInfo) {
	f.mu.Lock()
	owed := f.owed
	f.owed = nil
	f.mu.Unlock()
	through := int64(-1)
	for _, pending := range owed {
		through = max(through, pending.lastSent)
	}
	// Sending the last event fills the gap before it first.
	event, err := l.wal.ReadEvent(through)
	if err == nil {
		events := []*types.Event{event}
		err = l.sendToFollower(f, events, computeBatchChecksum(events))
	}
	if err != nil {
		l.logSendFailure(f, "Replicate to", err)
	}
	f.mu.Lock()
	held := int64(-1)
	if f.LastAckTS > 0 {
		held = f.HighWatermark
	}
	f.mu.Unlock()
	if err == nil && held < through {
		err = fmt.Errorf("follower %s acknowledged the log through offset %d, not %d", f.ID, held, through)
	}
	for _, pending := range owed {
		if held >= pending.lastSent {
			pending.results <- nil
		} else {
			pending.results <- err
		}
	}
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
	// Publish the batch before its goroutine can call takeQueued. Otherwise
	// a fast send can finish first and leave its payload stuck in the queue.
	if len(events) > 0 {
		f.queued = append(f.queued, events)
	}
	l.startFollowerWorkLocked(f, results, work)
	f.mu.Unlock()
	return true
}

// startFollowerWorkLocked runs work behind all other work for the follower. The
// caller has seen, under l.mu, that the leader is not stopped, and holds f.mu.
func (l *Leader) startFollowerWorkLocked(f *FollowerInfo, results chan<- error, work func() error) {
	f.pendingSends++
	prev := f.sendTail
	done := make(chan struct{})
	f.sendTail = done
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
	// What a follower knows to be committed it can prepare to lead with.
	req.CommittedEnd = l.CommittedEnd()

	ctx, cancel := context.WithTimeout(context.Background(), l.getReplicateTimeout())
	defer cancel()
	resp, err := l.sendInAgreedFormat(ctx, f, client, req)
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
	f.committedSent = max(f.committedSent, min(req.GetCommittedEnd(), matched+1))
	recovered := f.sendFailing
	f.sendFailing = false
	f.mu.Unlock()
	if recovered {
		log.Printf("[LEADER] Follower %s acknowledges appends again (partition %d, through offset %d)", f.ID, l.partitionID, resp.GetLastOffset())
	}

	return nil
}

// errLifecycleWithoutFormat is the refusal to send a lifecycle record through
// the plain append: a follower of an older build would store it as an event.
var errLifecycleWithoutFormat = errors.New("lifecycle records in a log without a lifecycle format; refusing to send them through the plain append")

// formatsAgreeWithin is how long a request is sent again to a follower that
// refuses its format.
const formatsAgreeWithin = time.Second

// sendInAgreedFormat is sendAppend, sent again for a while when the follower
// refuses the format, which it does before it writes anything. The cluster has
// just decided that the partition requires another one, and either node has heard
// of it before the other: milliseconds apart, once in the life of a cluster or
// after an upgrade. Every publish of that moment used to be refused for want of
// a quorum. A follower that goes on refusing is not waited for again until it
// has acknowledged something.
func (l *Leader) sendInAgreedFormat(ctx context.Context, f *FollowerInfo, client types.ReplicationServiceClient, req *types.ReplicationAppendRequest) (*types.ReplicationAppendResponse, error) {
	resp, err := l.sendAppend(ctx, client, req)
	if status.Code(err) != codes.FailedPrecondition {
		return resp, err
	}
	f.mu.Lock()
	failing := f.sendFailing
	f.mu.Unlock()
	deadline := time.Now().Add(formatsAgreeWithin)
	for pause := 5 * time.Millisecond; !failing && status.Code(err) == codes.FailedPrecondition && time.Now().Before(deadline); pause = min(2*pause, 100*time.Millisecond) {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-l.quit:
			return nil, errLeaderStopped
		case <-time.After(pause):
		}
		resp, err = l.sendAppend(ctx, client, req)
	}
	return resp, err
}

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
