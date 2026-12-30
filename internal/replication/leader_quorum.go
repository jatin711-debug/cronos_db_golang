package replication

import (
	"log"
	"sort"
)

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

// CommittedEnd is the offset after the last entry that is known to be in the
// log of every later leader: 0 when there is none, or that is not proven. It
// takes term-start mode, and two in-sync replicas at least: what the leader
// alone has acknowledged can be missing from the replica that is elected next.
func (l *Leader) CommittedEnd() int64 {
	if l.termCommit.Load() == nil || l.minInSyncReplicas < 2 {
		return 0
	}
	return l.QuorumOffset() + 1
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
