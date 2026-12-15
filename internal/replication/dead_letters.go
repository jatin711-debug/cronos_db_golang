package replication

import (
	"context"
	"fmt"
	"log"
	"sync/atomic"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

func (l *Leader) SetDeadLetterSource(version func() uint64, page func(types.DeadLetterCursor) ([]*types.DeadLetterRecord, types.DeadLetterCursor, bool, error)) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.deadLetterVersion, l.deadLetterPage = version, page
}

// MarkDeadLettersCompacted records that the leader compacted its DLQ at
// version after every expected follower durably acknowledged it. Followers
// still at version may compact their own journals before receiving later pages.
func (l *Leader) MarkDeadLettersCompacted(version uint64) {
	if version == 0 {
		return
	}
	l.mu.Lock()
	if version > l.deadLetterCompactVersion {
		l.deadLetterCompactVersion = version
	}
	l.mu.Unlock()
}

// DeadLettersReplicated deliberately requires every assigned follower. A
// disconnected/old follower pins retention until it catches up or is removed.
func (l *Leader) DeadLettersReplicated(version uint64) bool {
	return l.DeadLettersReplicatedBy(version, 1)
}

// DeadLettersReplicatedBy additionally requires at least expected followers.
// Immediately after promotion the set of connected replicas can be incomplete.
// An empty set of acknowledgements must never authorize dropping tombstones.
func (l *Leader) DeadLettersReplicatedBy(version uint64, expected int) bool {
	if version == 0 {
		return true
	}
	l.mu.RLock()
	defer l.mu.RUnlock()
	if len(l.followers) < expected {
		return false
	}
	for _, f := range l.followers {
		f.mu.Lock()
		ready := f.client != nil && f.deadLetterSent >= version && !f.deadLetterSentAt.IsZero()
		f.mu.Unlock()
		if !ready {
			return false
		}
	}
	return true
}

// shipDeadLetters sends journal pages before the corresponding completion
// snapshot. The explicit acknowledgement prevents an older server silently
// ignoring the additive protocol fields from releasing the retention gate.
func (l *Leader) shipDeadLetters(f *FollowerInfo) bool {
	l.mu.RLock()
	versionSource, source, compactVersion := l.deadLetterVersion, l.deadLetterPage, l.deadLetterCompactVersion
	l.mu.RUnlock()
	if source == nil {
		return true
	}
	version := versionSource()
	if version == 0 {
		return true
	}
	f.mu.Lock()
	needCompact := compactVersion > 0 &&
		f.deadLetterSent == compactVersion &&
		!f.deadLetterSentAt.IsZero() &&
		f.deadLetterCompactSent < compactVersion &&
		!f.deadLetterActive
	if !needCompact && f.deadLetterSent == version && time.Since(f.deadLetterSentAt) < progressResendInterval && !f.deadLetterActive {
		f.mu.Unlock()
		return true
	}
	if f.client == nil || f.progressSending {
		f.mu.Unlock()
		return false
	}
	if needCompact {
		client := f.client
		target := compactVersion
		f.progressSending = true
		f.mu.Unlock()
		l.runProgress(func() {
			ctx, cancel := context.WithTimeout(context.Background(), l.getReplicateTimeout())
			resp, err := client.SyncConsumerProgress(ctx, &types.ReplicationProgressRequest{
				PartitionId:          l.partitionID,
				Term:                 atomic.LoadInt64(&l.epoch),
				LeaderId:             l.nodeID,
				RequireDeadLetterAck: true,
				CompactDeadLetters:   true,
			})
			cancel()
			if err == nil && (!resp.GetSuccess() || !resp.GetDeadLettersDurable()) {
				err = fmt.Errorf("dead-letter compaction acknowledgement missing: %s", resp.GetError())
			}
			f.mu.Lock()
			f.progressSending = false
			if err == nil && f.client == client {
				f.deadLetterCompactSent = target
			}
			firstFailure := err != nil && !f.progressFailing
			f.progressFailing = err != nil
			f.mu.Unlock()
			if firstFailure {
				log.Printf("[LEADER] Dead-letter compaction signal to %s failed: %v", f.ID, err)
			}
		})
		return false
	}
	if !f.deadLetterActive {
		f.deadLetterCursor = types.DeadLetterCursor{}
		f.deadLetterRoundVersion = version
		f.deadLetterActive = true
	}
	cursor, roundVersion, client := f.deadLetterCursor, f.deadLetterRoundVersion, f.client
	f.progressSending = true
	f.mu.Unlock()
	l.runProgress(func() {
		records, next, done, err := source(cursor)
		if err == nil {
			ctx, cancel := context.WithTimeout(context.Background(), l.getReplicateTimeout())
			resp, callErr := client.SyncConsumerProgress(ctx, &types.ReplicationProgressRequest{PartitionId: l.partitionID, Term: atomic.LoadInt64(&l.epoch), LeaderId: l.nodeID, DeadLetters: records, RequireDeadLetterAck: true})
			cancel()
			err = callErr
			if err == nil && (!resp.GetSuccess() || !resp.GetDeadLettersDurable()) {
				err = fmt.Errorf("dead-letter durable acknowledgement missing: %s", resp.GetError())
			}
		}
		f.mu.Lock()
		f.progressSending = false
		if err == nil && f.client == client {
			f.deadLetterCursor = next
			if done {
				f.deadLetterActive = false
				f.deadLetterSent = roundVersion
				f.deadLetterSentAt = time.Now()
			}
		}
		firstFailure := err != nil && !f.progressFailing
		f.progressFailing = err != nil
		f.mu.Unlock()
		if firstFailure {
			log.Printf("[LEADER] Dead-letter replication to %s failed: %v", f.ID, err)
		}
	})
	return false
}

func (l *Leader) followerHasDeadLetters(f *FollowerInfo) bool {
	l.mu.RLock()
	source := l.deadLetterVersion
	l.mu.RUnlock()
	if source == nil {
		return true
	}
	version := source()
	f.mu.Lock()
	defer f.mu.Unlock()
	return version == 0 || (f.deadLetterSent >= version && !f.deadLetterSentAt.IsZero())
}
