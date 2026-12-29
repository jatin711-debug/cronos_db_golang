package replication

import (
	"context"
	"fmt"
	"log"
	"sort"
	"sync/atomic"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

// SetGroupDeletionSource gives the leader the consumer groups that were deleted
// on its partition. Each follower is told of them before it is sent progress
// again: progress names the groups there are, and a follower keeps a group
// that it does not hear is gone.
func (l *Leader) SetGroupDeletionSource(version func() uint64, deleted func() []*types.DeletedConsumerGroup) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.groupDeletionVersion, l.deletedGroups = version, deleted
}

// shipGroupDeletions tells a follower which consumer groups were deleted, and
// reports whether there was nothing to tell it.
func (l *Leader) shipGroupDeletions(f *FollowerInfo) bool {
	if l.followerHasGroupDeletions(f) {
		return true
	}
	l.mu.RLock()
	versionSource, source, feedSource := l.groupDeletionVersion, l.deletedGroups, l.changeFeedSource
	l.mu.RUnlock()
	f.mu.Lock()
	client := f.client
	if client == nil || f.progressSending {
		f.mu.Unlock()
		return false
	}
	f.progressSending = true
	f.mu.Unlock()
	l.runProgress(func() {
		version := versionSource() // before the groups: one deleted meanwhile goes again
		deleted := source()
		// A follower takes every such request for word on where the change feed
		// is, or that there is none.
		var feedOffset int64
		var feedKnown bool
		if feedSource != nil {
			feedOffset, feedKnown = feedSource()
		}
		ctx, cancel := context.WithTimeout(context.Background(), l.getReplicateTimeout())
		resp, err := client.SyncConsumerProgress(ctx, &types.ReplicationProgressRequest{PartitionId: l.partitionID, Term: atomic.LoadInt64(&l.epoch), LeaderId: l.nodeID, DeletedGroups: deleted, HasChangeFeedOffset: feedKnown, ChangeFeedOffset: feedOffset})
		cancel()
		if err == nil && !resp.GetSuccess() {
			err = fmt.Errorf("%s", resp.GetError())
		}
		f.mu.Lock()
		f.progressSending = false
		if err == nil && f.client == client {
			// A build that does not know deletions ignores them, and is not
			// asked again before it is connected anew. It keeps the groups.
			f.groupDeletionsSent, f.groupDeletionsApplied = version, resp.GetGroupsDeleted()
			for _, group := range deleted {
				// What waited for the follower's log to grow was about the
				// group that is gone, not about a new one of its name.
				delete(f.progressCarry, group.GetGroupId())
				delete(f.progressRoundCarry, group.GetGroupId())
			}
		}
		firstFailure := err != nil && !f.progressFailing
		f.progressFailing = err != nil
		f.mu.Unlock()
		if firstFailure {
			log.Printf("[LEADER] Telling %s of deleted consumer groups failed: %v", f.ID, err)
		}
	})
	return false
}

// followerHasGroupDeletions reports whether a follower was told of every
// deleted group since it was connected. It is asked again once the progress to
// send is gathered: a group that was deleted by then may be in it.
func (l *Leader) followerHasGroupDeletions(f *FollowerInfo) bool {
	l.mu.RLock()
	source := l.groupDeletionVersion
	l.mu.RUnlock()
	if source == nil {
		return true
	}
	version := source()
	f.mu.Lock()
	defer f.mu.Unlock()
	return version == 0 || f.groupDeletionsSent >= version
}

// WaitGroupDeletions waits until every replica has removed the consumer groups
// deleted so far, durably, and returns those that have not when ctx ends:
// followers by their IDs, and how many of the expected ones are not connected.
func (l *Leader) WaitGroupDeletions(ctx context.Context, expected int) []string {
	l.mu.RLock()
	source := l.groupDeletionVersion
	l.mu.RUnlock()
	if source == nil {
		return nil
	}
	version := source()
	for {
		pending := l.groupDeletionsPending(version, expected)
		if len(pending) == 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return pending
		case <-l.quit:
			return pending
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func (l *Leader) groupDeletionsPending(version uint64, expected int) []string {
	l.mu.RLock()
	followers := make([]*FollowerInfo, 0, len(l.followers))
	for _, f := range l.followers {
		followers = append(followers, f)
	}
	l.mu.RUnlock()
	var pending []string
	for _, f := range followers {
		f.mu.Lock()
		if f.client == nil || !f.groupDeletionsApplied || f.groupDeletionsSent < version {
			pending = append(pending, f.ID)
		}
		f.mu.Unlock()
	}
	sort.Strings(pending)
	if missing := expected - len(followers); missing > 0 {
		pending = append(pending, fmt.Sprintf("%d not connected yet", missing))
	}
	return pending
}
