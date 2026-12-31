package replication

import (
	"context"
	"fmt"
	"log"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"github.com/jatin711-debug/cronos_db_golang/pkg/utils"

	"github.com/prometheus/client_golang/prometheus"
)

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
	defer replicationLag.DeletePartialMatch(prometheus.Labels{"partition": l.partitionLabel()})
	var lagReported time.Time
	for {
		select {
		case <-ticker.C:
			if time.Since(lagReported) >= lagReportInterval {
				lagReported = time.Now()
				l.reportLag()
			}
			l.reconnectDeadFollowers()
			l.probeNewFollowers()
			l.catchUpIdleFollowers()
			l.announceToIdle()
			l.shipConsumerProgress()
			l.reportQuorumOffset()
		case <-l.quit:
			return
		}
	}
}

// lagReportInterval is how often a leader reports how far its followers are
// behind.
const lagReportInterval = time.Second

// reportLag sets the replication lag of every follower. It is not taken from
// the followers' answers: one that has stopped answering is the one whose lag
// grows, and it used to go on being reported as it was at the last answer.
func (l *Leader) reportLag() {
	if l.wal == nil {
		return
	}
	end := l.LogEnd()
	partition := l.partitionLabel()
	l.mu.RLock()
	defer l.mu.RUnlock()
	for id, f := range l.followers {
		f.mu.Lock()
		held := f.HighWatermark
		f.mu.Unlock()
		replicationLag.WithLabelValues(id, partition).Set(float64(max(end-held, 0)))
	}
}

func (l *Leader) partitionLabel() string { return strconv.Itoa(int(l.partitionID)) }

// LogEnd returns the offset of the last entry of the leader's own log, or -1
// when it holds none.
func (l *Leader) LogEnd() int64 {
	if l.wal == nil {
		return -1
	}
	return l.wal.GetLastOffset()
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

// announceIdleAfter is how long a follower has to have been sent nothing before
// it is told what else there is to know of the log.
const announceIdleAfter = 2 * time.Second

// announceAgainAfter is how long an idle follower goes without a request. It may
// have been restarted, and does not know then what is committed.
const announceAgainAfter = 30 * time.Second

// announceToIdle tells followers that have nothing else coming to them where
// the log starts now, and how far it is committed. Every append says both, so a
// partition that takes publishes needs nothing more. On an idle one the
// followers would keep what the leader has removed until somebody published,
// and one of them that is made leader would read the log for message IDs it
// could have recorded: the last entries are committed only after they were
// sent, and after a change of leader that is so for all of them.
func (l *Leader) announceToIdle() {
	if l.wal == nil {
		return
	}
	start, committed := l.wal.GetFirstOffset(), l.CommittedEnd()

	l.mu.RLock()
	followers := make([]*FollowerInfo, 0, len(l.followers))
	for _, f := range l.followers {
		followers = append(followers, f)
	}
	l.mu.RUnlock()

	for _, f := range followers {
		f.mu.Lock()
		idle := time.Since(time.UnixMilli(f.LastAckTS))
		due := f.client != nil && f.pendingSends == 0 && f.LastAckTS > 0 &&
			(f.logStartSent < start || (f.committedSent < committed && idle >= announceIdleAfter) || (committed > 0 && idle >= announceAgainAfter))
		f.mu.Unlock()
		if !due {
			continue
		}
		l.queueFollowerWork(f, nil, nil, func() error {
			err := l.appendToFollower(f, nil, 0)
			if err != nil {
				l.logSendFailure(f, "Announcement to", err)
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
