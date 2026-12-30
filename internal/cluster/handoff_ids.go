package cluster

import (
	"context"
	"log"
	"time"
)

// A leader has to know the message IDs in its log before it takes a publish. A
// replica records them behind the log, but one that has just been filled, or has
// been restarted, may have a long way to go, and would read the rest when it is
// made leader: nobody could publish until then. It also asks the other
// replicas for the IDs of events that are not in the log any more, and until it
// has them it would take those for new. A handoff can wait for both, since the
// present leader goes on taking publishes. An election cannot.

// recordedIDsReporter is implemented by a partition accessor that can ask a node
// up to which entry of a partition's log it has recorded the message IDs (""
// is this node). The partition manager implements it.
type recordedIDsReporter interface {
	// ReplicaRecordedIDs returns the offset after the last entry whose ID, with
	// those before it, the node has recorded: -1 while it does not know, and 0
	// from a build that does not say. first and last are the entries that its
	// log holds. missing is above zero while the node waits for IDs of earlier
	// ones, and grows as it gets them.
	ReplicaRecordedIDs(ctx context.Context, addr string, partitionID int32) (next, first, last, missing int64, err error)
}

const (
	// idsStartLag is how many entries without a recorded ID a handoff target may
	// have. It reads half a million in a second.
	idsStartLag = 50_000
	// idsWaitLimit is how long a handoff waits for a target that gets no
	// further. A replica records only what it is told is committed, which a
	// leader of an earlier build does not say, nor one that has not switched to
	// term-start records.
	idsWaitLimit = time.Minute
)

// idsWait is a handoff that waits for its target to record message IDs.
type idsWait struct {
	target   string
	progress int64     // how far it was when that last changed
	since    time.Time // and when that was
}

// targetKnowsIDs reports whether the target of a handoff has recorded the
// message IDs in its log, but for the last of them, and waits for no earlier
// ones. The caller holds leadershipMu.
func (m *Manager) targetKnowsIDs(partitionID int32, target string, alive map[string]string) bool {
	m.mu.RLock()
	reporter, ok := m.positions.(recordedIDsReporter)
	m.mu.RUnlock()
	if !ok {
		return true
	}
	addr := alive[target]
	if target == m.config.NodeID {
		addr = ""
	}
	ctx, cancel := context.WithTimeout(m.ctx, positionQueryTimeout)
	next, first, last, missing, err := reporter.ReplicaRecordedIDs(ctx, addr, partitionID)
	cancel()
	if err != nil {
		return false
	}
	progress := next
	// With one in-sync replica no entry is known to be committed, so that a
	// follower records nothing.
	if m.config.MinInSyncReplicas < 2 || next == 0 || last-max(next, first)+1 <= idsStartLag {
		if missing == 0 {
			delete(m.idsWaits, partitionID)
			return true
		}
		progress = -missing // next goes on with every publish
	}
	wait, waiting := m.idsWaits[partitionID]
	if !waiting || wait.target != target || wait.progress != progress {
		if !waiting || wait.target != target {
			log.Printf("[CLUSTER] Partition %d: the handoff to %s waits until it has recorded the message IDs", partitionID, target)
		}
		if m.idsWaits == nil {
			m.idsWaits = make(map[int32]idsWait)
		}
		m.idsWaits[partitionID] = idsWait{target: target, progress: progress, since: time.Now()}
		return false
	}
	if time.Since(wait.since) < idsWaitLimit {
		return false
	}
	log.Printf("[CLUSTER] Partition %d: %s has recorded no more message IDs for %s; it is handed the partition, and reads those of its log first", partitionID, target, idsWaitLimit)
	delete(m.idsWaits, partitionID)
	return true
}
