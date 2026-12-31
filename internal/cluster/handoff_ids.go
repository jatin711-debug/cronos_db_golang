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
//
// The replicas that a new one takes the place of can hold those IDs too, and are
// kept until it has them (see releaseRetired).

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
	// idsWaitLimit is how long a handoff, or the release of former replicas, waits
	// for a node that gets no further. A replica records only what it is told is committed, which a
	// leader of an earlier build does not say, nor one that has not switched to
	// term-start records.
	idsWaitLimit = time.Minute
	// idsWaitAgain is after how long somebody waits again for such a node.
	idsWaitAgain = 10 * idsWaitLimit
)

// replicaKey names a node as a replica of a partition.
type replicaKey struct {
	partition int32
	node      string
}

// idsWait is a replica that others wait for to record message IDs.
type idsWait struct {
	progress int64     // how far it was when that last changed
	since    time.Time // and when that was
	waited   bool      // the limit has passed, and nobody waits any longer
}

// knowsIDs reports whether a replica has recorded the message IDs in its log, but
// for the last of them, and waits for no earlier ones. waits says in the log what
// has to wait for it. The caller holds leadershipMu.
func (m *Manager) knowsIDs(partitionID int32, target, waits string, alive map[string]string) bool {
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
	key := replicaKey{partitionID, target}
	progress := next
	// With one in-sync replica no entry is known to be committed, so that a
	// follower records nothing.
	if m.config.MinInSyncReplicas < 2 || next == 0 || last-max(next, first)+1 <= idsStartLag {
		if missing == 0 {
			delete(m.idsWaits, key)
			return true
		}
		progress = -missing // next goes on with every publish
	}
	wait, waiting := m.idsWaits[key]
	if !waiting || wait.progress != progress || time.Since(wait.since) >= idsWaitAgain {
		if !waiting {
			log.Printf("[CLUSTER] Partition %d: %s waits until %s has recorded the message IDs", partitionID, waits, target)
		}
		if m.idsWaits == nil {
			m.idsWaits = make(map[replicaKey]idsWait)
		}
		m.idsWaits[key] = idsWait{progress: progress, since: time.Now()}
		return false
	}
	if !wait.waited {
		if time.Since(wait.since) < idsWaitLimit {
			return false
		}
		log.Printf("[CLUSTER] Partition %d: %s has recorded no more message IDs for %s; %s does not wait any longer", partitionID, target, idsWaitLimit, waits)
		wait.waited = true
		m.idsWaits[key] = wait
	}
	return true
}
