package cluster

import (
	"context"
	"log"
	"time"
)

// A handoff ends with a change of the cluster metadata that names the new
// leader. The old one has stopped by then, and the new one starts when the
// change reaches it.
//
// Raft waits longer and longer between its attempts to reach a node that does
// not answer, up to ten seconds. A node that comes back is seen by the others
// at once, and its logs catch up within a second, but it hears of no change
// until the next attempt. Up to v1.0.0-rc.2 a node that had been restarted was
// given its partitions back in that time, and nobody led them for as long as
// the node had been away, or those ten seconds.

// metadataIndexReporter is implemented by a partition accessor that can ask a
// node how far it has applied the cluster metadata ("" is this node). The
// partition manager implements it.
type metadataIndexReporter interface {
	// ReplicaMetadataIndex returns the index of the last change the node has
	// applied, -1 when it knows that it is behind, and 0 from a build that does
	// not say. partitionID is any partition.
	ReplicaMetadataIndex(ctx context.Context, addr string, partitionID int32) (int64, error)
}

// metadataWaitLogEvery is how often a handoff that waits for the target to
// catch up with the cluster metadata says so.
const metadataWaitLogEvery = time.Minute

// targetHearsMetadata reports whether changes of the cluster metadata reach the
// target of a handoff: it has applied all of them up to metadataIndex, which is
// where this node was when it began to look at the partitions.
//
// The target of a cluster whose metadata changes all the time is always a
// little behind. When it was, it is enough that it has applied by now what was
// committed when it was first found to be: this has reached it since, and then
// Raft is in touch with it. A build that does not report how far it is gets the
// partition as before. The caller holds leadershipMu.
func (m *Manager) targetHearsMetadata(partitionID int32, target string, alive map[string]string, metadataIndex int64) bool {
	m.mu.RLock()
	reporter, ok := m.positions.(metadataIndexReporter)
	m.mu.RUnlock()
	if !ok || metadataIndex <= 0 || target == m.config.NodeID {
		return true
	}
	ctx, cancel := context.WithTimeout(m.ctx, positionQueryTimeout)
	index, err := reporter.ReplicaMetadataIndex(ctx, alive[target], partitionID)
	cancel()
	if err != nil {
		return false
	}
	mark, marked := m.metadataMarks[target]
	if index == 0 || index >= metadataIndex || (marked && index >= mark) {
		delete(m.metadataMarks, target)
		return true
	}
	if !marked || index < 0 {
		if m.metadataMarks == nil {
			m.metadataMarks = make(map[string]int64)
		}
		m.metadataMarks[target] = metadataIndex
	}
	if time.Since(m.metadataWaitLogged[target]) >= metadataWaitLogEvery {
		if m.metadataWaitLogged == nil {
			m.metadataWaitLogged = make(map[string]time.Time)
		}
		m.metadataWaitLogged[target] = time.Now()
		log.Printf("[CLUSTER] Handoffs to %s wait until it has caught up with the cluster metadata", target)
	}
	return false
}
