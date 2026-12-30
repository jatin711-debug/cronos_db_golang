package partition

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/internal/dedup"
	"github.com/jatin711-debug/cronos_db_golang/internal/metrics"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"github.com/jatin711-debug/cronos_db_golang/pkg/utils"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// IDs of entries that this replica never had.
//
// A message ID is refused for --dedup-ttl, seven days by default, while its
// event leaves the log as soon as it is finished, often after minutes. A replica
// that gets the leader's log because it is new, lost its disk or was down for
// longer than that finds no trace of the events in between. When it was made
// leader, it accepted them once more if their producer sent them again.
//
// So it notes which entries it has missed (noteLogBegins), and asks the other
// replicas for the IDs of those that have not expired. They list them from their
// duplicate stores. The leader comes first, which has all of them as a rule. If
// a replica says that it lacks some itself, the next one is asked, and so on. A
// planned handoff waits until the target has asked every node it can reach. An
// election cannot wait: a leader goes on asking.

const (
	// missingIDsPause is how long a replica waits before it asks a node again
	// that did not answer to the end, and missingIDsUnable the same for one that
	// cannot, being of an earlier build.
	missingIDsPause  = 10 * time.Second
	missingIDsUnable = 5 * time.Minute
	// missingIDsStall is how long a node may take for one part.
	missingIDsStall = time.Minute
)

// addMissing notes that the IDs of the entries from from to to are not in the
// store. The caller holds dedupProgress.mu.
func (p *Partition) addMissing(from, to int64) {
	d := &p.dedupProgress
	if d.missing != nil {
		from, to = min(from, d.missing.from), max(to, d.missing.to)
	}
	d.missing = &offsetRange{from, to}
	p.idsMissing.CompareAndSwap(0, 1)
	metrics.SetDedupMissingOffsets(p.ID, to-from+1)
}

// SetOtherReplicas supplies the internal addresses of the nodes other than this
// one that hold a partition and are alive, its leader first. all says that no
// other node holds it.
func (pm *PartitionManager) SetOtherReplicas(others func(partitionID int32) (addresses []string, all bool)) {
	pm.mu.Lock()
	pm.otherReplicas = others
	pm.mu.Unlock()
}

// missingIDsRequest is what a replica asks the others for.
type missingIDsRequest struct {
	entries  offsetRange
	sources  map[string]*missingIDsSource // by address
	received int
}

// missingIDsSource is how far a node has answered.
type missingIDsSource struct {
	after  []byte    // the last part it has sent
	done   bool      // it has sent all it has
	lacks  bool      // but lacks some itself
	again  time.Time // when to ask it again
	unable bool      // it cannot answer
	said   string    // the last error, which is logged once
}

// followMissingIDs gets the missing IDs from the other replicas, whenever there
// are some, until the partition closes.
func (pm *PartitionManager) followMissingIDs(p *Partition) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	utils.GoSafe("partition-missing-ids-stop", func() {
		select {
		case <-p.deliveryQuit:
			cancel()
		case <-ctx.Done():
		}
	})
	defer metrics.SetDedupMissingOffsets(p.ID, 0) // it is not open any more
	var request missingIDsRequest
	for {
		select {
		case <-time.After(dedupFollowInterval):
		case <-ctx.Done():
			return
		}
		pm.mu.RLock()
		others := pm.otherReplicas
		pm.mu.RUnlock()
		if others == nil || !p.dedupProgress.mu.TryLock() {
			continue
		}
		missing := p.dedupProgress.missing
		p.dedupProgress.mu.Unlock()
		if missing == nil {
			request = missingIDsRequest{}
			metrics.SetDedupMissingOffsets(p.ID, 0)
			continue
		}
		if request.entries != *missing || request.sources == nil {
			request = missingIDsRequest{entries: *missing, sources: make(map[string]*missingIDsSource)}
		}
		addresses, all := others(p.ID)
		pm.askForMissingIDs(ctx, p, &request, addresses, all)
	}
}

// askForMissingIDs asks those of the nodes that have not answered to the end.
func (pm *PartitionManager) askForMissingIDs(ctx context.Context, p *Partition, request *missingIDsRequest, addresses []string, all bool) {
	waiting := len(addresses) == 0 && !all // the others are not known yet, or not alive
	for _, address := range addresses {
		source := request.sources[address]
		if source == nil {
			source = &missingIDsSource{}
			request.sources[address] = source
		}
		if source.done {
			continue
		}
		if time.Now().Before(source.again) {
			all, waiting = false, waiting || !source.unable
			continue
		}
		p.idsMissing.CompareAndSwap(0, 1)
		err := pm.askSourceForMissingIDs(ctx, p, address, request, source)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			source.unable = status.Code(err) == codes.Unimplemented
			pause := missingIDsPause
			if source.unable {
				pause = missingIDsUnable
			}
			source.again = time.Now().Add(pause)
			all, waiting = false, waiting || !source.unable
			if text := err.Error(); text != source.said {
				source.said = text
				log.Printf("[Partition %d] The message IDs of removed events could not be read from %s yet: %v", p.ID, address, err)
			}
			continue
		}
		source.done = true
		if !source.lacks {
			pm.missingIDsReceived(p, request, "all")
			return
		}
	}
	switch {
	case all:
		// None has all of them. Together they had these. Or there is no other.
		pm.missingIDsReceived(p, request, "all that the other replicas have")
	case !waiting:
		// There is nobody else to ask at the moment, so nothing to wait for.
		p.idsMissing.Store(0)
	}
}

// missingIDsReceived notes that the IDs that were asked for have been received.
func (pm *PartitionManager) missingIDsReceived(p *Partition, request *missingIDsRequest, which string) {
	d, entries := &p.dedupProgress, request.entries
	d.mu.Lock()
	if d.missing == nil || *d.missing != entries {
		d.mu.Unlock()
		return // more are missing by now
	}
	d.missing = nil
	p.idsMissing.Store(0)
	metrics.SetDedupMissingOffsets(p.ID, 0)
	d.mu.Unlock()
	log.Printf("[Partition %d] Received %s of the unexpired message IDs of offsets %d-%d, which this replica had missed (%d IDs)", p.ID, which, entries.from, entries.to, request.received)
	if err := p.saveDedupPoint(); err != nil {
		log.Printf("[Partition %d] %v", p.ID, err) // tried again, and asked for again after a crash
	}
}

// askSourceForMissingIDs asks the node at address for the IDs, from where it broke
// off.
func (pm *PartitionManager) askSourceForMissingIDs(ctx context.Context, p *Partition, address string, request *missingIDsRequest, source *missingIDsSource) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stalled := time.AfterFunc(missingIDsStall, cancel)
	defer stalled.Stop()
	return pm.peers.MessageIDs(ctx, address, &types.ReplicationMessageIDsRequest{
		PartitionId: p.ID, FromOffset: request.entries.from, NextOffset: request.entries.to + 1, After: source.after,
	}, pm.replicationTLSConfig(), func(part *types.ReplicationMessageIDs) error {
		stalled.Reset(missingIDsStall)
		if err := p.recordSentIDs(part.GetIds()); err != nil {
			return err
		}
		p.idsMissing.Add(1)
		request.received += len(part.GetIds())
		source.after = part.GetAfter()
		source.lacks = source.lacks || !part.GetComplete()
		return nil
	})
}

// recordSentIDs stores IDs that another replica has sent. One that a publish
// records at the same time is a duplicate after it as before. heldMu keeps the
// record from being replaced by one of an event that is not accepted.
func (p *Partition) recordSentIDs(ids []*types.RecordedMessageID) error {
	recorded := make([]dedup.RecordedID, 0, len(ids))
	for _, id := range ids {
		recorded = append(recorded, dedup.RecordedID{Key: string(id.GetKey()), Offset: id.GetOffset(), CreatedTS: id.GetCreatedTs(), ExpiresTS: id.GetExpiresTs()})
	}
	p.heldMu.Lock()
	defer p.heldMu.Unlock()
	if err := p.DedupStore.PutRecorded(recorded); err != nil {
		return fmt.Errorf("store the message IDs: %w", err)
	}
	return nil
}

// RecordedIDs lists the unexpired message IDs that this node has recorded for
// the entries of a partition from the offset from to before next, a page at a
// time (see dedup.Manager.Recorded). complete says that it lacks none of them.
func (pm *PartitionManager) RecordedIDs(partitionID int32, after string, from, next int64) (ids []dedup.RecordedID, last string, complete bool, err error) {
	p, err := pm.GetInternalPartition(partitionID)
	if err != nil {
		return nil, "", false, err
	}
	if !p.holdStores() {
		return nil, "", false, fmt.Errorf("partition %d is closing", partitionID)
	}
	defer p.releaseStores()
	if p.DedupStore == nil {
		return nil, "", false, fmt.Errorf("partition %d has no dedup store", partitionID)
	}
	// Before the IDs are read: those that arrive meanwhile may be passed over.
	if complete, err = p.hasRecordedIDs(from, next); err != nil {
		return nil, "", false, err
	}
	ids, last, err = p.DedupStore.Recorded(after, from, next)
	return ids, last, complete, err
}

// hasRecordedIDs reports whether the store has the IDs of all entries from the
// offset from to before next.
func (p *Partition) hasRecordedIDs(from, next int64) (bool, error) {
	d := &p.dedupProgress
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := p.loadDedupState(); err != nil {
		return false, err
	}
	lacks := d.missing != nil && d.missing.from < next && d.missing.to >= from
	return !lacks && d.settledNext() >= next, nil
}
