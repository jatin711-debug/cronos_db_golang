package partition

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sort"

	"github.com/jatin711-debug/cronos_db_golang/internal/dedup"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

// A publish appends its events to the log before it knows whether they will be
// accepted: replication to the required replicas, a requested fsync, or
// scheduling can still fail. The log cannot take the events back, so the
// partition holds them instead. Held events are not scheduled, and their
// message IDs are recorded as appended rather than accepted, until one of
// these confirms that the log is replicated far enough:
//
//   - a retry of the publish, which is finished instead of appended again;
//   - a later publish that succeeds, since followers hold a prefix of the log;
//   - the replication leader's maintenance loop, once catch-up gets there.
//
// A restart or a promotion schedules everything in the log, so both start
// with nothing held.

// heldRange is a run of consecutive log offsets whose publish was not accepted.
type heldRange struct {
	from, to int64
	// claimed is true when the publish claimed the message IDs for
	// deduplication, false when it allowed duplicates.
	claimed bool
}

// acceptChunk bounds how many log offsets one step of accepting covers.
const acceptChunk = 10_000

// acceptChunkBytes bounds how much of the log one read of held events takes.
const acceptChunkBytes = 4 << 20

// HoldUnaccepted records that events are in the log but that their publish
// failed before it was accepted. events must be consecutive; claimed says
// whether the publish claimed their message IDs.
func (p *Partition) HoldUnaccepted(events []*types.Event, claimed bool) {
	if len(events) == 0 {
		return
	}
	p.heldMu.Lock()
	defer p.heldMu.Unlock()

	p.insertHeldLocked(heldRange{from: events[0].Offset, to: events[len(events)-1].Offset, claimed: claimed})
	if !claimed || p.DedupStore == nil {
		return
	}
	ids := make([]string, 0, len(events))
	stored := make([]int64, 0, len(events))
	createdTS := make([]int64, 0, len(events))
	for _, event := range events {
		key := dedup.EventKey(event)
		known, found, err := p.DedupStore.GetOffset(key)
		if outcome, _ := dedup.DecodeOffset(known); err == nil && found && outcome == dedup.Accepted {
			// Another replica has sent the ID meanwhile, as that of an event that
			// was accepted long ago (see recordSentIDs). This one can still be cut
			// from the log, and must not take the record along.
			continue
		}
		ids, stored, createdTS = append(ids, key), append(stored, dedup.AppendedAt(event.Offset)), append(createdTS, event.CreatedTs)
	}
	if err := p.DedupStore.PutBatch(ids, stored, createdTS); err != nil {
		// The IDs stay claimed, so retries are refused until these records are
		// rebuilt from the log, at the next restart or promotion.
		p.NoteUnrecordedIDs()
		log.Printf("[Partition %d] Recording %d unaccepted events at offsets %d-%d failed: %v",
			p.ID, len(events), events[0].Offset, events[len(events)-1].Offset, err)
	}
}

// recordAppended records the message IDs of entries of the log as appended, except
// those that are recorded as of an accepted publish. first is the first entry that
// is only known to be appended, -1 for none, and stored how many records changed.
//
// heldMu keeps IDs that another replica sends from being replaced (see
// recordSentIDs). It is taken once for all entries: whoever takes it for each of
// them waits for a part of those IDs each time, and a promotion for all of that.
func (p *Partition) recordAppended(events []*types.Event) (first int64, stored int, err error) {
	first = -1
	p.heldMu.Lock()
	defer p.heldMu.Unlock()
	for _, event := range events {
		key, value := dedup.EventKey(event), dedup.AppendedAt(event.Offset)
		known, found, err := p.DedupStore.GetOffset(key)
		if err != nil {
			return first, stored, fmt.Errorf("dedup recovery lookup %q: %w", event.GetMessageId(), err)
		}
		if outcome, _ := dedup.DecodeOffset(known); found && outcome == dedup.Accepted {
			continue
		}
		if first < 0 {
			first = event.Offset
		}
		if found && known == value {
			continue
		}
		if err := p.DedupStore.Put(key, value, event.GetCreatedTs()); err != nil {
			return first, stored, fmt.Errorf("dedup recovery put %q: %w", event.GetMessageId(), err)
		}
		stored++
	}
	return first, stored, nil
}

// insertHeldLocked adds a range, keeping held ordered by offset and joining it
// to a neighbour it continues. A partition that cannot reach its replicas
// fails every publish, and all of them collapse into one range.
func (p *Partition) insertHeldLocked(r heldRange) {
	i := sort.Search(len(p.held), func(i int) bool { return p.held[i].from > r.from })
	if i > 0 && p.held[i-1].to+1 == r.from && p.held[i-1].claimed == r.claimed {
		p.held[i-1].to = r.to
	} else {
		p.held = append(p.held, heldRange{})
		copy(p.held[i+1:], p.held[i:])
		p.held[i] = r
		i++
	}
	if i < len(p.held) && p.held[i-1].to+1 == p.held[i].from && p.held[i-1].claimed == p.held[i].claimed {
		p.held[i-1].to = p.held[i].to
		p.held = append(p.held[:i], p.held[i+1:]...)
	}
	p.heldCount.Store(int32(len(p.held)))
}

// HasUnaccepted reports whether any publish is held. It is one atomic load, so
// the publish path can ask on every request.
func (p *Partition) HasUnaccepted() bool { return p.heldCount.Load() > 0 }

// AcceptThrough accepts the held publishes whose events are at or below
// offset: it schedules the events and records their message IDs as accepted.
// The caller must know the log to be replicated as required up to offset.
func (p *Partition) AcceptThrough(offset int64) error {
	if !p.HasUnaccepted() {
		return nil
	}
	// The change feed waits behind held publishes.
	defer p.wakeFeed()
	p.heldMu.Lock()
	defer p.heldMu.Unlock()
	defer func() { p.heldCount.Store(int32(len(p.held))) }()

	for len(p.held) > 0 && p.held[0].from <= offset {
		r := &p.held[0]
		for through := min(r.to, offset); r.from <= through; {
			end := min(r.from+acceptChunk-1, through)
			if err := p.acceptRangeLocked(r.from, end, r.claimed); err != nil {
				return err
			}
			r.from = end + 1
		}
		if r.from > r.to {
			p.held = p.held[1:]
		}
	}
	return nil
}

// acceptRangeLocked schedules the log entries in [from, to] and, when their
// publish claimed them, records the message IDs as accepted.
func (p *Partition) acceptRangeLocked(from, to int64, claimed bool) error {
	// The range is read acceptChunkBytes at a time, so the events held at once
	// do not depend on how many there are.
	for from <= to {
		events, err := p.Wal.ReadEventsWithin(from, to, acceptChunkBytes)
		if err != nil {
			return err
		}
		if len(events) == 0 {
			return nil
		}
		from = events[len(events)-1].Offset + 1
		active := make([]*types.Event, 0, len(events))
		for _, event := range events {
			if p.ActiveEvent(event) {
				active = append(active, event)
			}
		}
		if err := p.Scheduler.ScheduleBatch(active); err != nil {
			return err
		}
		if claimed {
			p.recordAccepted(events)
		}
	}
	return nil
}

// recordAccepted moves message IDs from appended to accepted. An ID whose
// record no longer says "appended at this offset" is left alone: it was
// released, or belongs to a different publish by now.
func (p *Partition) recordAccepted(events []*types.Event) {
	if p.DedupStore == nil {
		return
	}
	ids := make([]string, 0, len(events))
	offsets := make([]int64, 0, len(events))
	createdTS := make([]int64, 0, len(events))
	for _, event := range events {
		key := dedup.EventKey(event)
		stored, found, err := p.DedupStore.GetOffset(key)
		if err != nil || !found || stored != dedup.AppendedAt(event.Offset) {
			continue
		}
		ids = append(ids, key)
		offsets = append(offsets, event.Offset)
		createdTS = append(createdTS, event.CreatedTs)
	}
	if err := p.DedupStore.PutBatch(ids, offsets, createdTS); err != nil {
		// The events are scheduled. Their IDs stay appended, which a retry
		// resolves without scheduling them again.
		log.Printf("[Partition %d] Recording %d accepted publishes failed: %v", p.ID, len(ids), err)
	}
}

// AcceptAppended finishes earlier publishes on a retry. logged are their
// events as read from the log, which the caller knows to be replicated as
// required up to the last of them. Publishes still held are scheduled and
// accepted with everything before them. The rest were found in the log after
// a restart or a promotion, which schedules them (loadTimers), so they are
// only recorded as accepted.
func (p *Partition) AcceptAppended(logged []*types.Event) error {
	last := int64(-1)
	for _, event := range logged {
		last = max(last, event.Offset)
	}
	if err := p.AcceptThrough(last); err != nil {
		return err
	}
	p.heldMu.Lock()
	defer p.heldMu.Unlock()
	p.recordAccepted(logged)
	return nil
}

// LoggedEvent returns the log entry at offset if it is the event with
// messageID on topic. inLog is false when the log does not hold that event there: it
// ends earlier, the entry was replaced by a newer leader's, or it was removed
// by retention. An error means the log could not be read.
func (p *Partition) LoggedEvent(topic, messageID string, offset int64) (event *types.Event, inLog bool, err error) {
	if offset < 0 || offset > p.Wal.GetLastOffset() {
		return nil, false, nil
	}
	events, err := p.Wal.ReadEvents(offset, offset)
	if err != nil {
		return nil, false, err
	}
	if len(events) != 1 || events[0].Offset != offset || events[0].MessageId != messageID || events[0].Topic != topic {
		return nil, false, nil
	}
	return events[0], true, nil
}

// resetSchedule drops what is scheduled and what waits to be dispatched. It
// is followed by scheduling the log again, at once or when this node next
// leads the partition.
func (p *Partition) resetSchedule() error {
	if p.Worker != nil {
		p.Worker.Clear()
	}
	if p.Scheduler == nil {
		return nil
	}
	return p.Scheduler.Reset()
}

// forgetBeyondLog removes what consumer groups have recorded as finished at
// offset and beyond: this replica's log does not hold those entries (see
// consumer.GroupManager.ForgetCompletionsFrom). why says so in the log line.
func (p *Partition) forgetBeyondLog(offset int64, why string) error {
	if p.ConsumerGroup == nil {
		return nil
	}
	groups, err := p.ConsumerGroup.ForgetCompletionsFrom(p.ID, offset)
	if err != nil {
		return fmt.Errorf("partition %d: forget consumer progress from offset %d: %w", p.ID, offset, err)
	}
	if groups > 0 {
		log.Printf("[Partition %d] Consumer progress of %d groups reached to offset %d or beyond and was brought back to it: %s",
			p.ID, groups, offset, why)
	}
	return nil
}

// CutLog removes the log entries at offset and beyond, which the partition's
// leader does not have, and what this replica had recorded about them. It
// returns how many entries went. The caller holds ReplicateMu and has
// accepted the sender as leader.
func (p *Partition) CutLog(offset int64) (int, error) {
	if p.eventIndex() != nil {
		p.lifecycleMu.Lock()
		defer p.lifecycleMu.Unlock()
	}
	if offset >= p.Wal.GetNextOffset() {
		return 0, nil
	}
	// Before the entries go: if this fails, the next request cuts again.
	if err := p.forgetBeyondLog(offset, "the leader's log replaces what this replica held there"); err != nil {
		return 0, err
	}
	if !p.committedStays { // or else no entry that goes was committed
		p.dedupProgress.saveMu.Lock()
		defer p.dedupProgress.saveMu.Unlock()
	}
	p.dedupProgress.mu.Lock()
	defer p.dedupProgress.mu.Unlock()
	if !p.committedStays {
		if err := errors.Join(p.loadDedupState(), p.lowerDurableIDs(offset)); err != nil {
			return 0, err
		}
	}
	removed, err := p.Wal.TruncateToOffset(offset)
	p.dedupLogCut(offset)
	if p.ConsumerGroup != nil {
		// A read of the log made between the forgetting above and the cut
		// saw the entries that went.
		p.ConsumerGroup.NoteLogCut(p.ID)
	}
	if p.eventIndex() != nil {
		// A suffix cut can reuse offsets for another term or identity. No
		// lifecycle reader may observe heads from the previous WAL generation.
		if err == nil {
			err = p.eventIndex().Rebuild(context.Background(), p.Wal)
		}
		if err != nil {
			p.Wal.Fail(err)
		}
	}
	return removed, err
}

// dropHeld forgets held publishes. It is called when the whole log is about to
// be scheduled, and when this node stops leading and can no longer accept them.
func (p *Partition) dropHeld() {
	p.heldMu.Lock()
	p.held = nil
	p.heldCount.Store(0)
	p.heldMu.Unlock()
}
