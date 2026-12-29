package partition

import (
	"context"
	"fmt"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/internal/lifecycle"
	"github.com/jatin711-debug/cronos_db_golang/internal/logcontrol"
	"github.com/jatin711-debug/cronos_db_golang/internal/storage"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

func (p *Partition) terminalEvent(e *types.Event, accepted int64) bool {
	if logcontrol.IsTermStart(e) {
		if err := logcontrol.ValidateTermStart(e); err != nil {
			p.Wal.Fail(err)
			return false
		}
		return e.Offset <= accepted
	}
	if p.eventIndex() == nil {
		return false
	}
	terminal, err := p.eventIndex().TerminalThrough(e, accepted)
	if err != nil {
		p.Wal.Fail(err)
		return false
	}
	return terminal
}

// evacuateFuture moves only never-due work, keeping consumer completion tied
// to its physical offsets. The caller holds pruneMu and none of the partition's
// other locks: they are taken for each event that is moved (relocate), as a
// mutation takes them, and publishes and deliveries go on in between.
func (p *Partition) evacuateFuture(ctx context.Context, opts storage.PruneOptions, epoch int64, eligible func(*types.Event) bool) error {
	if p.eventIndex() == nil || p.relocationBytes <= 0 || opts.BeforeTimestamp > 0 {
		return nil
	}
	segments := p.Wal.GetSegments()
	if len(segments) < 2 {
		return nil
	}
	first := segments[0]
	var total int64
	for _, seg := range segments {
		total += seg.GetSize()
	}
	selected := opts.AllCompleted || opts.Filename == first.GetFilename() || (opts.BeforeOffset > 0 && first.GetLastOffset() < opts.BeforeOffset) || (opts.MaxBytes > 0 && total > opts.MaxBytes)
	if !selected {
		return nil
	}
	end := first.GetLastOffset()
	now := time.Now().UnixMilli()
	accepted := p.acceptedAndIndexed()
	walk := func(visit func(*types.Event) (bool, error)) error {
		for from := first.GetFirstOffset(); from <= end; {
			if err := ctx.Err(); err != nil {
				return err
			}
			events, err := p.Wal.ReadEventsWithin(from, min(from+255, end), 4<<20)
			if err != nil {
				return err
			}
			if len(events) == 0 {
				return nil
			}
			from = events[len(events)-1].Offset + 1
			for _, e := range events {
				more, err := visit(e)
				if err != nil {
					return err
				}
				if !more {
					return nil
				}
			}
		}
		return nil
	}
	// The index answers for the log as this leader has it (see mayPrune).
	lookup := func(e *types.Event) (active, terminal bool, err error) {
		p.lifecycleMu.RLock()
		defer p.lifecycleMu.RUnlock()
		if err := p.mayPrune(epoch); err != nil {
			return false, false, err
		}
		if active, err = p.eventIndex().Active(e); err != nil || active {
			return active, false, err
		}
		return false, p.terminalEvent(e, accepted), nil
	}
	// Do not copy future work from a segment pinned by an unresolved mutation,
	// an unaccepted append, or an unfinished due event.
	blocked := false
	if err := walk(func(e *types.Event) (bool, error) {
		active, terminal, err := lookup(e)
		if err != nil {
			return false, err
		}
		if e.Offset > accepted || (!active && !terminal) || (active && e.ScheduleTs <= now && !eligible(e)) {
			blocked = true
			return false, nil
		}
		return true, nil
	}); err != nil {
		return err
	}
	if blocked {
		return nil
	}
	remaining := p.relocationBytes
	return walk(func(e *types.Event) (bool, error) {
		active, _, err := lookup(e)
		if err != nil {
			return false, err
		}
		if !active || e.ScheduleTs <= time.Now().UnixMilli() {
			return true, nil
		}
		next, err := lifecycle.Replacement(e, lifecycle.Relocate, "", e.ScheduleTs)
		if err != nil {
			return false, err
		}
		// Include the actual WAL framing and the maximum cipher overhead.
		cost := int64(storage.EventRecordSize(next) + storage.MaxRecordLength - storage.MaxEventRecordSize)
		if cost > remaining {
			return false, nil
		}
		if p.diskAdmission != nil {
			if err = p.diskAdmission(); err != nil {
				return false, err
			}
		}
		moved, err := p.relocate(e, next, epoch)
		if err != nil {
			return false, err
		}
		if moved {
			remaining -= cost
		}
		return remaining > 0, nil
	})
}

// relocate appends next, the copy that replaces e. It reports false when e was
// canceled, rescheduled or came due since it was looked at.
func (p *Partition) relocate(e, next *types.Event, epoch int64) (bool, error) {
	if p.Replicated() {
		// Appended and replicated in offset order, as publishes and mutations.
		p.ReplicateMu.Lock()
		defer p.ReplicateMu.Unlock()
	}
	if moved, err := p.appendRelocated(e, next, epoch); err != nil || !moved || !p.Replicated() {
		return moved, err
	}
	leader := p.replQuorum.Load()
	if leader == nil {
		p.HoldUnaccepted([]*types.Event{next}, false)
		return false, fmt.Errorf("partition %d lost leadership while relocating offset %d", p.ID, e.Offset)
	}
	if err := leader.Replicate([]*types.Event{next}); err != nil {
		p.HoldUnaccepted([]*types.Event{next}, false)
		return false, fmt.Errorf("relocation of offset %d has an unknown outcome: %w", e.Offset, err)
	}
	return true, nil
}

func (p *Partition) appendRelocated(e, next *types.Event, epoch int64) (bool, error) {
	p.lifecycleMu.Lock()
	defer p.lifecycleMu.Unlock()
	if err := p.mayPrune(epoch); err != nil {
		return false, err
	}
	active, err := p.eventIndex().Active(e)
	if err != nil || !active || e.ScheduleTs <= time.Now().UnixMilli() {
		return false, err
	}
	return true, p.appendLifecycle(next, e)
}
