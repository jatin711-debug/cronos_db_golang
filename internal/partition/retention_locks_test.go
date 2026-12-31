package partition

import (
	"context"
	"fmt"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/internal/lifecycle"
	"github.com/jatin711-debug/cronos_db_golang/internal/storage"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

// observedContext calls observe with a running number each time a pass over the
// log asks whether it was canceled, which it does before every record.
type observedContext struct {
	context.Context
	calls   int
	observe func(call int)
}

func (c *observedContext) Err() error {
	c.calls++
	c.observe(c.calls)
	return c.Context.Err()
}

// A pass reads whole segments. Publishes to a replicated partition take
// ReplicateMu, and mutations and deliveries in lifecycle mode take lifecycleMu:
// neither may be held meanwhile.
func TestPruningReadsTheLogWithoutTheLocksOfPublishes(t *testing.T) {
	for _, replicated := range []bool{false, true} {
		t.Run(fmt.Sprintf("replicated=%v", replicated), func(t *testing.T) {
			cfg := lifecycleConfig(t)
			cfg.WALRelocationBytes = 1 << 20
			pm, p := lifecyclePartition(t, cfg)
			defer pm.Close()
			setReplicated(p, replicated)
			p.leader.Store(replicated)
			if err := p.ConsumerGroup.CreateGroup("g", "a", []int32{0}); err != nil {
				t.Fatal(err)
			}
			if !replicated {
				// Moved to the end of the log, which takes the locks for each event.
				for i := range 3 {
					appendMaintenanceEvent(t, p, fmt.Sprint("future", i), "a", time.Now().Add(time.Hour), 200)
				}
			}
			done := appendMaintenanceEvent(t, p, "done", "a", time.Now().Add(-time.Hour), 2048)
			if err := p.ConsumerGroup.CommitDelivery("g", 0, []*types.Event{done}); err != nil {
				t.Fatal(err)
			}
			ctx := &observedContext{Context: context.Background(), observe: func(call int) {
				for name, lock := range map[string]interface {
					TryLock() bool
					Unlock()
				}{"append": &p.ReplicateMu, "lifecycle": &p.lifecycleMu} {
					if !lock.TryLock() {
						t.Errorf("%s lock held while the log is read (%d)", name, call)
						continue
					}
					lock.Unlock()
				}
			}}
			n, err := p.PruneWAL(ctx, storage.PruneOptions{AllCompleted: true})
			if err != nil || n == 0 {
				t.Fatalf("removed %d segments: %v", n, err)
			}
			if ctx.calls < 3 {
				t.Fatalf("looked %d times, which is no proof", ctx.calls)
			}
		})
	}
}

// What has changed while a segment was read is seen before the segment goes,
// at whatever moment of the pass it changed.
func TestPruningSeesWhatChangedWhileItRead(t *testing.T) {
	for _, test := range []struct {
		name   string
		change func(t *testing.T, p *Partition) (undo func())
	}{
		{"this node stops leading", func(t *testing.T, p *Partition) func() {
			p.leader.Store(false)
			return func() { p.leader.Store(true) }
		}},
		{"this node leads again after another", func(t *testing.T, p *Partition) func() {
			if err := p.PersistEpoch(p.Epoch() + 2); err != nil {
				t.Error(err)
			}
			return func() {}
		}},
		{"a dead letter that no replica has", func(t *testing.T, p *Partition) func() {
			p.expectedFollowers = 1
			if err := p.DLQ.Add(&types.Event{MessageId: "event", Topic: "a"}, "d", 3, "error", "s"); err != nil {
				t.Error(err)
			}
			return func() { p.expectedFollowers = 0 }
		}},
		{"a publish that turns out not to be accepted", func(t *testing.T, p *Partition) func() {
			e, err := p.Wal.ReadEvent(0)
			if err != nil {
				t.Error(err)
				return func() {}
			}
			p.HoldUnaccepted([]*types.Event{e}, false)
			return p.dropHeld
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			pm, p := lifecyclePartition(t, lifecycleConfig(t))
			defer pm.Close()
			setReplicated(p, true)
			p.leader.Store(true)
			if err := p.ConsumerGroup.CreateGroup("g", "a", []int32{0}); err != nil {
				t.Fatal(err)
			}
			done := appendMaintenanceEvent(t, p, "done", "a", time.Now().Add(-time.Hour), 2048)
			if err := p.ConsumerGroup.CommitDelivery("g", 0, []*types.Event{done}); err != nil {
				t.Fatal(err)
			}
			for at := 1; ; at++ {
				undo := func() {}
				changed := false
				ctx := &observedContext{Context: context.Background(), observe: func(call int) {
					if call == at {
						changed = true
						undo = test.change(t, p)
					}
				}}
				n, err := p.PruneWAL(ctx, storage.PruneOptions{AllCompleted: true})
				if !changed {
					if err != nil || n != 1 {
						t.Fatalf("a pass without a change removed %d segments: %v", n, err)
					}
					if at < 3 {
						t.Fatalf("the change was made at %d moments, which is no proof", at-1)
					}
					return
				}
				if n != 0 || p.Wal.GetFirstOffset() != 0 {
					t.Fatalf("the segment was removed after the change (%d)", at)
				}
				undo()
			}
		})
	}
}

// A segment goes while no publish, mutation, delivery or request of another
// leader is under way in the partition.
func TestSegmentsAreRemovedUnderTheLocksOfPublishes(t *testing.T) {
	for _, name := range []string{"append", "lifecycle"} {
		t.Run(name, func(t *testing.T) {
			pm, p := lifecyclePartition(t, lifecycleConfig(t))
			defer pm.Close()
			setReplicated(p, true)
			p.leader.Store(true)
			if err := p.ConsumerGroup.CreateGroup("g", "a", []int32{0}); err != nil {
				t.Fatal(err)
			}
			done := appendMaintenanceEvent(t, p, "done", "a", time.Now().Add(-time.Hour), 2048)
			if err := p.ConsumerGroup.CommitDelivery("g", 0, []*types.Event{done}); err != nil {
				t.Fatal(err)
			}
			unlock := p.ReplicateMu.Unlock
			if name == "append" {
				p.ReplicateMu.Lock()
			} else {
				p.lifecycleMu.RLock() // as a delivery does, and as lookups may
				unlock = p.lifecycleMu.RUnlock
			}
			pruned := make(chan error, 1)
			go func() {
				n, err := p.PruneWAL(context.Background(), storage.PruneOptions{AllCompleted: true})
				if err == nil && n != 1 {
					err = fmt.Errorf("removed %d segments, want 1", n)
				}
				pruned <- err
			}()
			select {
			case err := <-pruned:
				t.Errorf("the pass did not wait: %v", err)
				pruned <- nil
			case <-time.After(100 * time.Millisecond):
			}
			if first := p.Wal.GetFirstOffset(); first != 0 {
				t.Errorf("the log starts at %d while the lock is held", first)
			}
			unlock()
			if err := <-pruned; err != nil {
				t.Fatal(err)
			}
		})
	}
}

// An event that is canceled just before it would be moved is not moved: the
// copy would bring it back.
func TestRelocationLeavesAnEventThatWasCanceledMeanwhile(t *testing.T) {
	cfg := lifecycleConfig(t)
	cfg.WALRelocationBytes = 1 << 20
	pm, p := lifecyclePartition(t, cfg)
	defer pm.Close()
	e := appendMaintenanceEvent(t, p, "future", "a", time.Now().Add(time.Hour), 2048)
	asked := 0
	p.diskAdmission = func() error { // asked before each event that is to be moved
		asked++
		_, err := p.MutateEvent(context.Background(), mutation(e, "cancel", 0), lifecycle.Cancel)
		return err
	}
	if _, err := p.PruneWAL(context.Background(), storage.PruneOptions{AllCompleted: true}); err != nil {
		t.Fatal(err)
	}
	if asked != 1 {
		t.Fatalf("%d events were to be moved, want 1", asked)
	}
	if last := p.Wal.GetLastOffset(); last != 1 {
		t.Fatalf("the log ends at offset %d, want 1, the cancellation", last)
	}
	if err := p.Wal.Failure(); err != nil {
		t.Fatal(err)
	}
}

// Publishes, mutations and deliveries go on while passes read the log, move
// events and remove segments. No pass may take a log that is being written for
// a damaged one, or remove anything that is still needed.
func TestPruningAlongsidePublishesAndMutations(t *testing.T) {
	cfg := lifecycleConfig(t)
	cfg.SegmentSizeBytes = 4096
	cfg.WALRelocationBytes = 8192
	pm, p := lifecyclePartition(t, cfg)
	defer pm.Close()
	if err := p.ConsumerGroup.CreateGroup("g", "a", []int32{0}); err != nil {
		t.Fatal(err)
	}

	stop := make(chan struct{})
	running := func() bool {
		select {
		case <-stop:
			return false
		default:
			return true
		}
	}
	type planned struct {
		reference *types.EventReference
		at        int64
		canceled  bool
	}
	var mu sync.Mutex
	var future []*planned
	var unfinished []*types.Event
	var work, passes sync.WaitGroup
	work.Go(func() {
		for i := 0; running() && i < 5000; i++ {
			at := time.Now().Add(time.Hour)
			if i%3 != 0 {
				at = time.Now().Add(-time.Hour)
			}
			e := &types.Event{MessageId: fmt.Sprint(i), Topic: "a", Payload: make([]byte, 100), ScheduleTs: at.UnixMilli()}
			if err := p.Wal.AppendEvent(e); err != nil {
				t.Error(err)
				return
			}
			switch {
			case i%3 == 0:
				mu.Lock()
				future = append(future, &planned{reference: lifecycle.Reference(e), at: e.ScheduleTs})
				mu.Unlock()
			case i > 400 && i%200 == 1:
				unfinished = append(unfinished, e)
			default:
				if err := p.ConsumerGroup.CommitDelivery("g", 0, []*types.Event{e}); err != nil {
					t.Error(err)
					return
				}
			}
		}
	})
	work.Go(func() {
		for i := 0; running(); i++ {
			mu.Lock()
			if len(future) == 0 {
				mu.Unlock()
				continue
			}
			target := future[rand.IntN(len(future))]
			mu.Unlock()
			if target.canceled {
				continue
			}
			state, err := p.EventState(target.reference)
			if err != nil {
				t.Errorf("state of %v: %v", target.reference, err)
				return
			}
			req := &types.EventMutationRequest{Reference: target.reference, RequestId: fmt.Sprint(i), ExpectedRevisionOffset: state.RevisionOffset, ExpectedRevisionTerm: state.RevisionTerm}
			kind := lifecycle.Cancel
			if i%2 == 0 {
				kind, req.ScheduleTs = lifecycle.Reschedule, target.at+int64(i)
			}
			if _, err := p.MutateEvent(context.Background(), req, kind); err != nil {
				t.Errorf("%s %v: %v", kind, target.reference, err)
				return
			}
			target.at, target.canceled = req.ScheduleTs, kind == lifecycle.Cancel
		}
	})
	removed := 0
	passes.Go(func() {
		for running() {
			n, err := p.PruneWAL(context.Background(), storage.PruneOptions{AllCompleted: true})
			if err != nil {
				t.Error(err)
				return
			}
			removed += n
		}
	})
	time.Sleep(1500 * time.Millisecond)
	close(stop)
	work.Wait()
	passes.Wait()

	if err := p.Wal.Failure(); err != nil {
		t.Fatal(err)
	}
	if removed == 0 {
		t.Fatal("no pass removed anything")
	}
	for _, e := range unfinished {
		if _, err := p.Wal.ReadEvent(e.Offset); err != nil {
			t.Errorf("an event nobody has finished: %v", err)
		}
	}
	live := 0
	for _, target := range future {
		state, err := p.EventState(target.reference)
		if target.canceled {
			continue // its record may be gone with its segment
		}
		if err != nil || state.Canceled || state.ScheduleTs != target.at {
			t.Errorf("future event %v: state %v, want schedule %d: %v", target.reference, state, target.at, err)
		}
		live++
	}
	t.Logf("removed %d segments; %d future events live, %d canceled, %d unfinished", removed, live, len(future)-live, len(unfinished))
}
