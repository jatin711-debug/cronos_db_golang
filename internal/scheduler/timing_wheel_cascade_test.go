package scheduler

import (
	"math"
	"math/rand"
	"testing"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

func TestTimingWheelFarFutureDoesNotWrap(t *testing.T) {
	const start = 1_700_000_000_000
	tw := NewTimingWheel(10, 100, 10, 0, start)
	defer tw.Close()
	for id, ts := range []int64{start + 10, start + 365*24*60*60*1000, math.MaxInt64} {
		if err := tw.AddTimer(NewTimer(int64(id), &types.Event{ScheduleTs: ts})); err != nil {
			t.Fatal(err)
		}
	}
	if got := firedAt(tw, 3, 200); len(got) != 1 || got[0] != 1 {
		t.Fatalf("unexpected expirations: %v", got)
	}
	for _, id := range []int64{1, 2} {
		if err := tw.RemoveTimer(id); err != nil {
			t.Fatalf("lost timer %d: %v", id, err)
		}
	}
}

// When a batch fails, the scheduler returns every supplied timer to its pool.
// None of those pointers may remain in the wheel.
func TestTimingWheelFailedBatchLeavesNoTimers(t *testing.T) {
	tw := NewTimingWheel(10, 10, 1, 0, 0)
	defer tw.Close()
	if err := tw.AddTimer(NewTimer(1, &types.Event{ScheduleTs: 30})); err != nil {
		t.Fatal(err)
	}
	timers := []*Timer{
		NewTimer(2, &types.Event{ScheduleTs: 30}),
		NewTimer(3, &types.Event{ScheduleTs: 210}),
		NewTimer(4, &types.Event{ScheduleTs: 1100}), // too far for these two levels
	}
	if err := tw.AddTimers(timers); err == nil {
		t.Fatal("expected overflow limit error")
	}
	if got := tw.GetStats().ActiveTimers; got != 1 {
		t.Fatalf("wheel holds %d timers after failed batch, want the original one", got)
	}
	if got := firedAt(tw, 3, 30); len(got) != 1 || got[1] != 3 {
		t.Fatalf("unexpected expirations: %v", got)
	}
}

func TestTimingWheelRemovalAfterCascadePreservesOtherTimers(t *testing.T) {
	tw := NewTimingWheel(10, 10, 3, 0, 0)
	defer tw.Close()
	for id := int64(1); id <= 3; id++ {
		if err := tw.AddTimer(NewTimer(id, &types.Event{ScheduleTs: 150})); err != nil {
			t.Fatal(err)
		}
	}
	for range 10 {
		tw.Tick()
	}
	if err := tw.RemoveTimer(1); err != nil {
		t.Fatal(err)
	}
	if got := firedAt(tw, 2, 20); len(got) != 2 || got[2] != 15 || got[3] != 15 {
		t.Fatalf("canceling one cascaded timer changed the others: %v", got)
	}
}

// firedAt ticks the wheel until every timer has expired, or limit ticks have
// passed, and returns the tick at which each timer left the wheel.
func firedAt(tw *TimingWheel, timers int, limit int64) map[int64]int64 {
	fired := make(map[int64]int64, timers)
	for len(fired) < timers && tw.GetCurrentTick() < limit {
		tick := tw.GetCurrentTick()
		tw.Tick()
		for drained := false; !drained; {
			select {
			case batch := <-tw.GetExpiredChannel():
				for _, timer := range batch {
					fired[timer.EventID] = tick
				}
			default:
				drained = true
			}
		}
	}
	return fired
}

// A timer leaves the wheel on the tick of its expiry whichever level it
// started on, and wherever in a rotation the wheel was when it was added.
//
// The second half matters: a server adds its first far timer at an arbitrary
// moment, not at tick 0. An overflow level that counted its time from that
// moment, while being advanced on this wheel's rotations, handed timers down
// too early; they then wrapped around the lower wheel and fired a whole
// rotation before they were due.
func TestTimingWheel_FiresOnTheExpiryTickFromEveryLevel(t *testing.T) {
	const (
		tickMs    = 10
		wheelSize = 10 // level 0 spans 100 ms, level 1 one second, level 2 ten seconds
		startMs   = 1_700_000_000_000
	)
	rng := rand.New(rand.NewSource(1))

	for run := 0; run < 60; run++ {
		tw := NewTimingWheel(tickMs, wheelSize, 5, 0, startMs)
		type want struct{ added, due int64 }
		wants := make(map[int64]want)
		var last int64

		// Timers are added at several moments of the same wheel's life, so
		// overflow levels are both created and reused part-way through a
		// rotation.
		id := int64(0)
		for burst := 0; burst < 4; burst++ {
			for skip := rng.Intn(3 * wheelSize); skip > 0; skip-- {
				tw.Tick()
			}
			for n := 0; n < 5; n++ {
				id++
				delayTicks := int64(1 + rng.Intn(25*wheelSize)) // up to 2.5 s: reaches level 2
				now := tw.GetCurrentTick()
				event := &types.Event{Offset: id, ScheduleTs: startMs + (now+delayTicks)*tickMs}
				if err := tw.AddTimer(NewTimer(id, event)); err != nil {
					t.Fatalf("run %d: add timer %d: %v", run, id, err)
				}
				wants[id] = want{added: now, due: now + delayTicks}
				last = max(last, now+delayTicks)
			}
		}

		// Timers that came due while later bursts were being added have left
		// the wheel already; this test is about the ones still pending.
		for drained := false; !drained; {
			select {
			case batch := <-tw.GetExpiredChannel():
				for _, timer := range batch {
					delete(wants, timer.EventID)
				}
			default:
				drained = true
			}
		}

		fired := firedAt(tw, len(wants), last+3*wheelSize*wheelSize)
		for timerID, w := range wants {
			got, ok := fired[timerID]
			switch {
			case !ok:
				t.Fatalf("run %d: timer added at tick %d and due at tick %d never fired", run, w.added, w.due)
			case got != w.due:
				t.Fatalf("run %d: timer added at tick %d and due at tick %d fired at tick %d (%+d ticks)",
					run, w.added, w.due, got, got-w.due)
			}
		}
	}
}
