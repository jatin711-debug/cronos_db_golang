package scheduler

import (
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

// S4: ColdStore must handle negative scheduleTS without stranding them after MaxInt64,
// and must not wrap floor when scanning up to math.MaxInt64.
func TestAudit_ColdStoreNegativeTimestampAndMaxInt64Floor(t *testing.T) {
	cs, err := NewColdStore(t.TempDir(), nil)
	if err != nil {
		t.Fatalf("NewColdStore: %v", err)
	}
	defer cs.Close()

	if err := cs.Store(42, -500); err != nil {
		t.Fatalf("Store negative ts: %v", err)
	}
	entries, err := cs.ScanRangeEntriesLimit(0, 1000, 10)
	if err != nil {
		t.Fatalf("ScanRangeEntriesLimit: %v", err)
	}
	if len(entries) != 1 || entries[0].Offset != 42 {
		t.Fatalf("expected negative-ts offset 42 to be scannable from 0, got %+v", entries)
	}
	if err := cs.DeleteIfPresent(42, -500); err != nil {
		t.Fatalf("DeleteIfPresent negative ts: %v", err)
	}

	// Scanning empty store up to math.MaxInt64 must not overflow floor to math.MinInt64.
	if _, err := cs.ScanRangeEntriesLimit(0, math.MaxInt64, 10); err != nil {
		t.Fatalf("ScanRangeEntriesLimit MaxInt64: %v", err)
	}
	cs.floorMu.Lock()
	floor := cs.floor
	cs.floorMu.Unlock()
	if floor < 0 {
		t.Fatalf("cold store floor overflowed to negative value: %d", floor)
	}
}

// S2 + S3: Overflow retry re-insertion must not drop valid timers when one timer
// has a duplicate EventID, and AdvanceTo/Close must be race-free.
func TestAudit_TimingWheelRetryDoesNotDropBatchOnDuplicate(t *testing.T) {
	tw := NewTimingWheel(10, 8, 4, 0, time.Now().UnixMilli())
	tw.initialize()
	defer tw.Close()

	// Pre-install a timer with EventID=1 so retry of EventID=1 collides,
	// while EventID=2 should still be re-inserted cleanly.
	now := time.Now().UnixMilli()
	t1Existing := tw.GetTimerFast(1, &types.Event{Offset: 1, ScheduleTs: now + 50}, now)
	if err := tw.AddTimer(t1Existing); err != nil {
		t.Fatalf("AddTimer existing: %v", err)
	}

	tw.mu.Lock()
	tw.overflowRetry = []*Timer{
		tw.GetTimerFast(1, &types.Event{Offset: 1, ScheduleTs: now + 50}, now),
		tw.GetTimerFast(2, &types.Event{Offset: 2, ScheduleTs: now + 50}, now),
	}
	tw.mu.Unlock()

	tw.Tick()

	tw.mu.RLock()
	_, has2 := tw.timers[2]
	tw.mu.RUnlock()
	if !has2 {
		t.Fatal("expected non-duplicate timer 2 from overflowRetry to survive duplicate timer 1")
	}
}

// S7: GetNextEventTime must include startTimeMs (not return 1970 dates),
// Stop() must write final timer_state.json even within 10s of startup, and
// restart+stop must not panic.
func TestAudit_SchedulerNextEventTimeCheckpointAndRestart(t *testing.T) {
	dir := t.TempDir()
	s, err := NewScheduler(dir, 0, 10, 64, 0, nil, nil)
	if err != nil {
		t.Fatalf("NewScheduler: %v", err)
	}

	next := s.GetNextEventTime()
	if next.Year() < 2020 {
		t.Fatalf("GetNextEventTime returned epoch-relative timestamp %v (missing startTimeMs)", next)
	}

	s.Start()
	s.SetHydratorIntervals(100, 500)
	s.Stop()

	// Final checkpoint must exist immediately after Stop() even though <10s elapsed.
	if _, err := os.Stat(filepath.Join(dir, "timer_state.json")); err != nil {
		t.Fatalf("expected final timer_state.json after Stop(), got %v", err)
	}

	// Restart + Stop must not panic on closed workerDone.
	s.Start()
	s.Stop()
}
