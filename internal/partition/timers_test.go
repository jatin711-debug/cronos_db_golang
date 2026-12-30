package partition

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/internal/delivery"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

// waitForTimers waits until the partition has read its log for its timers, or
// has given up.
func waitForTimers(t *testing.T, p *Partition) {
	t.Helper()
	waitUntil(t, "the timers to be loaded", func() bool { return !p.TimersLoading() })
}

// holdTimerWalks keeps every partition of the node from reading its log for its
// timers, as a long log does, until the function it returns is called.
func holdTimerWalks(t *testing.T, pm *PartitionManager) (release func()) {
	t.Helper()
	pm.timerWalks <- struct{}{}
	held := true
	release = func() {
		if held {
			held = false
			<-pm.timerWalks
		}
	}
	t.Cleanup(release)
	return release
}

func (p *Partition) timersHeld() int64 {
	return p.Scheduler.GetTimingWheelDepth() + p.Scheduler.GetColdStoreCount()
}

func replicaWithLog(t *testing.T, events int) (*PartitionManager, *Partition) {
	t.Helper()
	pm := NewPartitionManager("node-1", replicatedTestConfig(t))
	t.Cleanup(func() { pm.Close() })
	p, err := pm.GetOrCreateInternalPartition(0, "orders")
	if err != nil {
		t.Fatal(err)
	}
	appendOrders(t, p, events)
	return pm, p
}

// A node that takes over a partition used to read the whole log for the timers
// before it took a publish. The longer the log, the longer the partition was
// down after its leader was lost.
func TestPromotionDoesNotWaitForTheTimers(t *testing.T) {
	pm, p := replicaWithLog(t, 5)
	release := holdTimerWalks(t, pm)
	inTime(t, "the promotion", func() error { return pm.PromoteToLeader(0, 2) })
	if !p.TimersLoading() || p.timersHeld() != 0 {
		t.Fatalf("the timers were loaded by the promotion: %d of them", p.timersHeld())
	}

	// It takes publishes, whose events are not read from the log again.
	inTime(t, "a publish", func() error {
		_, token, err := pm.AcquirePublish(0, "orders")
		if err != nil {
			return err
		}
		defer p.EndPublish(token)
		return p.Scheduler.ScheduleBatch(appendOrders(t, p, 2))
	})
	if got := p.timersHeld(); got != 2 {
		t.Fatalf("%d timers before the log was read, want the 2 of the events published since", got)
	}
	release()
	waitForTimers(t, p)
	if got := p.timersHeld(); got != 7 {
		t.Fatalf("%d timers, want 7: 5 events were in the log and 2 have been published", got)
	}
}

// An event can come due after the node took over and before the walk gets to it.
// It is delivered then, unless a subscription has read it from the log before.
func TestEventThatComesDueWhileTheTimersLoadIsDelivered(t *testing.T) {
	cfg := &types.Config{DataDir: t.TempDir(), PartitionCount: 1, TickMS: 10, WheelSize: 64, DedupTTLHours: 1, BloomCapacity: 1000}
	pm := NewPartitionManager("node", cfg)
	defer pm.Close()
	if err := pm.CreatePartition(0, "orders"); err != nil {
		t.Fatal(err)
	}
	p, err := pm.GetInternalPartition(0)
	if err != nil {
		t.Fatal(err)
	}
	due := time.Now().Add(300 * time.Millisecond)
	for i, at := range []time.Time{due.Add(-time.Hour), due, due} {
		if err := p.Wal.AppendEvent(&types.Event{MessageId: fmt.Sprint(i), Topic: "orders", Payload: []byte("p"), ScheduleTs: at.UnixMilli()}); err != nil {
			t.Fatal(err)
		}
	}
	release := holdTimerWalks(t, pm)
	if err := pm.StartPartition(0); err != nil {
		t.Fatal(err)
	}
	stream := &collectingStream{}
	sub := &delivery.Subscription{ID: "g:0:c1", ConsumerGroup: "g", Topic: "orders", Partition: &types.Partition{ID: 0}, MaxCredits: 100, Stream: stream}
	if err := p.Dispatcher.Subscribe(sub); err != nil {
		t.Fatal(err)
	}
	defer p.Dispatcher.Unsubscribe(sub.ID)
	time.Sleep(time.Until(due) + 50*time.Millisecond)
	read, err := p.Wal.ReadEvents(1, 1)
	if err != nil {
		t.Fatal(err)
	}
	if dispatched, _ := p.Dispatcher.RedriveGroup("g", read); dispatched != 1 {
		t.Fatalf("%d events handed over by the subscription, want 1", dispatched)
	}
	waitUntil(t, "the event the subscription read", func() bool { return len(stream.got()) == 1 })
	release()
	waitForTimers(t, p)
	waitUntil(t, "the event that came due", func() bool { return len(stream.got()) >= 2 })
	time.Sleep(100 * time.Millisecond)
	// Not offset 0: it was due before, and is left for the subscription too.
	if got := stream.got(); !slices.Equal(got, []int64{1, 2}) {
		t.Fatalf("delivered offsets %v, want 1 and 2 once each", got)
	}
}

// What a node still reads for its timers when it stops leading does not get
// into the schedule: it delivers nothing now, and the log can change.
func TestDemotionEndsTheLoadOfTheTimers(t *testing.T) {
	pm, p := replicaWithLog(t, 5)
	release := holdTimerWalks(t, pm)
	if err := pm.PromoteToLeader(0, 2); err != nil {
		t.Fatal(err)
	}
	if err := pm.DemoteFromLeader(0); err != nil {
		t.Fatal(err)
	}
	release()
	waitForTimers(t, p)
	if got := p.timersHeld(); got != 0 {
		t.Fatalf("%d timers on a node that does not lead", got)
	}

	// Leading again begins a new walk, which the one that is over leaves alone.
	release = holdTimerWalks(t, pm)
	for epoch := int64(3); epoch < 5; epoch++ {
		if err := pm.PromoteToLeader(0, epoch); err != nil {
			t.Fatal(err)
		}
		if epoch == 3 {
			if err := pm.DemoteFromLeader(0); err != nil {
				t.Fatal(err)
			}
		}
	}
	release()
	waitForTimers(t, p)
	if got := p.timersHeld(); got != 5 {
		t.Fatalf("%d timers after leading again, want 5", got)
	}
}

func TestStoppingDoesNotWaitForTheTimers(t *testing.T) {
	pm, _ := replicaWithLog(t, 5)
	holdTimerWalks(t, pm)
	if err := pm.PromoteToLeader(0, 2); err != nil {
		t.Fatal(err)
	}
	inTime(t, "the stop", pm.Close)
}

// Segments whose events are all due are not read, which is most of a long log.
func TestTimersAreReadOnlyFromSegmentsThatCanHoldAny(t *testing.T) {
	cfg := replicatedTestConfig(t)
	cfg.SegmentSizeBytes = 4 << 10
	pm := NewPartitionManager("node-1", cfg)
	defer pm.Close()
	p, err := pm.GetOrCreateInternalPartition(0, "orders")
	if err != nil {
		t.Fatal(err)
	}
	const events, later = 200, 77
	for i := range events {
		event := &types.Event{MessageId: fmt.Sprint(i), Topic: "orders", Payload: make([]byte, 200), ScheduleTs: time.Now().Add(-time.Minute).UnixMilli()}
		if i == later {
			event.ScheduleTs = time.Now().Add(time.Hour).UnixMilli()
		}
		if err := p.Wal.AppendEvent(event); err != nil {
			t.Fatal(err)
		}
	}
	walk, err := pm.beginTimerWalk(p)
	if err != nil {
		t.Fatal(err)
	}
	if err := pm.walkForTimers(p, walk); err != nil {
		t.Fatal(err)
	}
	if walk.scheduled != 1 || p.timersHeld() != 1 {
		t.Fatalf("%d events scheduled, %d timers; want the one that is not due", walk.scheduled, p.timersHeld())
	}
	if walk.read > events/4 {
		t.Fatalf("read %d of %d events for one that is not due", walk.read, events)
	}
}

// damageRecord makes a record in the middle of a partition's log unreadable and
// returns a function that mends it.
func damageRecord(t *testing.T, p *Partition) (mend func()) {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(p.Wal.GetDataDir(), "segments", "*.log"))
	if err != nil || len(files) != 1 {
		t.Fatalf("segments: %v %v", files, err)
	}
	if err := p.Wal.Flush(); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(files[0], os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.Close() })
	const at = 64 + 20 // in the first record: after the segment's header and the record's length
	was := make([]byte, 8)
	if _, err := f.ReadAt(was, at); err != nil {
		t.Fatal(err)
	}
	write := func(data []byte) {
		if _, err := f.WriteAt(data, at); err != nil {
			t.Fatal(err)
		}
	}
	write([]byte("damaged!"))
	return func() { write(was) }
}

// A leader that cannot read its log for the timers would not deliver what is in
// it. It makes way for a replica that can, and may lead again once it can.
func TestLeaderThatCannotLoadItsTimersStepsDown(t *testing.T) {
	pm, p := replicaWithLog(t, 5)
	pm.timerWalkPause = 10 * time.Millisecond
	if err := pm.PromoteToLeader(0, 2); err != nil {
		t.Fatal(err)
	}
	waitForTimers(t, p)
	if err := pm.DemoteFromLeader(0); err != nil {
		t.Fatal(err)
	}
	mend := damageRecord(t, p)
	if _, err := p.Wal.ReadEventsWithin(0, 4, 0); err == nil {
		t.Fatal("the damaged record reads")
	}
	if err := pm.PromoteToLeader(0, 3); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "the leader to step down", func() bool { return !p.IsLeader() })
	waitForTimers(t, p)
	wantOpens(t, pm, 10*time.Second) // it follows
	mend()
	if err := pm.PromoteToLeader(0, 4); err != nil {
		t.Fatal(err)
	}
	waitForTimers(t, p)
	if got := p.timersHeld(); got != 5 || !p.IsLeader() {
		t.Fatalf("%d timers, leading=%v; want 5 on the leader", got, p.IsLeader())
	}
}

// A read that fails once costs neither leadership nor timers.
func TestTimersAreReadAgainAfterAFailure(t *testing.T) {
	pm, p := replicaWithLog(t, 5)
	pm.timerWalkPause = 500 * time.Millisecond
	mend := damageRecord(t, p)
	walk, err := pm.beginTimerWalk(p)
	if err != nil {
		t.Fatal(err)
	}
	time.AfterFunc(100*time.Millisecond, mend)
	if err := pm.runTimerWalk(p, walk); err != nil {
		t.Fatal(err)
	}
	if got := p.timersHeld(); got != 5 {
		t.Fatalf("%d timers, want 5", got)
	}
}
