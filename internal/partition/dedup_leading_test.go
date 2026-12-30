package partition

import (
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/internal/dedup"
)

func recordedThrough(t *testing.T, p *Partition) int64 {
	t.Helper()
	p.dedupProgress.mu.Lock()
	defer p.dedupProgress.mu.Unlock()
	if p.dedupProgress.reached == nil {
		t.Fatal("the partition does not know which message IDs are recorded")
	}
	if next := p.dedupNext.Load(); next != p.dedupProgress.reached.Offset+1 {
		t.Fatalf("it reports %d as the next offset to record, and has recorded those through %d", next, p.dedupProgress.reached.Offset)
	}
	return p.dedupProgress.reached.Offset
}

// lookAgain is what the partition does by itself every two seconds.
func lookAgain(t *testing.T, p *Partition) {
	t.Helper()
	for range 3 {
		if err := p.recordedWhileLeading(); err != nil {
			t.Fatal(err)
		}
	}
}

// An entry counts as recorded only once every publish that may have appended it
// or an earlier one has ended, in whatever order they do.
func TestLeaderKnowsWhichMessageIDsAreRecorded(t *testing.T) {
	p := startedPartition(t, feedManager(t, unacceptedTestConfig(t), nil), 0)
	if got := recordedThrough(t, p); got != -1 {
		t.Fatalf("recorded through %d in an empty log", got)
	}
	publish(t, p, 2)
	lookAgain(t, p)
	if got := recordedThrough(t, p); got != 1 {
		t.Fatalf("recorded through %d after a publish of offsets 0 and 1", got)
	}

	open := p.BeginPublish()
	end := sync.OnceFunc(func() { p.EndPublish(open) })
	defer end()           // the partition does not close before it
	appendOrders(t, p, 2) // offsets 2 and 3
	publish(t, p, 2)
	lookAgain(t, p)
	publish(t, p, 1) // begins after the partition has begun to wait
	lookAgain(t, p)
	if got := recordedThrough(t, p); got != 1 {
		t.Fatalf("recorded through %d while the publish of offset 2 has not ended", got)
	}

	// The partition gives up what it waits for when its log is cut. The publish
	// from before is not forgotten.
	p.dedupProgress.mu.Lock()
	p.dedupProgress.mark = nil
	p.dedupProgress.mu.Unlock()
	lookAgain(t, p)
	publish(t, p, 1) // offset 7
	lookAgain(t, p)
	if got := recordedThrough(t, p); got != 1 {
		t.Fatalf("recorded through %d while the publish of offset 2 still has not ended", got)
	}
	end()
	lookAgain(t, p)
	if got := recordedThrough(t, p); got != 7 {
		t.Fatalf("recorded through %d once all have ended, want 7", got)
	}

	// A publish that could not record its IDs leaves them to the next recovery.
	token := p.BeginPublish()
	appendOrders(t, p, 1)
	p.NoteUnrecordedIDs()
	p.EndPublish(token)
	publish(t, p, 1)
	lookAgain(t, p)
	if got := recordedThrough(t, p); got != 7 {
		t.Fatalf("recorded through %d although the ID of offset 8 is not", got)
	}
}

// The same with publishes that overlap all the time.
func TestLeaderKnowsWhichMessageIDsAreRecordedUnderLoad(t *testing.T) {
	p := startedPartition(t, feedManager(t, unacceptedTestConfig(t), nil), 0)
	const limit = 100_000
	recorded := make([]atomic.Bool, limit)
	stop := make(chan struct{})
	var publishers sync.WaitGroup
	for range 8 {
		publishers.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				token := p.BeginPublish()
				if p.Wal.GetNextOffset() > limit-1000 {
					p.EndPublish(token)
					return
				}
				events := appendOrders(t, p, 1+rand.IntN(5))
				time.Sleep(time.Duration(rand.IntN(300)) * time.Microsecond)
				for _, event := range events {
					recorded[event.Offset].Store(true)
				}
				p.EndPublish(token)
			}
		})
	}
	checked := int64(0)
	const span = time.Second
	for begun := time.Now(); time.Since(begun) < span; time.Sleep(100 * time.Microsecond) {
		if err := p.recordedWhileLeading(); err != nil {
			t.Error(err)
			break
		}
		through := recordedThrough(t, p)
		for ; checked <= through; checked++ {
			if !recorded[checked].Load() {
				t.Errorf("offset %d counts as recorded, and is not", checked)
			}
		}
		// In the first half it gives up now and then, as after a change of
		// leader, while publishes from before are still under way.
		if time.Since(begun) < span/2 && rand.IntN(20) == 0 {
			p.dedupProgress.mu.Lock()
			p.dedupProgress.mark = nil
			p.dedupProgress.mu.Unlock()
		}
	}
	close(stop)
	publishers.Wait()
	if checked == 0 {
		t.Fatal("no offset was found to be recorded while publishes went on")
	}
	lookAgain(t, p)
	if got, last := recordedThrough(t, p), p.Wal.GetLastOffset(); got != last {
		t.Fatalf("recorded through %d in the end, want %d", got, last)
	}
}

// A partition that is opened again reads on from there, not from where it was
// opened the last time.
func TestStartDoesNotReadTheMessageIDsAgain(t *testing.T) {
	cfg := unacceptedTestConfig(t)
	pm := NewPartitionManager("node-1", cfg)
	p := startedPartition(t, pm, 0)
	token := p.BeginPublish()
	events := appendOrders(t, p, 20)
	for _, event := range events {
		if err := p.DedupStore.Put(dedup.EventKey(event), event.Offset, event.CreatedTs); err != nil {
			t.Fatal(err)
		}
	}
	p.EndPublish(token)
	if err := pm.Close(); err != nil {
		t.Fatal(err)
	}

	pm = NewPartitionManager("node-1", cfg)
	defer pm.Close()
	if err := pm.CreatePartition(0, "orders"); err != nil {
		t.Fatal(err)
	}
	p, err := pm.GetInternalPartition(0)
	if err != nil {
		t.Fatal(err)
	}
	if point, err := p.DedupStore.LoadRecoveryPoint(); err != nil || point == nil || point.Offset != 19 {
		t.Fatalf("recovery point %+v (%v), want offset 19", point, err)
	}
	wantOutcome(t, p, events[0].MessageId, dedup.Accepted, true)
	wantOutcome(t, p, events[19].MessageId, dedup.Accepted, true)
}
