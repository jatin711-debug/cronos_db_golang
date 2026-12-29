package partition

import (
	"errors"
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

// inTime fails the test if do takes long enough to have waited for something
// the test holds up.
func inTime(t *testing.T, what string, do func() error) {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- do() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("%s waits for another partition", what)
	}
}

// useOpenPartition does what a node does all the time with the partitions it
// has open.
func useOpenPartition(t *testing.T, pm *PartitionManager, id int32) {
	t.Helper()
	inTime(t, "a publish", func() error {
		p, token, err := pm.AcquirePublish(id, "orders")
		if err != nil {
			return err
		}
		defer p.EndPublish(token)
		return p.Wal.AppendEvent(&types.Event{MessageId: "m", Topic: "orders", Payload: []byte("p"), ScheduleTs: 1})
	})
	inTime(t, "a position request", func() error {
		if !pm.LocalReplicaPosition(id).Found {
			return errors.New("not found")
		}
		return nil
	})
	inTime(t, "listing the partitions", func() error {
		pm.ListPartitions()
		return nil
	})
}

// Making a node the leader of a partition reads that partition's whole log.
// The other partitions of the node go on meanwhile, and can be opened and
// promoted themselves; whatever concerns that partition waits, and finds it led.
func TestPromotionDoesNotHoldUpOtherPartitions(t *testing.T) {
	pm := NewPartitionManager("node-1", replicatedTestConfig(t))
	defer pm.Close()
	for id := range int32(2) {
		if _, err := pm.GetOrCreateInternalPartition(id, "orders"); err != nil {
			t.Fatal(err)
		}
	}
	slow, err := pm.GetInternalPartition(1)
	if err != nil {
		t.Fatal(err)
	}

	slow.heldMu.Lock() // the walk through the log begins by taking it
	held := true
	defer func() {
		if held {
			slow.heldMu.Unlock()
		}
	}()
	promoted := make(chan error, 1)
	go func() { promoted <- pm.PromoteToLeader(1, 7) }()
	waitUntil(t, "the promotion to begin", func() bool { return slow.Epoch() == 7 })

	useOpenPartition(t, pm, 0)
	inTime(t, "a promotion", func() error { return pm.PromoteToLeader(0, 3) })
	inTime(t, "opening a partition", func() error {
		_, err := pm.GetOrCreateInternalPartition(2, "orders")
		return err
	})

	type outcome struct {
		what string
		err  error
	}
	waiting := make(chan outcome, 3)
	go func() {
		p, token, err := pm.AcquirePublish(1, "orders")
		if err == nil {
			if !p.IsLeader() {
				err = errors.New("the partition is not led yet")
			}
			p.EndPublish(token)
		}
		waiting <- outcome{"a publish to the partition", err}
	}()
	go func() {
		// A mutation of an event has looked the partition up before.
		token, err := pm.RegisterPublish(slow)
		if err == nil {
			if !slow.IsLeader() {
				err = errors.New("the partition is not led yet")
			}
			slow.EndPublish(token)
		}
		waiting <- outcome{"a mutation in the partition", err}
	}()
	go func() {
		var err error
		if !pm.LocalReplicaPosition(1).AcceptingWrites {
			err = errors.New("reported as not taking writes, which is to be final")
		}
		waiting <- outcome{"a position request for the partition", err}
	}()
	select {
	case got := <-waiting:
		t.Fatalf("%s did not wait for its promotion: %v", got.what, got.err)
	case err := <-promoted:
		t.Fatalf("the promotion did not read the log: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	slow.heldMu.Unlock()
	held = false
	if err := <-promoted; err != nil {
		t.Fatal(err)
	}
	for range cap(waiting) {
		if got := <-waiting; got.err != nil {
			t.Errorf("%s: %v", got.what, got.err)
		}
	}
}

// A demotion that comes while the partition is being promoted counts.
func TestDemotionDuringPromotionIsNotLost(t *testing.T) {
	pm := NewPartitionManager("node-1", replicatedTestConfig(t))
	defer pm.Close()
	p, err := pm.GetOrCreateInternalPartition(0, "orders")
	if err != nil {
		t.Fatal(err)
	}
	p.heldMu.Lock()
	promoted, demoted := make(chan error, 1), make(chan error, 1)
	go func() { promoted <- pm.PromoteToLeader(0, 1) }()
	waitUntil(t, "the promotion to begin", func() bool { return p.Epoch() == 1 })
	go func() { demoted <- pm.DemoteFromLeader(0) }()
	time.Sleep(50 * time.Millisecond) // the demotion is to come first, if it can
	p.heldMu.Unlock()
	if err := errors.Join(<-promoted, <-demoted); err != nil {
		t.Fatal(err)
	}
	if p.IsLeader() || p.ReplicationLeader() != nil {
		t.Fatal("the partition is led after it was demoted")
	}
}

// Opening a partition reads its log too. Those who ask for it meanwhile get
// the one that is being opened, and a node that shuts down closes it.
func TestOpeningDoesNotHoldUpOtherPartitions(t *testing.T) {
	cfg := unacceptedTestConfig(t)
	cfg.MaxIngestRatePerPartition, cfg.IngestRateBurstSize = 1000, 1000
	pm := NewPartitionManager("node-1", cfg)
	if _, err := pm.GetOrCreateInternalPartition(0, "orders"); err != nil {
		t.Fatal(err)
	}

	limits := &pm.backpressureMgr.mu
	limits.Lock() // a new partition gets its rate limiter last
	held := true
	defer func() {
		if held {
			limits.Unlock()
		}
	}()
	type result struct {
		partition *Partition
		err       error
	}
	opened := make(chan result, 2)
	for range 2 {
		go func() {
			p, err := pm.GetOrCreateInternalPartition(1, "orders")
			opened <- result{p, err}
		}()
	}
	waitUntil(t, "the partition to be created on disk", func() bool { return pm.partitionOnDisk(1) })
	useOpenPartition(t, pm, 0)
	closed := make(chan error, 1)
	go func() { closed <- pm.Close() }()
	select {
	case got := <-opened:
		t.Fatalf("opened without its rate limiter: %v", got.err)
	case err := <-closed:
		t.Fatalf("shut down while a partition was being opened: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	limits.Unlock()
	held = false

	first, second := <-opened, <-opened
	if err := errors.Join(first.err, second.err, <-closed); err != nil {
		t.Fatal(err)
	}
	if first.partition != second.partition {
		t.Fatal("the partition was opened twice")
	}
	if first.partition.holdStores() {
		first.partition.releaseStores()
		t.Fatal("the partition was left open by the shutdown")
	}
}

// Requests for a partition that cannot be opened do not each try it again
// after having waited for the attempt before theirs.
func TestFailedOpeningIsShared(t *testing.T) {
	pm := NewPartitionManager("node-1", unacceptedTestConfig(t))
	defer pm.Close()
	pm.mu.Lock()
	work := pm.settleLocked(0)
	pm.mu.Unlock()
	failed := make(chan error, 1)
	go func() {
		_, err := pm.GetOrCreateInternalPartition(0, "orders")
		failed <- err
	}()
	select {
	case err := <-failed:
		t.Fatalf("did not wait for the partition: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	work.err = errors.New("log is damaged")
	pm.settled(0, work)
	if err := <-failed; !errors.Is(err, work.err) {
		t.Fatalf("got %v, want the error of the opening that was waited for", err)
	}
	// The next request tries again.
	if _, err := pm.GetOrCreateInternalPartition(0, "orders"); err != nil {
		t.Fatal(err)
	}
}
