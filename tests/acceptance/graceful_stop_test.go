//go:build acceptance

package acceptance

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/client"
)

// gracefulExit is how long a node may take to stop when it is asked to. It is
// far below the time a stop took while it waited for its subscribers, and far
// above what one takes.
const gracefulExit = 20 * time.Second

// stop asks the node's process to end, as an init system, Docker or Kubernetes
// does, and waits until it has. It returns how long that took.
func (c *cluster) stop(n *node) time.Duration {
	c.t.Helper()
	n.mu.Lock()
	cmd, exited := n.cmd, n.exited
	n.mu.Unlock()
	c.note(n, "asked to stop")
	start := time.Now()
	if err := terminateProcess(cmd.Process); err != nil {
		c.t.Fatalf("ask %s to stop: %v", n.id, err)
	}
	select {
	case <-exited:
	case <-time.After(gracefulExit):
		c.t.Fatalf("%s was still running %s after it was asked to stop", n.id, gracefulExit)
	}
	took := time.Since(start)
	n.mu.Lock()
	n.cmd, n.exited = nil, nil
	n.mu.Unlock()
	c.note(n, "stopped")
	return took
}

// Every node of a cluster under load is restarted, one after another, as an
// upgrade or a change of configuration does. A node that is asked to stop
// hands over what it leads and sends its subscribers away before it ends, so
// a planned restart costs less than a crash: it used to cost four times as
// much, since the node went on leading until its subscribers had been waited
// for, and only then did the others begin to miss it.
func TestPlannedRestartHandsOverLeadership(t *testing.T) {
	if !canTerminate {
		t.Skip("a process cannot be asked to stop on this platform")
	}
	c := newCluster(t)
	c.startAll()
	observer := c.dial()
	w := startWorkload(t, c, "planned-restart", "planned-restart-workers", 3, 20, 2)
	accepted := func() int64 { return w.ledger.accepted.Load() }
	delivered := func() int64 { return w.ledger.delivered.Load() }
	w.waitProgress(accepted, 60, 60*time.Second, "publishes accepted by the healthy cluster")
	w.waitProgress(delivered, 60, 60*time.Second, "events delivered by the healthy cluster")

	for _, n := range c.nodes {
		c.waitReady(c.nodes...)
		var led []int32
		for partition := int32(0); partition < partitionCount; partition++ {
			if c.leaderOf(observer, partition) == n {
				led = append(led, partition)
			}
		}
		step(t, "asking %s to stop; it leads partitions %v", n.id, led)
		took := c.stop(n)
		if c.logged(n, "Stepped down: ") != 1 {
			t.Errorf("%s ended without having handed over what it led", n.id)
		}
		step(t, "%s stopped after %s", n.id, took.Round(time.Millisecond))
		for _, partition := range led {
			byPartition := func() int64 { return w.ledger.acceptedByPartition[partition].Load() }
			w.waitProgress(byPartition, 3, 60*time.Second, fmt.Sprintf("publishes accepted on partition %d without %s", partition, n.id))
		}
		c.start(n)
	}
	c.waitReady(c.nodes...)

	step(t, "restarts done; waiting for the remaining deliveries")
	w.stopPublishers()
	checkDelivery(t, w)
	w.stopConsumers()
	checkLogs(t, c, w.topic, w.ledger, false)
}

// A node that is restarted leaves its partitions to the others, and gets them
// back a moment after its return. Neither may keep publishes waiting: the
// cluster gives a node nothing to lead before it would hear of it, and a client
// goes back to a node it could not reach as soon as it can.
//
// With nodes that were away for three seconds, publishes used to wait up to
// eleven, most of it because the client stayed away from a node for ten seconds
// after it had last failed to connect. The rest was the cluster's: Raft tries
// to reach a node that was away again only after some time, up to ten seconds
// when it was away for long, and until then the node did not know that it led
// (TestHandoff_WaitsForTheTargetToHearOfTheClusterMetadata).
func TestPlannedRestartsDoNotKeepPublishesWaiting(t *testing.T) {
	if !canTerminate {
		t.Skip("a process cannot be asked to stop on this platform")
	}
	const (
		away  = 3 * time.Second
		limit = 5 * time.Second // about one is usual
	)
	c := newCluster(t)
	c.startAll()
	c.waitPlacement(c.nodes, "before the restarts", readyTimeout)
	producer, err := c.dial().NewProducer(client.DefaultProducerConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()

	var (
		mu       sync.Mutex
		slowest  time.Duration
		tooSlow  []string
		publish  sync.WaitGroup
		stop     = make(chan struct{})
		finished = make(chan int)
	)
	send := func(id string) {
		start := time.Now()
		for {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			_, err := producer.Send(ctx, client.Message{MessageID: id, Topic: "restarts", Payload: []byte(id), ScheduleTS: start.UnixMilli()})
			cancel()
			if err == nil || acceptedEarlier(err) {
				break
			}
			if time.Since(start) > time.Minute {
				t.Errorf("%s was not accepted within a minute: %v", id, err)
				return
			}
			time.Sleep(50 * time.Millisecond)
		}
		took := time.Since(start)
		mu.Lock()
		defer mu.Unlock()
		slowest = max(slowest, took)
		if took > limit {
			tooSlow = append(tooSlow, fmt.Sprintf("%s, sent %s, took %s", id, start.Format("15:04:05.000"), took.Round(time.Millisecond)))
		}
	}
	go func() {
		tick := time.NewTicker(10 * time.Millisecond)
		defer tick.Stop()
		for i := 0; ; i++ {
			select {
			case <-stop:
				publish.Wait()
				finished <- i
				return
			case <-tick.C:
				publish.Go(func() { send(fmt.Sprintf("event-%05d", i)) })
			}
		}
	}()

	for _, n := range c.nodes {
		step(t, "restarting %s, which is away for %s", n.id, away)
		c.stop(n)
		time.Sleep(away)
		c.start(n)
		c.waitReady(n)
		c.waitPlacement(c.nodes, "after the restart of "+n.id, readyTimeout)
	}
	time.Sleep(5 * time.Second) // the last of them gets its partitions back
	close(stop)
	count := <-finished
	t.Logf("%d events were published during the restarts; the slowest took %s", count, slowest.Round(time.Millisecond))
	if len(tooSlow) > 0 {
		t.Errorf("%d publishes took longer than %s:\n  %s", len(tooSlow), limit, sample(tooSlow, 10))
	}
}
