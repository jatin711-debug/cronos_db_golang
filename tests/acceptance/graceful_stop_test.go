//go:build acceptance

package acceptance

import (
	"fmt"
	"testing"
	"time"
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
