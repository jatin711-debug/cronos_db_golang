//go:build acceptance

package acceptance

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/client"
)

// A leader loses its disk and is back at once, before the others have missed it,
// while many publishers go on: again and again, whichever node leads by then.
// Another node has to be elected in its place, and take the publishes that have
// waited for that, all at the same time and while the empty node is filled
// again.
//
// Three things used to go wrong in that moment. When the ring preferred another
// node to the one that was lost, the leadership was to be handed over by the
// empty node, which could not, and nobody was elected for thirty seconds. The
// first publishes of the new leader could wait for the empty node alone, for as
// long as that was being filled. And of the publishes that had waited, all but
// the first 64 on a partition were refused for want of a quorum.
func TestLeaderThatIsBackEmptyDoesNotHoldPublishesUp(t *testing.T) {
	const (
		rounds  = 3
		stored  = 24_000 // events of 4 KiB in the log, so that filling a node takes a while
		payload = 4096
		every   = 5 * time.Millisecond // between two publishes
		limit   = 15 * time.Second     // for a publish; electing takes about five
	)
	c := newCluster(t, "--segment-size=16777216", "--backup-interval=0")
	c.startAll()
	c.waitPlacement(c.nodes, "before the first event", readyTimeout)
	producer, err := c.dial().NewProducer(client.DefaultProducerConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	due := time.Now().Add(time.Hour).UnixMilli() // nobody consumes them
	body := make([]byte, payload)

	var (
		mu      sync.Mutex
		refused = map[string]int{}
	)
	// send publishes an event until it is accepted and returns how long it took.
	// It gives up after four times the limit.
	send := func(id string) time.Duration {
		message := client.Message{MessageID: id, Topic: "back-empty", Payload: body, ScheduleTS: due}
		start := time.Now()
		for {
			ctx, cancel := context.WithTimeout(context.Background(), 2*limit)
			_, err := producer.Send(ctx, message)
			cancel()
			took := time.Since(start)
			if err == nil || acceptedEarlier(err) || took > 4*limit {
				return took
			}
			if strings.Contains(err.Error(), "quorum not met") {
				mu.Lock()
				refused[err.Error()]++
				mu.Unlock()
			}
			time.Sleep(50 * time.Millisecond)
		}
	}

	step(t, "publishing %d events", stored)
	var next atomic.Int64
	var workers sync.WaitGroup
	for range 32 {
		workers.Go(func() {
			for i := next.Add(1); i <= stored; i = next.Add(1) {
				send(fmt.Sprintf("stored-%d", i))
			}
		})
	}
	workers.Wait()

	// Each publish by itself: one that waits holds up no other.
	var (
		published int
		slowest   time.Duration
		quit      = make(chan struct{})
		publisher sync.WaitGroup
		under     sync.WaitGroup
	)
	publisher.Go(func() {
		tick := time.NewTicker(every)
		defer tick.Stop()
		for i := 0; ; i++ {
			select {
			case <-quit:
				return
			case <-tick.C:
			}
			under.Go(func() {
				took := send(fmt.Sprintf("live-%d", i))
				mu.Lock()
				defer mu.Unlock()
				published++
				slowest = max(slowest, took)
			})
		}
	})
	observer := c.dial()
	for round := 1; round <= rounds; round++ {
		leader := c.leaderOf(observer, 0)
		step(t, "round %d: %s, which leads partition 0, loses its disk and is back", round, leader.id)
		c.kill(leader)
		c.wipe(leader)
		c.start(leader)
		c.waitPlacement(c.nodes, "after "+leader.id+" was filled again", 3*time.Minute)
		time.Sleep(2 * time.Second)
	}
	close(quit)
	publisher.Wait()
	under.Wait()

	t.Logf("%d publishes, the slowest took %s", published, slowest.Round(time.Millisecond))
	if slowest > limit {
		t.Errorf("a publish took %s, want at most %s", slowest.Round(time.Millisecond), limit)
	}
	total := 0
	example := ""
	for text, count := range refused {
		total, example = total+count, text
	}
	if total > 0 {
		t.Errorf("%d publishes were refused for want of a quorum with two nodes that hold the log, for example: %s", total, example)
	}
}
