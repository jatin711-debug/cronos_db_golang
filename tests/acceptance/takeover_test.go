//go:build acceptance

package acceptance

import (
	"context"
	"fmt"
	"os"
	"regexp"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/client"
)

// A node that takes over a partition does not read the partition's log before
// it takes publishes. It used to read all of it, for the message IDs and for
// the events that are not due yet, and the longer the log the longer nobody
// could publish: seconds for each million events, and minutes from a slow disk.
//
// Nor does a node that is restarted and gets its partitions back.
//
// The log here is short enough for every run. CRONOS_TAKEOVER_EVENTS measures
// with a longer one, for example 5000000.
func TestTakeoverDoesNotReadTheLog(t *testing.T) {
	events := int(envNumber(t, "CRONOS_TAKEOVER_EVENTS", 100_000))
	const (
		topic   = "takeover"
		batch   = 500
		settled = 10 * time.Second // for the followers to hear what is committed, and record it
		limit   = 60 * time.Second // for a publish; a lost leader is noticed after several seconds
	)
	c := newCluster(t, "--segment-size=67108864", "--compaction-interval=10m", "--bloom-capacity=10000000", "--memory-limit=2147483648")
	c.startAll()
	c.waitPlacement(c.nodes, "before the first event", readyTimeout)
	observer := c.dial()
	producer, err := c.dial().NewProducer(client.DefaultProducerConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()

	// Nobody consumes them: a tenth is not due before the test is over.
	step(t, "publishing %d events", events)
	start := time.Now()
	var next atomic.Int64
	var failed atomic.Pointer[error]
	var workers sync.WaitGroup
	for range 16 {
		workers.Go(func() {
			for failed.Load() == nil {
				from := int(next.Add(batch) - batch)
				if from >= events {
					return
				}
				messages := make([]client.Message, min(batch, events-from))
				for i := range messages {
					due := start
					if (from+i)%10 == 0 {
						due = start.Add(time.Hour)
					}
					messages[i] = client.Message{MessageID: fmt.Sprintf("long-%09d", from+i), Topic: topic, Payload: make([]byte, 100), ScheduleTS: due.UnixMilli()}
				}
				ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
				_, err := producer.SendBatch(ctx, messages)
				cancel()
				if err != nil {
					failed.Store(&err)
				}
			}
		})
	}
	workers.Wait()
	if err := failed.Load(); err != nil {
		t.Fatalf("publish: %v", *err)
	}
	t.Logf("published in %s", time.Since(start).Round(time.Second))
	time.Sleep(settled)
	// What was read until now is not counted. A cluster that has just formed still
	// moves partitions to other leaders, and such a handoff may leave up to 50,000
	// entries to be read, or as many as are published while it takes place.
	logged := make(map[string]int64)
	for _, n := range c.nodes {
		info, err := os.Stat(n.logPath)
		if err != nil {
			t.Fatal(err)
		}
		logged[n.id] = info.Size()
	}

	// One key for each partition, to publish to all of them all the time.
	keys := make(map[int32]string)
	for i := 0; len(keys) < partitionCount; i++ {
		key := fmt.Sprintf("probe-%d", i)
		partition, err := observer.PartitionForKey(key)
		if err != nil {
			t.Fatal(err)
		}
		if keys[partition] == "" {
			keys[partition] = key
		}
	}
	// A node that has led since the log was empty is restarted. It leads its
	// partitions again before it is lost.
	lost := c.leaderOf(observer, 0)
	step(t, "restarting %s", lost.id)
	c.stop(lost)
	c.start(lost)
	c.waitPlacement(c.nodes, "after the restart of "+lost.id, readyTimeout)
	time.Sleep(settled)
	var led []int32
	for partition := range int32(partitionCount) {
		if c.leaderOf(observer, partition) == lost {
			led = append(led, partition)
		}
	}
	step(t, "killing %s, which leads partitions %v", lost.id, led)
	c.kill(lost)
	killed := time.Now()
	var probes sync.WaitGroup
	for _, partition := range led {
		probes.Go(func() {
			for i := 0; ; i++ {
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				_, err := producer.Send(ctx, client.Message{MessageID: fmt.Sprintf("probe-%d-%d", partition, i), Topic: topic, PartitionKey: keys[partition], Payload: []byte("p"), ScheduleTS: time.Now().UnixMilli()})
				cancel()
				took := time.Since(killed)
				if err == nil {
					t.Logf("partition %d takes publishes again after %s", partition, took.Round(10*time.Millisecond))
					return
				}
				if took > limit+time.Duration(events)*50*time.Microsecond {
					t.Errorf("partition %d takes no publish %s after its leader was lost: %v", partition, took.Round(time.Second), err)
					return
				}
				time.Sleep(20 * time.Millisecond)
			}
		})
	}
	probes.Wait()
	if t.Failed() {
		return
	}

	// The new leaders still load the timers, and the filter of message IDs.
	var took []time.Duration
	for i, begun := 0, time.Now(); time.Since(begun) < 3*time.Second; i++ {
		partition := led[i%len(led)]
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		sent := time.Now()
		_, err := producer.Send(ctx, client.Message{MessageID: fmt.Sprintf("after-%d", i), Topic: topic, PartitionKey: keys[partition], Payload: []byte("p"), ScheduleTS: sent.UnixMilli()})
		cancel()
		if err != nil {
			t.Fatalf("publish %d after the takeover: %v", i, err)
		}
		took = append(took, time.Since(sent))
	}
	slices.Sort(took)
	t.Logf("%d publishes, one after another, in the 3s after that: half within %s, 99%% within %s, slowest %s",
		len(took), took[len(took)/2].Round(10*time.Microsecond), took[len(took)*99/100].Round(10*time.Microsecond), took[len(took)-1].Round(10*time.Microsecond))

	// What was published is known to the new leaders. The answer is a refusal,
	// or the event as it was published, due at another time than this one.
	step(t, "publishing some of the events again")
	otherwise := start.Add(2 * time.Hour).UnixMilli()
	again := make([]client.Message, 0, 200)
	for i := 0; i < events; i += max(1, events/200) {
		again = append(again, client.Message{MessageID: fmt.Sprintf("long-%09d", i), Topic: topic, Payload: make([]byte, 100), ScheduleTS: otherwise})
	}
	for _, message := range again {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		result, err := producer.Send(ctx, message)
		cancel()
		switch {
		case err != nil && !acceptedEarlier(err):
			t.Fatalf("publishing %s again: %v", message.MessageID, err)
		case err == nil && result.Offset >= 0 && result.ScheduleTS == otherwise:
			// Without an offset, the refusal was taken for the answer to an
			// earlier request of this call, which the lost node did not get.
			t.Fatalf("%s was published before the takeover, and is in the log a second time: %+v", message.MessageID, result)
		}
	}

	// The promotions say in the log how many entries they had to look at.
	reseeded := regexp.MustCompile(`re-seeded (\d+) message IDs`)
	read := 0
	for _, n := range c.nodes {
		data, err := os.ReadFile(n.logPath)
		if err != nil {
			t.Fatal(err)
		}
		for _, match := range reseeded.FindAllSubmatch(data[logged[n.id]:], -1) {
			count, _ := strconv.Atoi(string(match[1]))
			read += count
		}
	}
	t.Logf("%d of %d message IDs were read from the logs by promotions", read, events)
	if read > events/10 {
		t.Errorf("promotions read %d of %d message IDs from the log; the followers should have recorded them", read, events)
	}
}
