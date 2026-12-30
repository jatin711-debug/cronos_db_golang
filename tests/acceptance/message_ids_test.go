//go:build acceptance

package acceptance

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/client"
)

// A message ID is refused for as long as --dedup-ttl says. Its event leaves the
// log once it is finished, and the nodes that took the publish may all have been
// replaced since: here one after the other, each with an empty disk. A new node
// finds nothing of such events in the logs, and asks the others for their IDs.
func TestMessageIDsOutliveTheNodesThatRecordedThem(t *testing.T) {
	const (
		topic  = "once"
		events = 6000
		batch  = 200
	)
	c := newCluster(t)
	c.startAll()
	c.waitPlacement(c.nodes, "before the first event", readyTimeout)

	var delivered atomic.Int64 // of the events that are sent twice
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan error, 1)
	consumer, cfg := c.dial(), client.DefaultConsumerConfig(topic, "once-workers")
	cfg.ReconnectBackoff, cfg.MaxReconnectBackoff = 200*time.Millisecond, 2*time.Second
	go func() {
		done <- consumer.Subscribe(ctx, cfg, func(_ context.Context, d client.Delivery) error {
			for _, event := range append(d.Batch, d.Event) {
				if strings.HasPrefix(event.GetMessageId(), "event-") {
					delivered.Add(1)
				}
			}
			return nil
		})
	}()
	defer func() { stop(); <-done }()

	send := func(tag string) (published, duplicates int) {
		t.Helper()
		// With connections of its own, none of them to a node that is gone: an
		// event whose first request got no answer counts as published.
		producer, err := c.dial().NewProducer(client.DefaultProducerConfig())
		if err != nil {
			t.Fatal(err)
		}
		defer producer.Close()
		for from := 0; from < events; from += batch {
			messages := make([]client.Message, batch)
			for i := range messages {
				messages[i] = client.Message{MessageID: fmt.Sprintf("%s-%05d", tag, from+i), Topic: topic, Payload: make([]byte, 64), ScheduleTS: time.Now().UnixMilli()}
			}
			sendCtx, cancel := context.WithTimeout(context.Background(), time.Minute)
			result, err := producer.SendBatch(sendCtx, messages)
			cancel()
			if err != nil || result.ErrorCount != 0 {
				t.Fatalf("publish: %v, %+v", err, result)
			}
			published, duplicates = published+int(result.PublishedCount), duplicates+int(result.DuplicateCount)
		}
		return published, duplicates
	}
	if published, _ := send("event"); published != events {
		t.Fatalf("%d events published, want %d", published, events)
	}
	ends := make(map[int32]int64)
	for partition := range int32(partitionCount) {
		_, last, err := c.logBounds(c.nodes[0], partition)
		if err != nil || last < events/partitionCount/2 {
			t.Fatalf("the log of partition %d ends at offset %d: %v", partition, last, err)
		}
		ends[partition] = last
	}
	// More events behind them, so that theirs are in closed segments.
	send("later")

	step(t, "waiting for the events to leave the logs")
	c.waitFor("the events to be removed from every log", func() string {
		for _, n := range c.nodes {
			for partition, end := range ends {
				if first, _, err := c.logBounds(n, partition); err != nil || first <= end {
					return fmt.Sprintf("the log of partition %d on %s begins at offset %d, and the events end at %d (%v); %d delivered", partition, n.id, first, end, err, delivered.Load())
				}
			}
		}
		return ""
	})
	t.Logf("the events end at %v", ends)

	for _, n := range c.nodes {
		step(t, "replacing %s with an empty node", n.id)
		c.kill(n)
		c.wipe(n)
		c.start(n)
		c.waitReady(c.nodes...)
		c.waitPlacement(c.nodes, "after "+n.id+" was replaced", readyTimeout)
		c.waitFor(n.id+" to have the message IDs", func() string {
			missing, partitions := missingIDs(t, n)
			if partitions == partitionCount && len(missing) == 0 {
				return ""
			}
			return fmt.Sprintf("%d partitions report, and lack them: %v", partitions, missing)
		})
	}

	step(t, "publishing the events again")
	before := delivered.Load()
	if published, duplicates := send("event"); published != 0 || duplicates != events {
		t.Fatalf("%d of %d events were accepted a second time", published, events)
	}
	time.Sleep(2 * time.Second)
	if again := delivered.Load() - before; again != 0 {
		t.Fatalf("%d events were delivered a second time", again)
	}
}

// waitFor waits until problem returns nothing.
func (c *cluster) waitFor(what string, problem func() string) {
	c.t.Helper()
	for deadline := time.Now().Add(readyTimeout); ; time.Sleep(500 * time.Millisecond) {
		text := problem()
		if text == "" {
			return
		}
		if time.Now().After(deadline) {
			c.t.Fatalf("waited %s for %s: %s", readyTimeout, what, text)
		}
	}
}

// missingIDs returns the partitions of which a node says that it lacks message
// IDs, and how many it reports on.
func missingIDs(t *testing.T, n *node) (missing []string, partitions int) {
	t.Helper()
	resp, err := http.Get("http://" + n.httpAddr + "/metrics")
	if err != nil {
		t.Fatalf("metrics of %s: %v", n.id, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range strings.Split(string(raw), "\n") {
		if strings.HasPrefix(line, "cronos_dedup_missing_offsets{") {
			partitions++
			if !strings.HasSuffix(line, " 0") {
				missing = append(missing, line)
			}
		}
	}
	return missing, partitions
}
