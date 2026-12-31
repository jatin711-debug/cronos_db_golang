//go:build acceptance

package acceptance

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/client"
)

// TestDeadLettersAreRetriedAfterAFailover has a consumer fail its events until
// they are dead letters, takes the node that recorded them away, and has them
// delivered again by the partition's next leader, with cronos-admin as an
// operator would. Then it deletes the consumer group. Neither the dead letters
// that were dealt with nor the group come back when leadership moves once more.
func TestDeadLettersAreRetriedAfterAFailover(t *testing.T) {
	const count = 6
	d := newDeadLetterCluster(t)
	c := d.cluster

	step(t, "publishing %d events that their consumer fails", count)
	published := d.publish(count)
	stop := d.consume(func(string) error { return errors.New("this version cannot process it") })
	recorded := d.waitQueued("while the consumer fails", func(ids []string) bool { return len(ids) == count })
	stop()
	if out, err := d.admin("dead-letters", "show", "-p", d.partition(), recorded[0]); err != nil || !strings.Contains(out, `"payload": "payload of failing-`) {
		t.Fatalf("show: %v\n%s", err, out)
	}
	// The followers get their copies a moment later. Until they have them the
	// next leader delivers the events again instead of listing them, which
	// TestFailedEventsAreNotLostWhenTheirLeaderDiesAtOnce is about.
	d.waitCopied(count)

	first := c.leaderOf(d.client, d.partitionID)
	step(t, "killing %s, which leads partition %s", first.id, d.partition())
	c.kill(first)
	if ids := d.waitQueued("after the failover", func(ids []string) bool { return len(ids) > 0 }); !slices.Equal(ids, recorded) {
		t.Fatalf("the next leader has other dead letters: %v, not %v", ids, recorded)
	}

	step(t, "retrying them with a consumer that works")
	var mu sync.Mutex
	handled := make(map[string]int)
	stop = d.consume(func(id string) error {
		mu.Lock()
		defer mu.Unlock()
		handled[id]++
		return nil
	})
	if out, err := d.admin("dead-letters", "retry", "-p", d.partition(), recorded[0]); err != nil || !strings.Contains(out, "retrying: 1") {
		t.Fatalf("retry of one: %v\n%s", err, out)
	}
	d.waitQueued("after one was retried", func(ids []string) bool { return len(ids) == count-1 })
	if out, err := d.admin("dead-letters", "retry", "-p", d.partition(), "--all", "--group", d.group); err != nil || !strings.Contains(out, fmt.Sprintf("retrying: %d", count-1)) {
		t.Fatalf("retry of the others: %v\n%s", err, out)
	}
	d.waitQueued("after all were retried", func(ids []string) bool { return len(ids) == 0 })
	stop()
	for _, id := range published {
		if handled[id] == 0 {
			t.Errorf("%s was not delivered again", id)
		}
	}
	if len(handled) != count {
		t.Errorf("delivered: %v", handled)
	}

	// A consumer registers its group on every partition, and they have three
	// leaders or two. Any node gives all of them.
	if out, err := d.admin("consumer", "list"); err != nil || out != fmt.Sprintf("%s topic=%s partitions=[0 1 2 3]", d.group, d.topic) {
		t.Errorf("consumer list: %v\n%s", err, out)
	}
	out, err := d.admin("consumer", "lag", d.group)
	done := int64(-1)
	for _, line := range strings.Split(out, "\n") {
		var id int32
		var offset, lag int64
		if n, _ := fmt.Sscanf(strings.TrimSpace(line), "Partition %d -> Offset %d, lag %d", &id, &offset, &lag); n == 3 && id == d.partitionID {
			done = offset
		}
	}
	if err != nil || strings.Count(out, " -> Offset ") != partitionCount || done < count {
		t.Errorf("consumer lag: %v\n%s", err, out)
	}

	step(t, "%s comes back, and the group is deleted", first.id)
	c.start(first)
	c.waitReady(first)
	c.waitPlacement(c.running(), "after it came back", readyTimeout)
	deadline := time.Now().Add(readyTimeout)
	for {
		out, err := d.admin("consumer", "delete", d.group)
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("delete the group: %v\n%s", err, out)
		}
		time.Sleep(time.Second)
	}

	second := c.leaderOf(d.client, d.partitionID)
	step(t, "killing %s, which leads partition %s now", second.id, d.partition())
	c.kill(second)
	if third := c.leaderOf(d.client, d.partitionID); third == second {
		t.Fatal("the partition has no other leader")
	}
	d.waitQueued("after the second failover", func(ids []string) bool { return len(ids) == 0 })
	for _, n := range c.running() {
		cmd := exec.Command(d.tool, "admin", "consumer-groups", "list", "--server", n.grpcAddr)
		if out, err := cmd.CombinedOutput(); err != nil || strings.Contains(string(out), d.group) {
			t.Errorf("%s has the deleted group: %v\n%s", n.id, err, out)
		}
	}
}

// TestFailedEventsAreNotLostWhenTheirLeaderDiesAtOnce kills the leader as soon
// as it lists the dead letters, which is before or while its followers are
// sent them. Each event is then a dead letter of the next leader, or is
// delivered again: a follower hears that a group is done with an event only
// after it has the dead letter.
func TestFailedEventsAreNotLostWhenTheirLeaderDiesAtOnce(t *testing.T) {
	const count = 6
	d := newDeadLetterCluster(t)

	step(t, "publishing %d events that their consumer fails", count)
	published := d.publish(count)
	first := d.cluster.leaderOf(d.client, d.partitionID)
	stop := d.consume(func(string) error { return errors.New("this version cannot process it") })
	d.waitQueued("while the consumer fails", func(ids []string) bool { return len(ids) == count })
	step(t, "killing %s, which leads partition %s", first.id, d.partition())
	d.cluster.kill(first)
	stop()

	step(t, "consuming what the next leader delivers")
	var mu sync.Mutex
	handled := make(map[string]int)
	stop = d.consume(func(id string) error {
		mu.Lock()
		defer mu.Unlock()
		handled[id]++
		return nil
	})
	defer stop()
	deadline := time.Now().Add(readyTimeout)
	for {
		dead, err := d.deadLetters()
		var again, missing []string
		mu.Lock()
		for _, id := range published {
			if handled[id] > 0 {
				again = append(again, id)
			} else if !slices.ContainsFunc(dead, func(l deadLetter) bool { return l.messageID == id }) {
				missing = append(missing, id)
			}
		}
		mu.Unlock()
		if err == nil && len(missing) == 0 {
			t.Logf("the next leader has %d dead letters and delivered %d events again", len(dead), len(again))
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("neither dead letters nor delivered again: %v (dead letters: %v, %v)", missing, dead, err)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// deadLetterCluster is a cluster on which a consumer group fails events of one
// partition.
type deadLetterCluster struct {
	t            *testing.T
	cluster      *cluster
	client       *client.Client
	tool         string
	topic, group string
	partitionID  int32
}

type deadLetter struct{ id, messageID string }

func newDeadLetterCluster(t *testing.T) *deadLetterCluster {
	c := newCluster(t, "--max-retries=2", "--retry-backoff=100ms")
	// cronos_dead_letters is updated with the stats.
	c.env = []string{"CRONOS_STATS_PRINT_INTERVAL_MS=250"}
	d := &deadLetterCluster{t: t, cluster: c, tool: adminBinary(t), topic: "orders", group: "team:billing"}
	c.startAll()
	c.waitPlacement(c.running(), "before the first event", readyTimeout)
	d.client = c.dial()
	return d
}

func (d *deadLetterCluster) partition() string { return fmt.Sprint(d.partitionID) }

// publish sends count events to one partition and returns their message IDs.
func (d *deadLetterCluster) publish(count int) []string {
	d.t.Helper()
	producer, err := d.client.NewProducer(client.DefaultProducerConfig())
	if err != nil {
		d.t.Fatal(err)
	}
	var published []string
	for i := range count {
		id := fmt.Sprintf("failing-%d", i)
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		result, err := producer.Send(ctx, client.Message{MessageID: id, Topic: d.topic, PartitionKey: "one", Payload: []byte("payload of " + id), ScheduleTS: time.Now().UnixMilli()})
		cancel()
		if err != nil {
			d.t.Fatal(err)
		}
		published = append(published, id)
		d.partitionID = result.PartitionID
	}
	return published
}

// admin runs cronos-admin against any running node: it finds the leader.
func (d *deadLetterCluster) admin(args ...string) (string, error) {
	nodes := d.cluster.running()
	cmd := exec.Command(d.tool, append(args, "--server", nodes[len(nodes)-1].grpcAddr)...)
	out, err := cmd.CombinedOutput()
	return strings.TrimSpace(string(out)), err
}

// deadLetters returns those that the partition's leader lists.
func (d *deadLetterCluster) deadLetters() ([]deadLetter, error) {
	out, err := d.admin("dead-letters", "list", "-p", d.partition())
	if err != nil {
		return nil, fmt.Errorf("%v: %s", err, out)
	}
	var letters []deadLetter
	for _, line := range strings.Split(out, "\n") {
		if fields := strings.Fields(line); len(fields) > 5 && len(fields[0]) == 32 {
			if fields[2] != d.group {
				return nil, fmt.Errorf("a dead letter of another group: %s", line)
			}
			letters = append(letters, deadLetter{id: fields[0], messageID: fields[4]})
		}
	}
	return letters, nil
}

// waitQueued waits until the IDs of the partition's dead letters are what is
// wanted, and returns them.
func (d *deadLetterCluster) waitQueued(when string, want func(ids []string) bool) []string {
	d.t.Helper()
	deadline := time.Now().Add(readyTimeout)
	for {
		letters, err := d.deadLetters()
		var ids []string
		for _, l := range letters {
			ids = append(ids, l.id)
		}
		slices.Sort(ids)
		if err == nil && want(ids) {
			return ids
		}
		if time.Now().After(deadline) {
			d.t.Fatalf("%s: %d dead letters: %v, %v", when, len(ids), ids, err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// waitCopied waits until every node has count dead letters in its own copy of
// the partition.
func (d *deadLetterCluster) waitCopied(count int) {
	d.t.Helper()
	name := fmt.Sprintf("cronos_dead_letters{partition=%q}", d.partition())
	deadline := time.Now().Add(readyTimeout)
	for _, n := range d.cluster.running() {
		for {
			copied, err := d.cluster.gauge(n, name)
			if err == nil && int(copied) == count {
				break
			}
			if time.Now().After(deadline) {
				d.t.Fatalf("%s has %v of the %d dead letters: %v", n.id, copied, count, err)
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
}

// consume runs a consumer until the function it returns is called.
func (d *deadLetterCluster) consume(handle func(id string) error) (stop func()) {
	consumerClient := d.cluster.dial()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	cfg := client.DefaultConsumerConfig(d.topic, d.group)
	cfg.ReconnectBackoff, cfg.MaxReconnectBackoff = 200*time.Millisecond, time.Second
	go func() {
		done <- consumerClient.Subscribe(ctx, cfg, func(_ context.Context, delivery client.Delivery) error {
			events := delivery.Batch
			if delivery.Event != nil {
				events = events[:0:0]
				events = append(events, delivery.Event)
			}
			var err error
			for _, event := range events {
				err = errors.Join(err, handle(event.GetMessageId()))
			}
			return err
		})
	}()
	return func() {
		cancel()
		select {
		case <-done:
		case <-time.After(30 * time.Second):
			d.t.Error("the consumer did not stop")
		}
	}
}
