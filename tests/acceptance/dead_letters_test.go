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
	const topic, group, count = "orders", "team:billing", 6
	c := newCluster(t, "--max-retries=2", "--retry-backoff=100ms")
	tool := adminBinary(t)
	c.startAll()
	c.waitPlacement(c.running(), "before the first event", readyTimeout)
	cl := c.dial()

	var partition string
	// admin runs cronos-admin against any running node: it finds the leader.
	admin := func(args ...string) (string, error) {
		nodes := c.running()
		cmd := exec.Command(tool, append(args, "--server", nodes[len(nodes)-1].grpcAddr)...)
		out, err := cmd.CombinedOutput()
		return strings.TrimSpace(string(out)), err
	}
	// queued returns the IDs of the partition's dead letters.
	queued := func() ([]string, error) {
		out, err := admin("dead-letters", "list", "-p", partition)
		if err != nil {
			return nil, fmt.Errorf("%v: %s", err, out)
		}
		var ids []string
		for _, line := range strings.Split(out, "\n") {
			if fields := strings.Fields(line); len(fields) > 5 && len(fields[0]) == 32 {
				if fields[2] != group {
					return nil, fmt.Errorf("a dead letter of another group: %s", line)
				}
				ids = append(ids, fields[0])
			}
		}
		slices.Sort(ids)
		return ids, nil
	}
	waitQueued := func(when string, want func(ids []string) bool) []string {
		t.Helper()
		deadline := time.Now().Add(readyTimeout)
		for {
			ids, err := queued()
			if err == nil && want(ids) {
				return ids
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s: %d dead letters: %v, %v", when, len(ids), ids, err)
			}
			time.Sleep(500 * time.Millisecond)
		}
	}
	// consume runs a consumer until the function it returns is called.
	consume := func(handle func(id string) error) (stop func()) {
		consumerClient := c.dial()
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		cfg := client.DefaultConsumerConfig(topic, group)
		cfg.ReconnectBackoff, cfg.MaxReconnectBackoff = 200*time.Millisecond, time.Second
		go func() {
			done <- consumerClient.Subscribe(ctx, cfg, func(_ context.Context, d client.Delivery) error {
				events := d.Batch
				if d.Event != nil {
					events = events[:0:0]
					events = append(events, d.Event)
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
				t.Error("the consumer did not stop")
			}
		}
	}

	step(t, "publishing %d events that their consumer fails", count)
	producer, err := cl.NewProducer(client.DefaultProducerConfig())
	if err != nil {
		t.Fatal(err)
	}
	var published []string
	var partitionID int32
	for i := range count {
		id := fmt.Sprintf("failing-%d", i)
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		result, err := producer.Send(ctx, client.Message{MessageID: id, Topic: topic, PartitionKey: "one", Payload: []byte("payload of " + id), ScheduleTS: time.Now().UnixMilli()})
		cancel()
		if err != nil {
			t.Fatal(err)
		}
		published = append(published, id)
		partitionID = result.PartitionID
	}
	partition = fmt.Sprint(partitionID)
	stop := consume(func(string) error { return errors.New("this version cannot process it") })
	recorded := waitQueued("while the consumer fails", func(ids []string) bool { return len(ids) == count })
	stop()
	if out, err := admin("dead-letters", "show", "-p", partition, recorded[0]); err != nil || !strings.Contains(out, `"payload": "payload of failing-`) {
		t.Fatalf("show: %v\n%s", err, out)
	}

	first := c.leaderOf(cl, partitionID)
	step(t, "killing %s, which leads partition %s", first.id, partition)
	c.kill(first)
	if ids := waitQueued("after the failover", func(ids []string) bool { return len(ids) > 0 }); !slices.Equal(ids, recorded) {
		t.Fatalf("the next leader has other dead letters: %v, not %v", ids, recorded)
	}

	step(t, "retrying them with a consumer that works")
	var mu sync.Mutex
	handled := make(map[string]int)
	stop = consume(func(id string) error {
		mu.Lock()
		defer mu.Unlock()
		handled[id]++
		return nil
	})
	if out, err := admin("dead-letters", "retry", "-p", partition, recorded[0]); err != nil || !strings.Contains(out, "retrying: 1") {
		t.Fatalf("retry of one: %v\n%s", err, out)
	}
	waitQueued("after one was retried", func(ids []string) bool { return len(ids) == count-1 })
	if out, err := admin("dead-letters", "retry", "-p", partition, "--all", "--group", group); err != nil || !strings.Contains(out, fmt.Sprintf("retrying: %d", count-1)) {
		t.Fatalf("retry of the others: %v\n%s", err, out)
	}
	waitQueued("after all were retried", func(ids []string) bool { return len(ids) == 0 })
	stop()
	for _, id := range published {
		if handled[id] == 0 {
			t.Errorf("%s was not delivered again", id)
		}
	}
	if len(handled) != count {
		t.Errorf("delivered: %v", handled)
	}

	step(t, "%s comes back, and the group is deleted", first.id)
	c.start(first)
	c.waitReady(first)
	c.waitPlacement(c.running(), "after it came back", readyTimeout)
	deadline := time.Now().Add(readyTimeout)
	for {
		out, err := admin("consumer", "delete", group)
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("delete the group: %v\n%s", err, out)
		}
		time.Sleep(time.Second)
	}

	second := c.leaderOf(cl, partitionID)
	step(t, "killing %s, which leads partition %s now", second.id, partition)
	c.kill(second)
	if third := c.leaderOf(cl, partitionID); third == second {
		t.Fatal("the partition has no other leader")
	}
	waitQueued("after the second failover", func(ids []string) bool { return len(ids) == 0 })
	for _, n := range c.running() {
		cmd := exec.Command(tool, "admin", "consumer-groups", "list", "--server", n.grpcAddr)
		if out, err := cmd.CombinedOutput(); err != nil || strings.Contains(string(out), group) {
			t.Errorf("%s has the deleted group: %v\n%s", n.id, err, out)
		}
	}
}
