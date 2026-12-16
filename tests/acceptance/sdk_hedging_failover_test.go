//go:build acceptance

package acceptance

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/client"
	"github.com/jatin711-debug/cronos_db_golang/pkg/utils"
)

// keyForPartition finds a deterministic message ID that hashes to targetPartition
// under the cluster's partition count.
func keyForPartition(prefix string, idx int, targetPartition int32) string {
	id := fmt.Sprintf("%s-%03d", prefix, idx)
	for suffix := 0; utils.HashToPartitionID(id, partitionCount) != targetPartition; suffix++ {
		id = fmt.Sprintf("%s-%03d-%d", prefix, idx, suffix)
	}
	return id
}

// TestProducerHedgingAndFailoverAcrossLeaderStepDown exercises hedged sync
// publishes across a healthy cluster, a stalled (frozen) partition leader,
// leader thaw/rejoin, and a hard crash (kill) of the subsequent leader. It
// verifies that every acknowledged message is durably stored exactly once on
// every surviving replica (zero duplicates from hedging/retries and zero loss).
func TestProducerHedgingAndFailoverAcrossLeaderStepDown(t *testing.T) {
	const (
		topic           = "sdk-hedging-failover"
		targetPartition = int32(0)
		perPhase        = 15
	)

	c := newCluster(t)
	c.startAll()
	c.waitPlacement(c.running(), "before producer hedging", readyTimeout)

	observer := c.dial()
	prodClient := c.dial()

	cfg := client.DefaultProducerConfig()
	cfg.Hedging = client.HedgingPolicy{
		Enabled:   true,
		Delay:     50 * time.Millisecond,
		MaxHedges: 2,
	}
	cfg.RetryPolicy.MaxAttempts = 6
	cfg.RetryPolicy.MinBackoff = 100 * time.Millisecond
	cfg.RetryPolicy.MaxBackoff = 1 * time.Second
	producer, err := prodClient.NewProducer(cfg)
	if err != nil {
		t.Fatalf("create hedged producer: %v", err)
	}
	defer func() { _ = producer.Close() }()

	accepted := make(map[string]bool)
	publishBatch := func(ctx context.Context, prefix string, count int) map[string]int {
		t.Helper()
		servedBy := make(map[string]int)
		due := time.Now().Add(10 * time.Minute)
		for i := 0; i < count; i++ {
			id := keyForPartition(prefix, i, targetPartition)
			res, err := sendWhileLeadershipSettles(ctx, t, producer.Send, client.Message{
				MessageID:  id,
				Topic:      topic,
				Payload:    []byte("payload-" + id),
				ScheduleAt: due,
			})
			if err != nil {
				if acceptedEarlier(err) {
					accepted[id] = true
					continue
				}
				t.Fatalf("publish %s (phase %s): %v", id, prefix, err)
			}
			if res.PartitionID != targetPartition {
				t.Fatalf("message %s routed to partition %d, want %d", id, res.PartitionID, targetPartition)
			}
			accepted[id] = true
			servedBy[res.NodeAddress]++
		}
		return servedBy
	}

	waitNewLeader := func(avoid *node, label string) *node {
		t.Helper()
		deadline := time.Now().Add(readyTimeout)
		for {
			leader := c.leaderOf(observer, targetPartition)
			if leader != avoid {
				return leader
			}
			if time.Now().After(deadline) {
				t.Fatalf("partition %d leader stayed %s after %s", targetPartition, avoid.id, label)
			}
			time.Sleep(250 * time.Millisecond)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	// Phase 1: healthy cluster with hedging enabled.
	initialLeader := c.leaderOf(observer, targetPartition)
	step(t, "phase 1: publishing %d hedged messages to healthy partition %d (leader %s)", perPhase, targetPartition, initialLeader.id)
	publishBatch(ctx, "healthy", perPhase)

	// Phase 2: freeze the current leader (simulating a GC pause / stall) and
	// verify hedged publishes fail over cleanly to the newly elected leader.
	step(t, "phase 2: freezing leader %s of partition %d", initialLeader.id, targetPartition)
	c.freeze(initialLeader)
	newLeader := waitNewLeader(initialLeader, "freezing "+initialLeader.id)
	step(t, "partition %d elected %s while %s is frozen", targetPartition, newLeader.id, initialLeader.id)
	servedWhileFrozen := publishBatch(ctx, "frozen", perPhase)
	if servedWhileFrozen[newLeader.grpcAddr] == 0 {
		t.Fatalf("expected phase 2 publishes to be served by new leader %s (%s), got %v",
			newLeader.id, newLeader.grpcAddr, servedWhileFrozen)
	}

	// Thaw the frozen node and let the cluster settle back to 3 healthy replicas.
	step(t, "thawing %s and waiting for cluster placement to recover", initialLeader.id)
	c.thaw(initialLeader)
	c.waitReady(c.nodes...)
	c.waitPlacement(c.running(), "after thawing "+initialLeader.id, readyTimeout)

	// Phase 3: hard-kill the current leader and verify hedged failover again.
	victim := c.leaderOf(observer, targetPartition)
	step(t, "phase 3: killing leader %s of partition %d", victim.id, targetPartition)
	c.kill(victim)
	survivorLeader := waitNewLeader(victim, "killing "+victim.id)
	step(t, "partition %d elected %s after %s was killed", targetPartition, survivorLeader.id, victim.id)
	servedAfterKill := publishBatch(ctx, "killed", perPhase)
	if servedAfterKill[survivorLeader.grpcAddr] == 0 {
		t.Fatalf("expected phase 3 publishes to be served by survivor leader %s (%s), got %v",
			survivorLeader.id, survivorLeader.grpcAddr, servedAfterKill)
	}

	// Verify every running replica holds every accepted event exactly once
	// (no hedging duplicates, no lost acknowledged publishes).
	wantCount := 3 * perPhase
	if len(accepted) != wantCount {
		t.Fatalf("accepted %d unique messages, want %d", len(accepted), wantCount)
	}

	deadline := time.Now().Add(45 * time.Second)
	for _, n := range c.running() {
		for {
			events, err := c.readLog(n, targetPartition)
			if err != nil {
				if time.Now().After(deadline) {
					t.Fatalf("readLog(%s, p%d): %v", n.id, targetPartition, err)
				}
				time.Sleep(300 * time.Millisecond)
				continue
			}
			counts := make(map[string]int, len(accepted))
			for _, ev := range events {
				if ev.GetTopic() != topic {
					continue
				}
				counts[ev.GetMessageId()]++
			}
			missing := 0
			for id := range accepted {
				if counts[id] > 1 {
					t.Fatalf("replica %s stored duplicate message %s (%d times) under hedging", n.id, id, counts[id])
				}
				if counts[id] == 0 {
					missing++
				}
			}
			if missing == 0 {
				t.Logf("replica %s verified: %d/%d unique messages with zero duplicates", n.id, len(accepted), wantCount)
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("replica %s still missing %d of %d accepted messages after catch-up", n.id, missing, wantCount)
			}
			time.Sleep(300 * time.Millisecond)
		}
	}

	// Confirm non-retriable validation errors are not masked by hedging.
	_, valErr := producer.Send(ctx, client.Message{
		MessageID:  "",
		Topic:      topic,
		Payload:    nil,
		ScheduleAt: time.Now().Add(time.Minute),
	})
	var clientErr *client.Error
	if !errors.As(valErr, &clientErr) || clientErr.Kind != client.ErrorKindValidation {
		t.Fatalf("expected ErrorKindValidation for empty payload, got %v", valErr)
	}
}
