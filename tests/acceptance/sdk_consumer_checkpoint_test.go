//go:build acceptance

package acceptance

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/client"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

// TestConsumerReconnectCheckpointResumeAndSyncManualAckAcrossLeaderStepDown
// exercises the full Go SDK consumer durability path end-to-end against a real
// 3-node cluster:
//  1. Pinned-partition subscription with AckModeManual + CommitStrategySync +
//     MemoryCheckpointStore (ResumeCheckpoint: true).
//  2. Explicit AckFailure on first delivery of a message -> server redelivery
//     with Attempt >= 2 -> explicit AckSuccess.
//  3. Killing the partition leader mid-stream -> consumer detects stream loss,
//     fires OnRevoked/OnReconnect, reconnects to the new leader, and delivers
//     and sync-acks Batch B while advancing the local checkpoint store.
//  4. Stopping Consumer #1 and starting Consumer #2 with the same checkpoint
//     store -> Consumer #2 resumes from the saved completion floor and receives
//     Batch C with zero redeliveries of Batch A or Batch B.
func TestConsumerReconnectCheckpointResumeAndSyncManualAckAcrossLeaderStepDown(t *testing.T) {
	const (
		topic           = "sdk-consumer-checkpoint"
		group           = "sdk-consumer-checkpoint-group"
		targetPartition = int32(0)
		batchSize       = 10
	)

	c := newCluster(t)
	c.startAll()
	c.waitPlacement(c.running(), "before consumer checkpoint test", readyTimeout)

	observer := c.dial()
	prodClient := c.dial()
	producer, err := prodClient.NewProducer(client.DefaultProducerConfig())
	if err != nil {
		t.Fatalf("create producer: %v", err)
	}
	defer func() { _ = producer.Close() }()

	cpStore := client.NewMemoryCheckpointStore()

	publishBatch := func(ctx context.Context, prefix string, count int) (ids []string, maxOffset int64) {
		t.Helper()
		maxOffset = -1
		due := time.Now().Add(200 * time.Millisecond)
		for i := 0; i < count; i++ {
			id := keyForPartition(prefix, i, targetPartition)
			res, err := sendWhileLeadershipSettles(ctx, t, producer.Send, client.Message{
				MessageID:  id,
				Topic:      topic,
				Payload:    []byte("body-" + id),
				ScheduleAt: due,
			})
			if err != nil {
				t.Fatalf("publish %s: %v", id, err)
			}
			if res.PartitionID != targetPartition {
				t.Fatalf("message %s routed to partition %d, want %d", id, res.PartitionID, targetPartition)
			}
			ids = append(ids, id)
			if res.Offset > maxOffset {
				maxOffset = res.Offset
			}
		}
		return ids, maxOffset
	}

	extractEvents := func(d client.Delivery) []*types.Event {
		if len(d.Batch) > 0 {
			return d.Batch
		}
		if d.Event != nil {
			return []*types.Event{d.Event}
		}
		return nil
	}

	// Consumer #1 state.
	var (
		c1Mu           sync.Mutex
		c1Acked        = make(map[string]int)
		c1NackedTarget atomic.Bool
		c1Redelivered  atomic.Bool
		c1Assigned     atomic.Int32
		c1Revoked      atomic.Int32
		c1Reconnects   atomic.Int32
		nackTargetID   = keyForPartition("batchA", 0, targetPartition)
	)

	c1Ctx, c1Cancel := context.WithCancel(context.Background())
	c1Done := make(chan error, 1)
	c1Client := c.dial()

	c1Cfg := client.DefaultConsumerConfig(topic, group)
	c1Cfg.PartitionID = targetPartition
	c1Cfg.AckMode = client.AckModeManual
	c1Cfg.CommitStrategy = client.CommitStrategySync
	c1Cfg.CheckpointStore = cpStore
	c1Cfg.ResumeCheckpoint = true
	c1Cfg.WorkerConcurrency = 1
	c1Cfg.ReconnectBackoff = 200 * time.Millisecond
	c1Cfg.MaxReconnectBackoff = 1 * time.Second
	c1Cfg.OnAssigned = func(_ context.Context, _ client.Assignment) {
		c1Assigned.Add(1)
	}
	c1Cfg.OnRevoked = func(_ context.Context, _ client.Assignment) {
		c1Revoked.Add(1)
	}
	c1Cfg.OnReconnect = func(_ context.Context, _ int, _ error) {
		c1Reconnects.Add(1)
	}

	go func() {
		c1Done <- c1Client.Subscribe(c1Ctx, c1Cfg, func(ctx context.Context, d client.Delivery) error {
			evs := extractEvents(d)
			hasTarget := false
			for _, ev := range evs {
				if ev.GetMessageId() == nackTargetID {
					hasTarget = true
					break
				}
			}
			// Inject one explicit failure on the first attempt of nackTargetID.
			if hasTarget && d.Attempt == 1 && c1NackedTarget.CompareAndSwap(false, true) {
				if err := d.AckFailure(ctx, errors.New("injected-transient-failure")); err != nil {
					t.Logf("AckFailure for %s returned transient err: %v", nackTargetID, err)
					return err
				}
				return nil
			}
			if hasTarget && d.Attempt >= 2 {
				c1Redelivered.Store(true)
			}
			if err := d.AckSuccess(ctx); err != nil {
				// Expected if the leader died while this ack was in flight.
				t.Logf("AckSuccess returned transient err (delivery=%s): %v", d.DeliveryID, err)
				return err
			}
			c1Mu.Lock()
			for _, ev := range evs {
				c1Acked[ev.GetMessageId()]++
			}
			c1Mu.Unlock()
			return nil
		})
	}()

	waitAssigned := func(counter *atomic.Int32, min int32, label string) {
		t.Helper()
		deadline := time.Now().Add(30 * time.Second)
		for counter.Load() < min {
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for %s (got %d, want >= %d)", label, counter.Load(), min)
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
	waitAcked := func(mu *sync.Mutex, acked map[string]int, prefix string, want int) {
		t.Helper()
		deadline := time.Now().Add(60 * time.Second)
		for {
			mu.Lock()
			got := 0
			for id := range acked {
				if strings.HasPrefix(id, prefix) {
					got++
				}
			}
			mu.Unlock()
			if got >= want {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for %d %q acks (got %d)", want, prefix, got)
			}
			time.Sleep(150 * time.Millisecond)
		}
	}
	waitCheckpoint := func(minOffset int64, label string) int64 {
		t.Helper()
		deadline := time.Now().Add(30 * time.Second)
		for {
			cp, err := cpStore.LoadOffset(context.Background(), group, topic, targetPartition)
			if err != nil {
				t.Fatalf("LoadOffset: %v", err)
			}
			if cp >= minOffset {
				return cp
			}
			if time.Now().After(deadline) {
				t.Fatalf("checkpoint did not reach >= %d for %s (got %d)", minOffset, label, cp)
			}
			time.Sleep(150 * time.Millisecond)
		}
	}

	pubCtx, pubCancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer pubCancel()

	// Wait for Consumer #1 to connect before publishing Batch A.
	waitAssigned(&c1Assigned, 1, "Consumer #1 initial assignment")

	step(t, "phase 1: publishing Batch A (%d events) and exercising manual AckFailure -> retry -> AckSuccess", batchSize)
	_, maxOffsetA := publishBatch(pubCtx, "batchA", batchSize)
	waitAcked(&c1Mu, c1Acked, "batchA-", batchSize)
	if !c1NackedTarget.Load() || !c1Redelivered.Load() {
		t.Fatalf("expected %s to be nacked once and redelivered with Attempt>=2 (nacked=%v, redelivered=%v)",
			nackTargetID, c1NackedTarget.Load(), c1Redelivered.Load())
	}
	cpAfterA := waitCheckpoint(maxOffsetA+1, "Batch A completion floor")
	t.Logf("Batch A complete: maxOffset=%d, saved checkpoint=%d", maxOffsetA, cpAfterA)

	// Phase 2: kill the partition leader mid-stream and verify Consumer #1
	// revokes, reconnects to the new leader, and completes Batch B.
	oldLeader := c.leaderOf(observer, targetPartition)
	step(t, "phase 2: killing leader %s of partition %d while Consumer #1 is connected", oldLeader.id, targetPartition)
	c.kill(oldLeader)

	deadline := time.Now().Add(readyTimeout)
	for {
		if newLeader := c.leaderOf(observer, targetPartition); newLeader != oldLeader {
			step(t, "partition %d elected new leader %s", targetPartition, newLeader.id)
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("partition %d did not elect a new leader after killing %s", targetPartition, oldLeader.id)
		}
		time.Sleep(250 * time.Millisecond)
	}

	_, maxOffsetB := publishBatch(pubCtx, "batchB", batchSize)
	waitAcked(&c1Mu, c1Acked, "batchB-", batchSize)
	// After leader failover, the new leader writes a term-start internal record
	// (no topic) at the boundary between Batch A and Batch B. The group's
	// completion floor pauses at that internal record until a periodic redelivery
	// sweep passes it (PassOtherEntries), while Batch B completions are recorded
	// in the per-event completion bitmap. Verify the saved checkpoint never
	// regressed below Batch A's floor.
	cpAfterB := waitCheckpoint(cpAfterA, "Batch B monotonic checkpoint")
	t.Logf("Batch B complete: maxOffset=%d, saved checkpoint=%d, assigned=%d, revoked=%d, reconnects=%d",
		maxOffsetB, cpAfterB, c1Assigned.Load(), c1Revoked.Load(), c1Reconnects.Load())

	if c1Revoked.Load() < 1 {
		t.Fatalf("expected Consumer #1 OnRevoked >= 1 after leader kill, got %d", c1Revoked.Load())
	}
	if c1Reconnects.Load() < 1 {
		t.Fatalf("expected Consumer #1 OnReconnect >= 1 after leader kill, got %d", c1Reconnects.Load())
	}
	if c1Assigned.Load() < 2 {
		t.Fatalf("expected Consumer #1 OnAssigned >= 2 (initial + reconnect), got %d", c1Assigned.Load())
	}

	// Phase 3: cleanly stop Consumer #1, start Consumer #2 with the same
	// MemoryCheckpointStore, and verify Batch C is delivered with zero A/B redeliveries.
	step(t, "phase 3: stopping Consumer #1 and starting Consumer #2 from checkpoint %d", cpAfterB)
	c1Cancel()
	select {
	case <-c1Done:
	case <-time.After(30 * time.Second):
		t.Fatal("Consumer #1 did not stop within 30s")
	}

	var (
		c2Mu       sync.Mutex
		c2Acked    = make(map[string]int)
		c2StaleIDs []string
		c2Assigned atomic.Int32
	)
	c2Ctx, c2Cancel := context.WithCancel(context.Background())
	defer c2Cancel()
	c2Done := make(chan error, 1)
	c2Client := c.dial()

	c2Cfg := client.DefaultConsumerConfig(topic, group)
	c2Cfg.PartitionID = targetPartition
	c2Cfg.AckMode = client.AckModeManual
	c2Cfg.CommitStrategy = client.CommitStrategySync
	c2Cfg.CheckpointStore = cpStore
	c2Cfg.ResumeCheckpoint = true
	c2Cfg.WorkerConcurrency = 1
	c2Cfg.ReconnectBackoff = 200 * time.Millisecond
	c2Cfg.MaxReconnectBackoff = 1 * time.Second
	c2Cfg.OnAssigned = func(_ context.Context, _ client.Assignment) {
		c2Assigned.Add(1)
	}

	go func() {
		c2Done <- c2Client.Subscribe(c2Ctx, c2Cfg, func(ctx context.Context, d client.Delivery) error {
			evs := extractEvents(d)
			if err := d.AckSuccess(ctx); err != nil {
				return err
			}
			c2Mu.Lock()
			for _, ev := range evs {
				id := ev.GetMessageId()
				c2Acked[id]++
				if strings.HasPrefix(id, "batchA-") || strings.HasPrefix(id, "batchB-") {
					c2StaleIDs = append(c2StaleIDs, id)
				}
			}
			c2Mu.Unlock()
			return nil
		})
	}()

	waitAssigned(&c2Assigned, 1, "Consumer #2 initial assignment")
	_, maxOffsetC := publishBatch(pubCtx, "batchC", batchSize)
	waitAcked(&c2Mu, c2Acked, "batchC-", batchSize)
	cpAfterC := waitCheckpoint(cpAfterB, "Batch C monotonic checkpoint")

	c2Cancel()
	select {
	case <-c2Done:
	case <-time.After(30 * time.Second):
		t.Fatal("Consumer #2 did not stop within 30s")
	}

	c2Mu.Lock()
	stale := append([]string(nil), c2StaleIDs...)
	c2Mu.Unlock()
	if len(stale) > 0 {
		t.Fatalf("Consumer #2 redelivered %d already-checkpointed Batch A/B events after resume: %v", len(stale), stale)
	}
	t.Logf("Consumer #2 resumed cleanly at checkpoint %d -> %d (maxOffsetC=%d) with zero Batch A/B redeliveries", cpAfterB, cpAfterC, maxOffsetC)
}
