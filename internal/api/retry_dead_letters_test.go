package api

import (
	"slices"
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// fail has a consumer refuse events until they are dead letters.
func (c *testConsumer) fail(ids ...string) {
	c.n.t.Helper()
	before := c.n.p.DLQ.Count()
	c.n.publish(ids...)
	eventuallyWithin(c.n.t, 15*time.Second, "the events to be dead letters", func() bool {
		select {
		case d := <-c.deliveries:
			_ = c.answer(d, false)
		default:
		}
		return c.n.p.DLQ.Count() == before+len(ids)
	})
}

// letters returns the dead letters there are by message ID.
func (n *deliveryNode) letters() map[string]*types.DeadLetter {
	n.t.Helper()
	letters := make(map[string]*types.DeadLetter)
	for _, d := range listDeadLetters(n.t, n.admin, &types.ListDeadLettersRequest{}) {
		letters[d.GetMessageId()] = d
	}
	return letters
}

func (n *deliveryNode) retry(selected *types.SelectDeadLetters) *types.RetryDeadLettersResponse {
	n.t.Helper()
	resp, err := n.admin.RetryDeadLetters(n.ctx, &types.RetryDeadLettersRequest{Select: selected})
	if err != nil {
		n.t.Fatal(err)
	}
	return resp
}

func TestRetriedDeadLetterStaysUntilItIsAcknowledged(t *testing.T) {
	n := newDeliveryNode(t, nil)
	c := n.consume("billing", "worker")
	c.fail("a", "b", "c")
	if got := n.letters(); len(got) != 3 || got["a"].GetConsumerGroup() != "billing" || got["a"].GetRetrying() {
		t.Fatalf("dead letters: %v", got)
	}

	// One that is acknowledged is gone.
	if resp := n.retry(&types.SelectDeadLetters{Ids: []string{n.letters()["a"].GetId(), "0123"}}); resp.GetRetrying() != 1 || len(resp.GetGroupsWithoutConsumers()) != 0 {
		t.Fatalf("retry of one, and one that is not there: %v", resp)
	}
	d, ids := c.next()
	if !slices.Equal(ids, []string{"a"}) || string(eventsOf(d)[0].GetPayload()) != "payload of a" {
		t.Fatalf("delivered %v", d)
	}
	if !n.letters()["a"].GetRetrying() {
		t.Error("the dead letter that is with a consumer is not marked")
	}
	// Asking again while it is does not deliver it twice.
	n.retry(&types.SelectDeadLetters{Ids: []string{n.letters()["a"].GetId()}})
	c.nothing(300 * time.Millisecond)
	if err := c.answer(d, true); err != nil {
		t.Fatal(err)
	}
	eventuallyWithin(t, 5*time.Second, "the dead letter to go", func() bool { return len(n.letters()) == 2 })

	// One that fails again is repeated as often as any delivery, and stays.
	if resp := n.retry(&types.SelectDeadLetters{All: true, ConsumerGroup: "billing"}); resp.GetRetrying() != 2 {
		t.Fatalf("retry of all: %v", resp)
	}
	refused := 0
	for range 3 {
		d, ids := c.next()
		again := slices.Equal(ids, []string{"b"})
		if again {
			refused++
		}
		if err := c.answer(d, !again); err != nil {
			t.Fatal(err)
		}
	}
	if refused != 2 { // MaxRetries
		t.Errorf("delivered %d times", refused)
	}
	c.nothing(300 * time.Millisecond)
	if got := n.letters(); len(got) != 1 || got["b"] == nil || got["b"].GetRetrying() {
		t.Fatalf("after one failed again: %v", got)
	}

	// New events are delivered as ever.
	n.publish("d")
	if d, ids := c.next(); !slices.Equal(ids, []string{"d"}) || c.answer(d, true) != nil {
		t.Fatalf("delivered %v", ids)
	}
}

func TestRetriedDeadLetterWaitsForAConsumer(t *testing.T) {
	n := newDeliveryNode(t, nil)
	c := n.consume("billing", "first")
	c.fail("a")
	all := &types.SelectDeadLetters{All: true}
	n.retry(all)
	c.next()
	// Its consumer leaves without an answer.
	c.cancel()
	eventuallyWithin(t, 5*time.Second, "the consumer to be gone", func() bool { return !n.p.HasConsumers("billing") })
	if resp := n.retry(all); resp.GetRetrying() != 1 || !slices.Equal(resp.GetGroupsWithoutConsumers(), []string{"billing"}) {
		t.Fatalf("retry without a consumer: %v", resp)
	}
	// Another group is not concerned.
	other := n.consume("shipping", "first")
	if d, ids := other.next(); !slices.Equal(ids, []string{"a"}) || other.answer(d, true) != nil {
		t.Fatalf("the other group got %v", ids)
	}
	other.nothing(300 * time.Millisecond)
	second := n.consume("billing", "second")
	d, ids := second.next()
	if !slices.Equal(ids, []string{"a"}) {
		t.Fatalf("delivered %v", ids)
	}
	if err := second.answer(d, true); err != nil {
		t.Fatal(err)
	}
	eventuallyWithin(t, 5*time.Second, "the dead letter to go", func() bool { return len(n.letters()) == 0 })
	second.nothing(300 * time.Millisecond)
}

// What was asked of a node ends with its leadership: the next leader delivers.
func TestRetriesEndWithTheLeadership(t *testing.T) {
	n := newDeliveryNode(t, func(cfg *types.Config) { cfg.ClusterEnabled = true })
	if err := n.pm.PromoteToLeader(0, 1); err != nil {
		t.Fatal(err)
	}
	c := n.consume("billing", "worker")
	c.fail("a")
	c.cancel()
	eventuallyWithin(t, 5*time.Second, "the consumer to be gone", func() bool { return !n.p.HasConsumers("billing") })
	n.retry(&types.SelectDeadLetters{All: true})
	n.pm.DemoteFromLeader(0)
	if _, err := n.admin.RetryDeadLetters(n.ctx, &types.RetryDeadLettersRequest{Select: &types.SelectDeadLetters{All: true}}); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("a node that does not lead: %v", err)
	}
	if err := n.pm.PromoteToLeader(0, 2); err != nil {
		t.Fatal(err)
	}
	if got := n.letters(); len(got) != 1 || got["a"].GetRetrying() {
		t.Fatalf("after another term: %v", got)
	}
	n.consume("billing", "worker").nothing(500 * time.Millisecond)
}
