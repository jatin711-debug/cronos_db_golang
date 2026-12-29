package api

import (
	"testing"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Nobody makes a standalone node the leader of its partitions. The commands that
// only a leader serves took it for a follower: dead letters could not be listed,
// and a consumer group that was there was reported as unknown.
func TestStandaloneNodeServesItsOwnPartitions(t *testing.T) {
	n := newDeliveryNode(t, nil)
	c := n.consume("billing", "worker")
	n.publish("a", "b")
	for refused := 0; n.p.DLQ.Count() < 2; refused++ {
		if refused == 20 {
			t.Fatal("no dead letters")
		}
		d, _ := c.next()
		if err := c.answer(d, false); err != nil {
			t.Fatal(err)
		}
	}

	letters := listDeadLetters(t, n.admin, &types.ListDeadLettersRequest{})
	if len(letters) != 2 {
		t.Fatalf("%d dead letters, want 2", len(letters))
	}
	shown, err := n.admin.GetDeadLetter(n.ctx, &types.GetDeadLetterRequest{Id: letters[0].GetId()})
	if err != nil || string(shown.GetPayload()) != "payload of "+letters[0].GetMessageId() {
		t.Fatalf("show: %v %v", shown, err)
	}
	retried, err := n.admin.RetryDeadLetters(n.ctx, &types.RetryDeadLettersRequest{Select: &types.SelectDeadLetters{Ids: []string{letters[0].GetId()}}})
	if err != nil || retried.GetRetrying() != 1 {
		t.Fatalf("retry: %v %v", retried, err)
	}
	d, ids := c.next()
	if len(ids) != 1 || ids[0] != letters[0].GetMessageId() {
		t.Fatalf("delivered %v, want %s", ids, letters[0].GetMessageId())
	}
	if err := c.answer(d, true); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the retried dead letter has left the queue", func() bool { return n.p.DLQ.Count() == 1 })
	deleted, err := n.admin.DeleteDeadLetters(n.ctx, &types.DeleteDeadLettersRequest{Select: &types.SelectDeadLetters{All: true}})
	if err != nil || deleted.GetDeleted() != 1 {
		t.Fatalf("delete: %v %v", deleted, err)
	}

	request := &types.DeleteConsumerGroupRequest{GroupId: "billing"}
	if _, err := n.admin.DeleteConsumerGroup(n.ctx, request); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("deleting a group with a consumer: %v", err)
	}
	c.cancel()
	eventually(t, "the consumer is gone", func() bool { return !n.p.HasConsumers("billing") })
	resp, err := n.admin.DeleteConsumerGroup(n.ctx, request)
	if err != nil || len(resp.GetPartitions()) != 1 || len(resp.GetPartitions()[0].GetUnconfirmedReplicas()) != 0 {
		t.Fatalf("deleting the group: %v %v", resp, err)
	}
	if _, exists := n.p.ConsumerGroup.GetGroup("billing"); exists {
		t.Fatal("the group is still there")
	}
}
