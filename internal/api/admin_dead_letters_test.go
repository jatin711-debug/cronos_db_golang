package api

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/internal/delivery"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// deadLetter records that a group failed the events at these offsets for good.
func (r *replicaLog) deadLetter(group string, offsets ...int64) {
	r.t.Helper()
	for _, offset := range offsets {
		event := &types.Event{MessageId: fmt.Sprint("m", offset), Topic: "orders", Offset: offset, Payload: []byte(fmt.Sprint("payload ", offset)), Meta: map[string]string{"k": "v"}}
		if err := r.p.DLQ.AddDelivery(delivery.DLQEntry{DeliveryID: fmt.Sprint("worker-", offset), ConsumerGroup: group, Subscriber: "worker", Attempts: 5, LastError: "failed"}, []*types.Event{event}); err != nil {
			r.t.Fatal(err)
		}
	}
}

func listDeadLetters(t *testing.T, admin *AdminServiceHandler, req *types.ListDeadLettersRequest) []*types.DeadLetter {
	t.Helper()
	var all []*types.DeadLetter
	for {
		resp, err := admin.ListDeadLetters(context.Background(), req)
		if err != nil {
			t.Fatal(err)
		}
		if size := int(req.GetPageSize()); size > 0 && len(resp.GetDeadLetters()) > size {
			t.Fatalf("a page of %d, asked for %d", len(resp.GetDeadLetters()), size)
		}
		all = append(all, resp.GetDeadLetters()...)
		if resp.GetNextPageToken() == "" {
			return all
		}
		req.PageToken = resp.GetNextPageToken()
	}
}

// Dead letters could be neither seen nor removed: they were written to disk and
// copied to the replicas, and that was the end of them.
func TestOperatorWorksOnDeadLetters(t *testing.T) {
	a, b := newPrunableReplica(t, "node-a"), newPrunableReplica(t, "node-b")
	if err := a.pm.PromoteToLeader(0, 1); err != nil {
		t.Fatal(err)
	}
	defer a.pm.DemoteFromLeader(0)
	if err := a.pm.AddFollower(0, "node-b", b.serveReplication()); err != nil {
		t.Fatal(err)
	}
	a.deadLetter("billing", 1, 2, 3, 4)
	a.deadLetter("shipping", 2, 5)
	admin := adminOf(a)

	all := listDeadLetters(t, admin, &types.ListDeadLettersRequest{PageSize: 2})
	if len(all) != 6 {
		t.Fatalf("%d listed, want 6", len(all))
	}
	billing := listDeadLetters(t, admin, &types.ListDeadLettersRequest{ConsumerGroup: "billing", PageSize: 3})
	if len(billing) != 4 || billing[2].GetOffset() != 3 || billing[2].GetPayloadBytes() != 9 || billing[2].GetLastError() != "failed" || billing[2].GetAttempts() != 5 {
		t.Fatalf("listed for billing: %v", billing)
	}
	got, err := admin.GetDeadLetter(context.Background(), &types.GetDeadLetterRequest{Id: billing[2].GetId()})
	if err != nil || string(got.GetPayload()) != "payload 3" || got.GetMeta()["k"] != "v" || got.GetDeadLetter().GetMessageId() != "m3" {
		t.Fatalf("got %v, %v", got, err)
	}

	remove := func(want int32, s *types.SelectDeadLetters) {
		t.Helper()
		resp, err := admin.DeleteDeadLetters(context.Background(), &types.DeleteDeadLettersRequest{Select: s})
		if err != nil || resp.GetDeleted() != want {
			t.Fatalf("deleted %d, %v; want %d", resp.GetDeleted(), err, want)
		}
	}
	remove(1, &types.SelectDeadLetters{Ids: []string{billing[2].GetId(), "unknown"}})
	remove(2, &types.SelectDeadLetters{All: true, ConsumerGroup: "shipping"})
	if _, err := admin.GetDeadLetter(context.Background(), &types.GetDeadLetterRequest{Id: billing[2].GetId()}); status.Code(err) != codes.NotFound {
		t.Fatalf("a deleted one: %v, want NotFound", err)
	}
	eventually(t, "the follower to hold the same", func() bool {
		copies := b.p.DLQ.Get()
		return len(copies) == 3 && copies[0].ID() == billing[0].GetId() && copies[0].ConsumerGroup == "billing"
	})
	remove(3, &types.SelectDeadLetters{All: true})
	eventually(t, "the follower to hold none", func() bool { return b.p.DLQ.Count() == 0 })
}

func TestDeadLetterRequestsThatAreRefused(t *testing.T) {
	a := newReplicaLog(t, "node-a")
	admin := adminOf(a)
	a.deadLetter("billing", 1)
	ctx := context.Background()
	list := func(req *types.ListDeadLettersRequest) error { _, err := admin.ListDeadLetters(ctx, req); return err }
	remove := func(s *types.SelectDeadLetters) error {
		_, err := admin.DeleteDeadLetters(ctx, &types.DeleteDeadLettersRequest{Select: s})
		return err
	}
	// A follower's copy can lag, and what is removed from it comes back.
	if err := remove(&types.SelectDeadLetters{All: true}); status.Code(err) != codes.FailedPrecondition || a.p.DLQ.Count() != 1 {
		t.Errorf("deleting on a follower: %v", err)
	}
	if err := list(&types.ListDeadLettersRequest{PartitionId: 7}); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("a partition that is not here: %v", err)
	}
	if err := a.pm.PromoteToLeader(0, 1); err != nil {
		t.Fatal(err)
	}
	for what, err := range map[string]error{
		"negative partition": list(&types.ListDeadLettersRequest{PartitionId: -1}),
		"negative page":      list(&types.ListDeadLettersRequest{PageSize: -1}),
		"foreign token":      list(&types.ListDeadLettersRequest{PageToken: "abc"}),
		"negative token":     list(&types.ListDeadLettersRequest{PageToken: "0.-5"}),
		"nothing selected":   remove(nil),
		"ids and all":        remove(&types.SelectDeadLetters{Ids: []string{"x"}, All: true}),
		"ids and a group":    remove(&types.SelectDeadLetters{Ids: []string{"x"}, ConsumerGroup: "billing"}),
		"too many ids":       remove(&types.SelectDeadLetters{Ids: make([]string, maxDeadLetterPage+1)}),
	} {
		if status.Code(err) != codes.InvalidArgument {
			t.Errorf("%s: %v, want InvalidArgument", what, err)
		}
	}
	if a.p.DLQ.Count() != 1 {
		t.Error("a refused request removed the dead letter")
	}
}

// A node stops leading while it deletes dead letters. The next leader keeps those
// whose removal it has not heard of, so it is no success.
func TestDeletingDeadLettersWhileTheLeadershipMoves(t *testing.T) {
	a := newPrunableReplica(t, "node-a")
	if err := a.pm.PromoteToLeader(0, 1); err != nil {
		t.Fatal(err)
	}
	a.deadLetter("billing", 1, 2)

	// The deletion waits for a reader of the queue, after it has seen that this
	// node leads.
	reading, release := make(chan struct{}), make(chan struct{})
	go func() {
		_, _, _ = a.p.DLQ.List(types.DeadLetterCursor{}, 1, func(*delivery.DLQEntry) bool {
			close(reading)
			<-release
			return true
		})
	}()
	<-reading
	result := make(chan error, 1)
	go func() {
		_, err := adminOf(a).DeleteDeadLetters(context.Background(), &types.DeleteDeadLettersRequest{Select: &types.SelectDeadLetters{All: true}})
		result <- err
	}()
	time.Sleep(200 * time.Millisecond)
	demoted := make(chan error, 1)
	go func() { demoted <- a.pm.DemoteFromLeader(0) }()
	eventually(t, "the node to stop leading", func() bool { return !a.p.IsLeader() })
	close(release)
	if err := <-result; status.Code(err) != codes.FailedPrecondition {
		t.Errorf("got %v, want FailedPrecondition", err)
	}
	if err := <-demoted; err != nil {
		t.Error(err)
	}
}
