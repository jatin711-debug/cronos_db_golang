package api

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/internal/delivery"
	"github.com/jatin711-debug/cronos_db_golang/internal/partition"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func adminOf(r *replicaLog) *AdminServiceHandler {
	return NewAdminServiceHandler(r.pm, nil, nil, "", r.p.DataDir, nil, nil)
}

func (r *replicaLog) hasGroup(group string) bool {
	_, exists := r.p.ConsumerGroup.GetGroup(group)
	return exists
}

// waitForTimers waits until a partition that was started or promoted has read
// its log for the events that are not due yet.
func waitForTimers(t *testing.T, p *partition.Partition) {
	t.Helper()
	eventually(t, "the timers to be loaded", func() bool { return !p.TimersLoading() })
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// An abandoned group used to stay for good: nothing could delete it, and
// retention waited for it. Deleted, it is gone from every replica that can be
// reached, the others are named, and they drop it when they are back.
func TestDeleteConsumerGroupOnEveryReplica(t *testing.T) {
	a, b, c := newPrunableReplica(t, "node-a"), newPrunableReplica(t, "node-b"), newPrunableReplica(t, "node-c")
	if err := a.pm.PromoteToLeader(0, 1); err != nil {
		t.Fatal(err)
	}
	defer a.pm.DemoteFromLeader(0)
	events := NewEventServiceHandler(a.pm, a.p.DedupStore, a.p.ConsumerGroup)
	for id, node := range map[string]*replicaLog{"node-b": b, "node-c": c} {
		if err := a.pm.AddFollower(0, id, node.serveReplication()); err != nil {
			t.Fatal(err)
		}
	}
	for _, e := range bigOrders("m", 4) {
		if r, err := events.PublishBatch(context.Background(), &types.PublishBatchRequest{Events: []*types.Event{e}}); err != nil || !r.GetSuccess() {
			t.Fatalf("publish: %v %v", r, err)
		}
	}
	for _, group := range []string{"active", "abandoned"} {
		if err := a.p.ConsumerGroup.CreateGroup(group, "orders", []int32{0}); err != nil {
			t.Fatal(err)
		}
	}
	a.finish("active", 0, 1, 2)
	eventually(t, "the followers to hold the groups", func() bool {
		return b.hasGroup("abandoned") && c.hasGroup("abandoned") && b.p.ConsumerGroup.IsCompleted("active", 0, 2)
	})
	if n := a.prune(); n != 0 {
		t.Fatalf("%d segments were removed that the abandoned group has not finished with", n)
	}

	admin := adminOf(a)
	partitionZero := int32(0)
	resp, err := admin.DeleteConsumerGroup(context.Background(), &types.DeleteConsumerGroupRequest{GroupId: "abandoned", PartitionId: &partitionZero})
	if err != nil {
		t.Fatal(err)
	}
	if got := resp.GetPartitions(); len(got) != 1 || len(got[0].GetUnconfirmedReplicas()) != 0 {
		t.Fatalf("response %v, want partition 0 confirmed by every replica", resp)
	}
	for name, node := range map[string]*replicaLog{"node-a": a, "node-b": b, "node-c": c} {
		if node.hasGroup("abandoned") || !node.hasGroup("active") {
			t.Errorf("%s: abandoned group there: %v, active group there: %v", name, node.hasGroup("abandoned"), node.hasGroup("active"))
		}
	}
	if n := a.prune(); n == 0 {
		t.Error("retention still waits for the deleted group")
	}

	// Again is not an error, so that the call can be repeated.
	if _, err := admin.DeleteConsumerGroup(context.Background(), &types.DeleteConsumerGroupRequest{GroupId: "abandoned"}); err != nil {
		t.Errorf("deleting the group again: %v", err)
	}
	// The next leader keeps it deleted.
	if err := a.pm.DemoteFromLeader(0); err != nil {
		t.Fatal(err)
	}
	if err := b.pm.PromoteToLeader(0, 2); err != nil {
		t.Fatal(err)
	}
	if b.hasGroup("abandoned") || !b.p.ConsumerGroup.GroupDeleted("abandoned") {
		t.Error("the next leader does not know of the deletion")
	}
}

func TestDeleteConsumerGroupNamesReplicasThatAreAway(t *testing.T) {
	a, b, c := newPrunableReplica(t, "node-a"), newPrunableReplica(t, "node-b"), newPrunableReplica(t, "node-c")
	// node-c holds the group from before, and is away while it is deleted.
	if err := c.p.ConsumerGroup.CreateGroup("g", "orders", []int32{0}); err != nil {
		t.Fatal(err)
	}
	if err := a.p.ConsumerGroup.CreateGroup("g", "orders", []int32{0}); err != nil {
		t.Fatal(err)
	}
	if err := a.pm.PromoteToLeader(0, 1); err != nil {
		t.Fatal(err)
	}
	defer a.pm.DemoteFromLeader(0)
	if err := a.pm.AddFollower(0, "node-b", b.serveReplication()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	resp, err := adminOf(a).DeleteConsumerGroup(ctx, &types.DeleteConsumerGroupRequest{GroupId: "g"})
	if err != nil {
		t.Fatal(err)
	}
	if got := resp.GetPartitions(); len(got) != 1 || !slices.Equal(got[0].GetUnconfirmedReplicas(), []string{"1 not connected yet"}) {
		t.Fatalf("response %v, want one replica that is not connected", resp)
	}
	if err := a.pm.AddFollower(0, "node-c", c.serveReplication()); err != nil {
		t.Fatal(err)
	}
	eventually(t, "node-c to drop the group", func() bool { return !c.hasGroup("g") })
}

func TestDeleteConsumerGroupIsRefused(t *testing.T) {
	a := newReplicaLog(t, "node-a")
	admin := adminOf(a)
	request := &types.DeleteConsumerGroupRequest{GroupId: "g"}
	code := func(req *types.DeleteConsumerGroupRequest) codes.Code {
		_, err := admin.DeleteConsumerGroup(context.Background(), req)
		return status.Code(err)
	}
	if err := a.pm.PromoteToLeader(0, 1); err != nil {
		t.Fatal(err)
	}
	if got := code(request); got != codes.NotFound {
		t.Errorf("unknown group: %v, want NotFound", got)
	}
	if got := code(&types.DeleteConsumerGroupRequest{}); got != codes.InvalidArgument {
		t.Errorf("no group: %v, want InvalidArgument", got)
	}

	// Connected consumers are those with a subscription. A member that a crash
	// left in the group's record is not one.
	sub := &delivery.Subscription{ID: "s", ConsumerGroup: "g", Partition: &types.Partition{ID: 0, Topic: "orders"}}
	if err := a.p.ConsumerGroup.JoinGroup("g", "m", "", "orders", 0); err != nil {
		t.Fatal(err)
	}
	if err := a.p.Dispatcher.Subscribe(sub); err != nil {
		t.Fatal(err)
	}
	if got := code(request); got != codes.FailedPrecondition || !a.hasGroup("g") {
		t.Errorf("group with a consumer: %v, want FailedPrecondition and the group kept", got)
	}
	if err := a.p.Dispatcher.Unsubscribe("s"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := admin.DeleteConsumerGroup(ctx, request); err != nil || a.hasGroup("g") {
		t.Errorf("group whose consumer is gone: %v, still there: %v", err, a.hasGroup("g"))
	}

	if err := a.pm.DemoteFromLeader(0); err != nil {
		t.Fatal(err)
	}
	zero := int32(0)
	if got := code(&types.DeleteConsumerGroupRequest{GroupId: "g", PartitionId: &zero}); got != codes.FailedPrecondition {
		t.Errorf("on a follower: %v, want FailedPrecondition", got)
	}
	if _, err := a.p.DeleteConsumerGroup(context.Background(), "g"); err != partition.ErrNotPartitionLeader {
		t.Errorf("on a follower: %v, want %v", err, partition.ErrNotPartitionLeader)
	}
}
