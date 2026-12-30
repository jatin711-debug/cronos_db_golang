package api

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/internal/dedup"
	"github.com/jatin711-debug/cronos_db_golang/internal/partition"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// idReplicas are the replicas of a partition, which know each other's addresses.
type idReplicas struct {
	t       *testing.T
	minISR  int
	segment int64 // 0 for one that a big order fills
	byName  map[string]*replicaLog
	address map[string]string
}

func (r *idReplicas) open(nodeID, dir string) *replicaLog {
	r.t.Helper()
	cfg := &types.Config{DataDir: dir, ClusterEnabled: true, PartitionCount: 1, ReplicationFactor: 3, MinInSyncReplicas: r.minISR, TickMS: 10, WheelSize: 100, SegmentSizeBytes: max(r.segment, 1024), IndexInterval: 1, FsyncMode: "batch", FlushIntervalMS: 50, DedupTTLHours: 24, BloomCapacity: 1000}
	pm := partition.NewPartitionManager(nodeID, cfg)
	pm.SetTermStartRequirement(func(int32) bool { return true })
	r.t.Cleanup(func() { pm.Close() })
	if err := pm.CreatePartition(0, "orders"); err != nil {
		r.t.Fatal(err)
	}
	p, err := pm.GetInternalPartition(0)
	if err != nil {
		r.t.Fatal(err)
	}
	node := &replicaLog{t: r.t, pm: pm, h: NewReplicationServiceHandler(pm), p: p}
	if r.byName == nil {
		r.byName, r.address = make(map[string]*replicaLog), make(map[string]string)
	}
	r.byName[nodeID], r.address[nodeID] = node, node.serveReplication()
	return node
}

// knows makes a node find the others, in that order.
func (r *idReplicas) knows(node *replicaLog, all bool, others ...string) {
	addresses := make([]string, len(others))
	for i, other := range others {
		if addresses[i] = r.address[other]; addresses[i] == "" {
			addresses[i] = other
		}
	}
	node.pm.SetOtherReplicas(func(int32) ([]string, bool) { return addresses, all })
}

func (r *idReplicas) lead(node *replicaLog, epoch int64, followers ...string) *EventServiceHandler {
	r.t.Helper()
	if err := node.pm.PromoteToLeader(0, epoch); err != nil {
		r.t.Fatal(err)
	}
	r.follow(node, followers...)
	return NewEventServiceHandler(node.pm, node.p.DedupStore, node.p.ConsumerGroup)
}

func (r *idReplicas) follow(node *replicaLog, followers ...string) {
	r.t.Helper()
	for _, id := range followers {
		if err := node.pm.AddFollower(0, id, r.address[id]); err != nil {
			r.t.Fatal(err)
		}
	}
}

// publish sends events one at a time, so that each has a segment of its own in
// every log.
func (r *idReplicas) publish(h *EventServiceHandler, events []*types.Event, followers ...*replicaLog) {
	r.t.Helper()
	for _, event := range events {
		resp, err := h.PublishBatch(context.Background(), &types.PublishBatchRequest{Events: []*types.Event{event}})
		if err != nil || resp.GetPublishedCount() != 1 {
			r.t.Fatalf("publish %s: %+v, %v", event.GetMessageId(), resp, err)
		}
		for _, f := range followers {
			eventually(r.t, "a follower has the event", func() bool { return f.p.Wal.GetLastOffset() >= resp.GetLastOffset() })
		}
	}
}

// finishAndRemove finishes events for a consumer and removes them from the
// leader's log.
func (r *idReplicas) finishAndRemove(node *replicaLog, through int64) {
	r.t.Helper()
	_ = node.p.ConsumerGroup.CreateGroup("workers", "orders", []int32{0})
	for offset := node.p.Wal.GetFirstOffset(); offset <= through; offset++ {
		if event, err := node.p.Wal.ReadEvent(offset); err == nil && event.GetMessageId() != "" {
			node.finish("workers", offset)
		}
	}
	eventually(r.t, "the leader removes finished events", func() bool {
		node.prune()
		return node.p.Wal.GetFirstOffset() == through+1
	})
}

// wantRefused publishes again what was accepted long ago.
func (r *idReplicas) wantRefused(h *EventServiceHandler, events []*types.Event) {
	r.t.Helper()
	for _, event := range events {
		resp, err := h.PublishBatch(context.Background(), &types.PublishBatchRequest{Events: []*types.Event{event}})
		if err != nil || resp.GetPublishedCount() != 0 || resp.GetDuplicateCount() != 1 {
			r.t.Fatalf("%s was accepted a second time: %+v, %v", event.GetMessageId(), resp, err)
		}
	}
}

func (r *replicaLog) waitForIDs(what string, ids ...string) {
	r.t.Helper()
	eventually(r.t, what, func() bool {
		for _, id := range ids {
			outcome, _, found, err := r.p.DedupStore.Outcome(dedup.Key("orders", id))
			if err != nil || !found || outcome != dedup.Accepted {
				return false
			}
		}
		return r.pm.LocalReplicaPosition(0).IDsMissing == 0
	})
}

// An event leaves the logs once it is finished, and its ID is refused for days.
// A follower that is made leader refuses it as well: it drops the event only
// when it has recorded the ID.
func TestMessageIDs_AFollowerKeepsThoseOfRemovedEvents(t *testing.T) {
	for _, minISR := range []int{1, 2} {
		t.Run(fmt.Sprintf("min-insync-replicas=%d", minISR), func(t *testing.T) {
			r := &idReplicas{t: t, minISR: minISR}
			a, b, c := r.open("a", t.TempDir()), r.open("b", t.TempDir()), r.open("c", t.TempDir())
			h := r.lead(a, 1, "b", "c")
			r.publish(h, bigOrders("order", 6), b, c)
			r.finishAndRemove(a, 4) // 0 is the start of the term
			b.waitOffsets("the follower's log", "[5 6]")
			c.waitOffsets("the other follower's log", "[5 6]")

			a.pm.DemoteFromLeader(0)
			h = r.lead(b, 2, "c")
			r.wantRefused(h, bigOrders("order", 6))
		})
	}
}

// A replica that is new, or lost its disk, gets the leader's log, which begins
// after the finished events. It asks for their IDs, and refuses them as leader.
func TestMessageIDs_AReplacedReplicaAsksForThoseOfRemovedEvents(t *testing.T) {
	r := &idReplicas{t: t, minISR: 2}
	a, b := r.open("a", t.TempDir()), r.open("b", t.TempDir())
	h := r.lead(a, 1, "b")
	r.publish(h, bigOrders("order", 6), b)
	r.finishAndRemove(a, 4)

	dir := t.TempDir()
	c := r.open("c", dir)
	r.follow(a, "c")
	c.waitOffsets("the new replica's log", "[5 6]")
	if missing := c.pm.LocalReplicaPosition(0).IDsMissing; missing != 1 {
		t.Fatalf("the new replica says that it waits for IDs: %d, want 1", missing)
	}
	// It knows after a restart too that it lacks them.
	c.pm.Close()
	c = r.open("c", dir)
	if err := c.pm.StartPartition(0); err != nil {
		t.Fatal(err)
	}
	r.knows(c, true, "a", "b")
	c.waitForIDs("the new replica has the IDs", "order-0", "order-1", "order-2", "order-3")

	a.pm.DemoteFromLeader(0)
	h = r.lead(c, 2, "b")
	r.wantRefused(h, bigOrders("order", 6))
}

// The replica is elected before it could ask for the IDs. It goes on, and asks
// the others: one that lacks some itself, one that cannot answer, and one that
// has them.
func TestMessageIDs_ALeaderThatLacksSomeAsksTheOthers(t *testing.T) {
	r := &idReplicas{t: t, minISR: 2}
	a, b := r.open("a", t.TempDir()), r.open("b", t.TempDir())
	h := r.lead(a, 1, "b")
	r.publish(h, bigOrders("order", 6), b)
	r.finishAndRemove(a, 4)
	b.waitOffsets("the follower's log", "[5 6]")
	c, d := r.open("c", t.TempDir()), r.open("d", t.TempDir())
	r.follow(a, "c", "d")
	c.waitOffsets("a new replica's log", "[5 6]")
	d.waitOffsets("the other new replica's log", "[5 6]")
	a.pm.DemoteFromLeader(0)
	h = r.lead(c, 2, "b", "d")
	r.publish(h, bigOrders("more", 1), b, d)

	older := serveReplicationService(t, &types.UnimplementedReplicationServiceServer{})
	r.knows(c, false, "d", older)
	eventually(t, "the leader has asked all it can", func() bool { return c.pm.LocalReplicaPosition(0).IDsMissing == 0 })
	c.wantRecorded("order-0", 0, false)

	r.knows(c, true, "d", older, "b")
	c.waitForIDs("the leader has the IDs", "order-0", "order-1", "order-2", "order-3")
	r.wantRefused(h, bigOrders("order", 6))
	c.wantRecorded("more-0", dedup.Accepted, true)
	if ids, _, complete, err := c.pm.RecordedIDs(0, "", 0, 5); err != nil || !complete || len(ids) != 4 {
		t.Fatalf("the leader lists %d IDs, complete: %v (%v), want 4", len(ids), complete, err)
	}
}

// c leads, is cut off, and appends events that nobody accepts. a takes its place
// and uses the same offsets for others, which it finishes and removes. When c is
// back, nothing in a's log contradicts what c holds below the start of that. An
// ID of an entry there must not count as that of a published event: its producer
// would be told that the event is stored, and no log has it.
func TestMessageIDs_ATailThatNobodyAcceptedBelowTheLeadersLog(t *testing.T) {
	// The log of the one that comes back can be one segment, which is removed as a
	// whole or not at all.
	for _, segment := range []int64{1024, 1 << 20} {
		t.Run(fmt.Sprintf("segments of %d", segment), func(t *testing.T) {
			r := &idReplicas{t: t, minISR: 2}
			a, b := r.open("a", t.TempDir()), r.open("b", t.TempDir())
			r.segment = segment
			c := r.open("c", t.TempDir())
			h := r.lead(c, 1, "a", "b")
			r.publish(h, bigOrders("old", 3), a, b) // offsets 1-3
			if err := c.pm.RetainFollowers(0, nil); err != nil {
				t.Fatal(err)
			}
			lost := append(bigOrders("lost", 8), bigOrders("retried", 2)...) // 4-13
			for _, event := range lost {
				resp, err := h.PublishBatch(context.Background(), &types.PublishBatchRequest{Events: []*types.Event{event}})
				if err != nil || resp.GetPublishedCount() != 0 {
					t.Fatalf("published without followers: %+v, %v", resp, err)
				}
			}

			h = r.lead(a, 2, "b")
			r.publish(h, append(bigOrders("retried", 2), bigOrders("new", 7)...), b) // 4 is the start of the term, 5-13
			r.finishAndRemove(a, 11)
			b.waitOffsets("the follower's log", "[12 13]")
			r.knows(c, true, "a", "b")
			r.follow(a, "c")
			c.waitOffsets("the log of the former leader", "[12 13]")
			c.waitForIDs("the former leader has the IDs", "retried-0", "retried-1", "new-0", "new-4")

			a.pm.DemoteFromLeader(0)
			h = r.lead(c, 3, "b")
			r.wantRefused(h, append(bigOrders("retried", 2), bigOrders("new", 7)...))
			r.publish(h, bigOrders("lost", 8), b)
		})
	}
}

// A follower that has its leader's log to the end keeps what the leader removes
// until it has recorded the IDs, also when the leader has nothing left to compare
// its log with.
func TestMessageIDs_AFollowerKeepsItsLogWhenTheLeadersIsEmpty(t *testing.T) {
	for _, minISR := range []int{1, 2} {
		t.Run(fmt.Sprintf("min-insync-replicas=%d", minISR), func(t *testing.T) {
			r := &idReplicas{t: t, minISR: minISR}
			a, b := r.open("a", t.TempDir()), r.open("b", t.TempDir())
			h := r.lead(a, 1, "b")
			r.publish(h, bigOrders("order", 6), b)
			r.finishAndRemove(a, 6)
			b.waitOffsets("the follower's log", "[]")
			b.waitForIDs("the follower has the IDs", "order-0", "order-5")
			a.pm.DemoteFromLeader(0)
			r.wantRefused(r.lead(b, 2, "a"), bigOrders("order", 6))
		})
	}
}

// The followers have dropped what the leader has removed. Then every node loses
// power, and the leader's disk is lost as well.
func TestMessageIDs_AreOnDiskBeforeAFollowerDropsTheEvents(t *testing.T) {
	r := &idReplicas{t: t, minISR: 2}
	dirs := map[string]string{"b": t.TempDir(), "c": t.TempDir()}
	a, b, c := r.open("a", t.TempDir()), r.open("b", dirs["b"]), r.open("c", dirs["c"])
	h := r.lead(a, 1, "b", "c")
	r.publish(h, bigOrders("order", 6), b, c)
	r.finishAndRemove(a, 4)
	b.waitOffsets("the follower's log", "[5 6]")
	c.waitOffsets("the other follower's log", "[5 6]")
	// What the disks hold at this moment, without what is in memory.
	for id, dir := range dirs {
		dirs[id] = t.TempDir()
		if err := os.CopyFS(dirs[id], os.DirFS(dir)); err != nil {
			t.Fatal(err)
		}
	}
	b = r.open("b-again", dirs["b"])
	r.open("c-again", dirs["c"])
	r.wantRefused(r.lead(b, 2, "c-again"), bigOrders("order", 6))
}

// A publish that does not reach the log gives up its claim of the ID. If the ID
// has been received from another replica meanwhile, that one stays.
func TestMessageIDs_AFailedPublishKeepsAReceivedID(t *testing.T) {
	r := &idReplicas{t: t, minISR: 1}
	a := r.open("a", t.TempDir())
	events := orders("k", 2)
	for _, event := range events {
		if taken, err := a.p.DedupStore.IsDuplicate(dedup.EventKey(event), dedup.ClaimedOffset); err != nil || taken {
			t.Fatalf("claim: %v, %v", taken, err)
		}
	}
	if err := a.p.DedupStore.PutRecorded([]dedup.RecordedID{{Key: dedup.EventKey(events[0]), Offset: 3, CreatedTS: 1, ExpiresTS: time.Now().Add(time.Hour).UnixMilli()}}); err != nil {
		t.Fatal(err)
	}
	rollbackPublish(a.p, events, true, nil)
	a.wantRecorded("k-0", dedup.Accepted, true)
	a.wantRecorded("k-1", 0, false)
}

// Where no other node holds the partition, there is nobody to wait for.
func TestMessageIDs_TheOnlyReplicaAsksNobody(t *testing.T) {
	r := &idReplicas{t: t, minISR: 1}
	a := r.open("a", t.TempDir())
	r.publish(r.lead(a, 1), bigOrders("order", 3))
	b := r.open("b", t.TempDir())
	if err := b.pm.SyncPartitionFromLeader(0, r.address["a"]); err != nil {
		t.Fatal(err)
	}
	if err := b.p.FollowLogStart(20); err != nil {
		t.Fatal(err)
	}
	if missing := b.pm.LocalReplicaPosition(0).IDsMissing; missing != 1 {
		t.Fatalf("the replica says that it waits for IDs: %d, want 1", missing)
	}
	r.knows(b, true)
	b.waitForIDs("the replica to give up")
}

// One stream of IDs reads a whole store, so that a node sends few at a time. The
// others wait, and hear of it.
func TestMessageIDs_StreamsTakeTurns(t *testing.T) {
	r := &idReplicas{t: t, minISR: 2}
	a := r.open("a", t.TempDir())
	for range maxIDLists {
		a.h.idLists <- struct{}{}
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	conn, err := grpc.NewClient(r.address["a"], grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client := types.NewReplicationServiceClient(conn)
	stream, err := client.MessageIDs(ctx, &types.ReplicationMessageIDsRequest{PartitionId: 0, NextOffset: 5, After: []byte("here")})
	if err != nil {
		t.Fatal(err)
	}
	part, err := stream.Recv()
	if err != nil || part.GetDone() || string(part.GetAfter()) != "here" || !part.GetComplete() {
		t.Fatalf("while it waits: %v, %v", part, err)
	}
	<-a.h.idLists
	if part, err = stream.Recv(); err != nil || !part.GetDone() || part.GetComplete() {
		t.Fatalf("when it is its turn: %v, %v", part, err)
	}
	for _, req := range []*types.ReplicationMessageIDsRequest{{}, {PartitionId: 1, NextOffset: 5}, {FromOffset: 5, NextOffset: 5}} {
		stream, err := client.MessageIDs(ctx, req)
		if err == nil {
			_, err = stream.Recv()
		}
		if code := status.Code(err); code != codes.InvalidArgument && code != codes.FailedPrecondition {
			t.Errorf("%v: %v", req, err)
		}
	}
	eventually(t, "the streams give up their turns", func() bool { return len(a.h.idLists) == maxIDLists-1 })
}
