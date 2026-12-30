package api

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

// withholding is a follower that takes a leader's log only up to the first entry
// of one term, until it is opened, and nothing at all while it is held.
type withholding struct {
	types.ReplicationServiceServer
	term int64
	open atomic.Bool
	hold chan struct{}
}

func (g *withholding) AppendTermStart(ctx context.Context, req *types.ReplicationTermAppendRequest) (*types.ReplicationAppendResponse, error) {
	if g.hold != nil {
		<-g.hold
	}
	sent := req.GetAppend()
	for n, e := range sent.GetEvents() {
		if e.GetTerm() != g.term || g.open.Load() {
			continue
		}
		if n == 0 {
			return nil, fmt.Errorf("term %d is withheld", g.term)
		}
		return g.ReplicationServiceServer.AppendTermStart(ctx, &types.ReplicationTermAppendRequest{
			TermStartFormat: req.TermStartFormat, LifecycleFormat: req.LifecycleFormat,
			Append: &types.ReplicationAppendRequest{
				PartitionId: sent.PartitionId, Events: sent.Events[:n], ExpectedNextOffset: sent.ExpectedNextOffset, Term: sent.Term, LeaderId: sent.LeaderId,
				HasPrevLog: sent.HasPrevLog, PrevLogOffset: sent.PrevLogOffset, PrevLogTerm: sent.PrevLogTerm,
				LogStartOffset: sent.LogStartOffset, LeaderLogEnd: sent.LeaderLogEnd, CommittedEnd: sent.CommittedEnd,
			},
		})
	}
	return g.ReplicationServiceServer.AppendTermStart(ctx, req)
}

// unanswering is a follower that answers nothing.
type unanswering struct {
	types.UnimplementedReplicationServiceServer
}

func (unanswering) AppendTermStart(ctx context.Context, _ *types.ReplicationTermAppendRequest) (*types.ReplicationAppendResponse, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// answerOf publishes one event and returns where the answer will be.
func answerOf(a *replicaLog, tag string) <-chan error {
	h := NewEventServiceHandler(a.pm, a.p.DedupStore, a.p.ConsumerGroup)
	answer := make(chan error, 1)
	go func() {
		resp, err := h.PublishBatch(context.Background(), &types.PublishBatchRequest{Events: orders(tag, 1)})
		if err == nil && !resp.GetSuccess() {
			err = fmt.Errorf("refused: %v", resp)
		}
		answer <- err
	}()
	return answer
}

// wantAnswerOnceCommitted checks that a publish of term 2 is not acknowledged
// while its leader leads term 4 and the only follower that has the event lacks the
// start of that term, and is acknowledged once it has it.
//
// Another node may have led term 3 and written its start record. It would be
// elected before the follower, whose log ends in term 2, and the event that had
// been acknowledged would be gone.
func wantAnswerOnceCommitted(t *testing.T, a *replicaLog, answer <-chan error, offset int64, follower *withholding) {
	t.Helper()
	select {
	case err := <-answer:
		t.Fatalf("the publish at offset %d was answered (%v) with offset %d committed", offset, err, a.p.DeliverableThrough())
	case <-time.After(1500 * time.Millisecond):
	}
	follower.open.Store(true)
	select {
	case err := <-answer:
		if err != nil {
			t.Fatalf("the publish failed although it is committed: %v", err)
		}
		if through := a.p.DeliverableThrough(); through < offset {
			t.Fatalf("acknowledged with offset %d committed, want %d", through, offset)
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("no answer; offset %d is committed", a.p.DeliverableThrough())
	}
}

// The publish waits for a follower that hangs, and a follower that is connected in
// a later term takes the event from the log.
func TestPublishOfAnEarlierTermWaitsForTheStartOfThePresentOne(t *testing.T) {
	a, c := newReplicaLog(t, "node-a"), newReplicaLog(t, "node-c")
	for _, r := range []*replicaLog{a, c} {
		if resp := r.send("leader-1", 1, entries("base", 1, 0, 2)); !resp.GetSuccess() {
			t.Fatal(resp.GetError())
		}
		r.pm.SetTermStartRequirement(func(int32) bool { return true })
	}
	if err := a.pm.PromoteToLeader(0, 2); err != nil {
		t.Fatal(err)
	}
	if err := a.pm.AddFollower(0, "node-b", serveReplicationService(t, unanswering{})); err != nil {
		t.Fatal(err)
	}
	answer := answerOf(a, "y")
	for a.p.Wal.GetNextOffset() < 5 { // the base, the start of term 2 and y
		time.Sleep(time.Millisecond)
	}
	if err := a.pm.PromoteToLeader(0, 4); err != nil {
		t.Fatal(err)
	}
	follower := &withholding{ReplicationServiceServer: c.h, term: 4}
	if err := a.pm.AddFollower(0, "node-c", serveReplicationService(t, follower)); err != nil {
		t.Fatal(err)
	}
	wantAnswerOnceCommitted(t, a, answer, 4, follower)
}

// The publish's own send waits behind another one, and runs in the later term.
func TestPublishSentInALaterTermWaitsForTheStartOfThat(t *testing.T) {
	a, c := newReplicaLog(t, "node-a"), newReplicaLog(t, "node-c")
	for _, r := range []*replicaLog{a, c} {
		if resp := r.send("leader-1", 1, entries("base", 1, 0, 2)); !resp.GetSuccess() {
			t.Fatal(resp.GetError())
		}
		r.pm.SetTermStartRequirement(func(int32) bool { return true })
	}
	if err := a.pm.PromoteToLeader(0, 2); err != nil {
		t.Fatal(err)
	}
	follower := &withholding{ReplicationServiceServer: c.h, term: 4, hold: make(chan struct{})}
	if err := a.pm.AddFollower(0, "node-c", serveReplicationService(t, follower)); err != nil {
		t.Fatal(err)
	}
	answerOf(a, "x")
	for a.p.Wal.GetNextOffset() < 5 {
		time.Sleep(time.Millisecond)
	}
	answer := answerOf(a, "y")
	for a.p.Wal.GetNextOffset() < 6 {
		time.Sleep(time.Millisecond)
	}
	time.Sleep(100 * time.Millisecond)
	if err := a.pm.PromoteToLeader(0, 4); err != nil {
		t.Fatal(err)
	}
	close(follower.hold)
	wantAnswerOnceCommitted(t, a, answer, 5, follower)
}

// A follower that holds another leader's entry at offset 0 does not count for the
// first publish. Until it had acknowledged something it was taken to hold offset 0,
// and with a probe before the first publish that stayed so: the publish was
// acknowledged and never sent to it.
func TestFirstPublishReplacesAForeignEntryAtOffsetZero(t *testing.T) {
	a, c := newReplicaLog(t, "node-a"), newReplicaLog(t, "node-c")
	if resp := c.send("node-c", 1, entries("foreign", 1, 0, 1)); !resp.GetSuccess() {
		t.Fatal(resp.GetError())
	}
	if err := a.pm.PromoteToLeader(0, 2); err != nil {
		t.Fatal(err)
	}
	if err := a.pm.AddFollower(0, "node-c", serveReplicationService(t, c.h)); err != nil {
		t.Fatal(err)
	}
	time.Sleep(1200 * time.Millisecond) // it is probed meanwhile
	if err := <-answerOf(a, "first"); err != nil {
		t.Fatal(err)
	}
	if got, want := c.log()[0].GetMessageId(), a.log()[0].GetMessageId(); got != want {
		t.Fatalf("the first publish was acknowledged; the only follower holds %s at offset 0, not %s", got, want)
	}
}
