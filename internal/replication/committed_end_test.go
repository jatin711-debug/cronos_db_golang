package replication

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/internal/logcontrol"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"google.golang.org/grpc"
)

// committedClient is a follower that takes everything, and keeps what it was
// told of the commit position.
type committedClient struct {
	types.ReplicationServiceClient
	mu   sync.Mutex
	last int64
	told []int64
}

func (c *committedClient) Append(ctx context.Context, req *types.ReplicationAppendRequest, opts ...grpc.CallOption) (*types.ReplicationAppendResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if events := req.GetEvents(); len(events) > 0 {
		c.last = events[len(events)-1].GetOffset()
	}
	c.told = append(c.told, req.GetCommittedEnd())
	return &types.ReplicationAppendResponse{Success: true, LastOffset: c.last, NextOffset: c.last + 1}, nil
}

func (c *committedClient) AppendTermStart(ctx context.Context, req *types.ReplicationTermAppendRequest, opts ...grpc.CallOption) (*types.ReplicationAppendResponse, error) {
	return c.Append(ctx, req.GetAppend(), opts...)
}

func (c *committedClient) requests() []int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]int64(nil), c.told...)
}

// A follower is told what is committed, once the partition proves it: with every
// append, and when nothing more is published, on its own. What is committed
// moves only after the last entries were sent.
func TestLeader_TellsFollowersWhatIsCommitted(t *testing.T) {
	w := newLeaderTestWAL(t)
	client := &committedClient{last: -1}
	f := &FollowerInfo{ID: "b", client: client, Connected: true, HighWatermark: -1}
	l := makeLeaderForTest(2, map[string]*FollowerInfo{"b": f})
	defer l.Stop()
	l.wal = w
	l.SetEpoch(4)
	add := func(e *types.Event) {
		t.Helper()
		if err := w.AppendEvent(e); err != nil {
			t.Fatal(err)
		}
		if err := l.appendToFollower(f, []*types.Event{e}, computeBatchChecksum([]*types.Event{e})); err != nil {
			t.Fatal(err)
		}
	}
	wantLast := func(when string, requests int, committed int64) {
		t.Helper()
		if got := client.requests(); len(got) != requests || got[len(got)-1] != committed {
			t.Fatalf("%s: the follower was told %v, want %d requests, the last with %d", when, got, requests, committed)
		}
	}
	idle := func(since time.Duration) {
		f.mu.Lock()
		f.LastAckTS = time.Now().Add(-since).UnixMilli()
		f.mu.Unlock()
		l.announceToIdle()
		waitFor(t, "the announcement", func() bool { f.mu.Lock(); defer f.mu.Unlock(); return f.pendingSends == 0 })
	}

	add(&types.Event{MessageId: "legacy", ScheduleTs: 1})
	wantLast("without term-start records", 1, 0)
	idle(time.Hour)
	wantLast("without term-start records, idle", 1, 0)

	l.SetTermStartFormat(logcontrol.TermStartFormat)
	barrier := logcontrol.NewTermStart(0)
	add(barrier)
	l.SetTermStartOffset(barrier.Offset, 4)
	wantLast("the term's first entry", 2, 0)
	idle(announceIdleAfter / 2)
	wantLast("soon after it", 2, 0)
	idle(announceIdleAfter)
	wantLast("once nothing follows", 3, 2)
	idle(announceIdleAfter)
	wantLast("told already", 3, 2)
	idle(announceAgainAfter)
	wantLast("in case the follower was restarted", 4, 2)

	add(&types.Event{MessageId: "next", ScheduleTs: 1})
	wantLast("with the next entry", 5, 2)
	idle(announceIdleAfter)
	wantLast("idle again", 6, 3)
}
