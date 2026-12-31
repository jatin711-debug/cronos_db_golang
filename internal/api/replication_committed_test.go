package api

import (
	"context"
	"fmt"
	"testing"

	"github.com/jatin711-debug/cronos_db_golang/internal/dedup"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

// A follower records the message IDs of entries that the leader says are
// committed, as far as its log is known to be the leader's.
func TestReplication_FollowerRecordsCommittedIDs(t *testing.T) {
	t.Parallel()
	r := newReplicaLog(t, "node-c")
	send := func(req *types.ReplicationAppendRequest) *types.ReplicationAppendResponse {
		t.Helper()
		resp, err := r.h.Append(context.Background(), req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}
	recorded := func(id string) bool {
		t.Helper()
		outcome, _, found, err := r.p.DedupStore.Outcome(dedup.Key("orders", id))
		if err != nil {
			t.Fatal(err)
		}
		if found && outcome != dedup.Accepted {
			t.Fatalf("%s is recorded with outcome %v", id, outcome)
		}
		return found
	}
	wantThrough := func(when, prefix string, through, last int) {
		t.Helper()
		eventually(t, when, func() bool { return recorded(fmt.Sprintf("%s-%d", prefix, through)) })
		for i := through + 1; i <= last; i++ {
			if recorded(fmt.Sprintf("%s-%d", prefix, i)) {
				t.Fatalf("%s: %s-%d is recorded, which is not known to be committed", when, prefix, i)
			}
		}
	}

	if resp := send(&types.ReplicationAppendRequest{Term: 1, LeaderId: "node-a", Events: entries("a", 1, 0, 9), CommittedEnd: 4}); !resp.GetSuccess() {
		t.Fatal(resp.GetError())
	}
	wantThrough("entries before the commit position", "a", 3, 9)

	// A leader of another term, whose log departs from this one after offset 5.
	// Nothing it says counts before the logs agree.
	probe := &types.ReplicationAppendRequest{Term: 2, LeaderId: "node-b", HasPrevLog: true, PrevLogOffset: 7, PrevLogTerm: 2, LeaderLogEnd: 8, CommittedEnd: 8}
	if resp := send(probe); !resp.GetLogMismatch() {
		t.Fatalf("no mismatch: %+v", resp)
	}
	resend := &types.ReplicationAppendRequest{Term: 2, LeaderId: "node-b", Events: entries("b", 2, 6, 7), HasPrevLog: true, PrevLogOffset: 5, PrevLogTerm: 1, LeaderLogEnd: 8, CommittedEnd: 7}
	if resp := send(resend); !resp.GetSuccess() {
		t.Fatal(resp.GetError())
	}
	wantThrough("entries of the new leader", "b", 6, 7)
	wantThrough("entries both leaders have", "a", 5, 9)

	// Without new entries, a request says that the rest is committed too.
	if resp := send(probe); !resp.GetSuccess() {
		t.Fatal(resp.GetError())
	}
	wantThrough("the last entry", "b", 7, 7)
}
