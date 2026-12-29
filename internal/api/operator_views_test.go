package api

import (
	"net/http"
	"testing"

	"google.golang.org/grpc/codes"
)

type laggingLeader struct {
	end     int64
	offsets map[string]int64
	inSync  []string
}

func (l laggingLeader) LogEnd() int64                        { return l.end }
func (l laggingLeader) GetFollowerOffsets() map[string]int64 { return l.offsets }
func (l laggingLeader) GetInSyncReplicas() []string          { return l.inSync }

// Followers are measured against the leader's log. Measured against the
// slowest follower in sync, as they were, none is behind once none is in sync,
// which is when an operator looks.
func TestReplicationLagIsMeasuredAgainstTheLeadersLog(t *testing.T) {
	resp := buildLagResponse(3, laggingLeader{end: 99, offsets: map[string]int64{"node-2": 40, "node-3": 99}, inSync: []string{"node-1"}})
	if resp.GetLeaderHighWatermark() != 99 {
		t.Errorf("leader's log ends at %d, want 99", resp.GetLeaderHighWatermark())
	}
	want := map[string]int64{"node-2": 59, "node-3": 0}
	if len(resp.GetFollowers()) != len(want) {
		t.Fatalf("%d followers, want %d", len(resp.GetFollowers()), len(want))
	}
	for _, f := range resp.GetFollowers() {
		if f.GetLagEvents() != want[f.GetFollowerId()] {
			t.Errorf("%s is %d behind, want %d", f.GetFollowerId(), f.GetLagEvents(), want[f.GetFollowerId()])
		}
	}
}

// "Try again" is not a fault of the server: a script and a proxy tell the two
// apart by the status.
func TestUnavailableIsServiceUnavailableOverHTTP(t *testing.T) {
	if got := grpcCodeToHTTP(codes.Unavailable); got != http.StatusServiceUnavailable {
		t.Errorf("Unavailable is answered with %d, want %d", got, http.StatusServiceUnavailable)
	}
}
