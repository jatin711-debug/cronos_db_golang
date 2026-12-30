package partition

import (
	"slices"
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

// A leader is connected to its followers before anybody can publish to it. They
// used to be added afterwards, and a publish that came first was refused, or
// waited for whichever follower had been added by then.
func TestPromotion_ConnectsTheFollowersFirst(t *testing.T) {
	pm := NewPartitionManager("n1", &types.Config{
		DataDir: t.TempDir(), PartitionCount: 1, ReplicationFactor: 3, MinInSyncReplicas: 2, TickMS: 10, WheelSize: 100,
		SegmentSizeBytes: 1 << 20, IndexInterval: 1, FsyncMode: "batch", FlushIntervalMS: 100, BloomCapacity: 1000,
	})
	defer pm.StopPartition(0)
	p, err := pm.GetOrCreateInternalPartition(0, "t")
	if err != nil {
		t.Fatal(err)
	}
	followers := map[string]string{"n2": "127.0.0.1:1", "n3": "127.0.0.1:2"}
	promoted := make(chan error, 1)
	go func() { promoted <- pm.PromoteWithFollowers(0, 3, followers) }()
	deadline := time.Now().Add(20 * time.Second)
	for !p.IsLeader() {
		if time.Now().After(deadline) {
			t.Fatal("not promoted")
		}
	}
	ids := p.ReplicationLeader().FollowerIDs()
	slices.Sort(ids)
	if !slices.Equal(ids, []string{"n2", "n3"}) {
		t.Fatalf("the partition takes publishes with followers %v", ids)
	}
	if err := <-promoted; err != nil {
		t.Fatal(err)
	}
	// Promoted again at a later epoch, as every reconciliation does.
	if err := pm.PromoteWithFollowers(0, 4, followers); err != nil {
		t.Fatal(err)
	}
	if n := len(p.ReplicationLeader().FollowerIDs()); n != 2 {
		t.Fatalf("%d followers after the second promotion", n)
	}
}
