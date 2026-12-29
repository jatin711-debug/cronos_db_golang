package partition

import (
	"testing"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

// A group's lag is what the log holds that the group has not finished with. A
// committed offset is the next one the group needs, and used to be taken for
// the last one it has: every group that had committed was reported one event
// less behind than it was, and one event behind was reported as none.
func TestConsumerLagCountsWhatIsLeft(t *testing.T) {
	pm := NewPartitionManager("node-a", &types.Config{
		DataDir: t.TempDir(), PartitionCount: 1, FsyncMode: "periodic", FlushIntervalMS: 10,
		TickMS: 10, WheelSize: 64, DedupTTLHours: 1, BloomCapacity: 1000, ReplicationFactor: 1,
	})
	defer pm.Close()
	if err := pm.CreatePartition(0, "orders"); err != nil {
		t.Fatal(err)
	}
	p, err := pm.GetInternalPartition(0)
	if err != nil {
		t.Fatal(err)
	}
	if lag := p.ConsumerLag(-1); lag != 0 {
		t.Errorf("lag on an empty log = %d, want 0", lag)
	}
	for _, id := range []string{"a", "b", "c"} {
		if err := p.Wal.AppendEvent(&types.Event{MessageId: id, Topic: "orders", ScheduleTs: 1, Payload: []byte("x")}); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct{ committed, want int64 }{
		{-1, 3}, // nothing committed
		{0, 3},
		{1, 2},
		{2, 1},
		{3, 0}, // everything
		{9, 0}, // ahead of this replica's log
	} {
		if lag := p.ConsumerLag(tc.committed); lag != tc.want {
			t.Errorf("lag with offset %d committed = %d, want %d", tc.committed, lag, tc.want)
		}
	}
}
