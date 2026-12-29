package api

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"github.com/jatin711-debug/cronos_db_golang/internal/delivery"
	"github.com/jatin711-debug/cronos_db_golang/internal/partition"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

// standaloneAdmin returns the admin handler of a node without a cluster that
// holds three partitions, with two events in partition 1.
func standaloneAdmin(t *testing.T) (*AdminServiceHandler, *partition.PartitionManager) {
	t.Helper()
	cfg := &types.Config{
		NodeID: "solo", DataDir: t.TempDir(), PartitionCount: 3,
		TickMS: 10, WheelSize: 100, SegmentSizeBytes: 1 << 20, IndexInterval: 1,
		FsyncMode: "periodic", FlushIntervalMS: 100, DedupTTLHours: 1, BloomCapacity: 1000,
		MaxDeliveryCredits: 10, DefaultAckTimeout: 1000,
	}
	pm := partition.NewPartitionManager("solo", cfg)
	t.Cleanup(func() { _ = pm.Close() })
	for id := range int32(3) {
		if err := pm.CreatePartition(id, "orders"); err != nil {
			t.Fatal(err)
		}
	}
	p, err := pm.GetInternalPartition(1)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"a", "b"} {
		if err := p.Wal.AppendEvent(&types.Event{MessageId: id, Topic: "orders", Payload: []byte("payload")}); err != nil {
			t.Fatal(err)
		}
	}
	return NewAdminServiceHandler(pm, nil, nil, "solo", cfg.DataDir, nil, nil), pm
}

// Up to v1.0.0-rc.1 a standalone node reported no partitions, which left the
// dashboard with none to show or to select.
func TestStandaloneTopologyListsPartitions(t *testing.T) {
	h, _ := standaloneAdmin(t)
	topology, err := h.GetClusterTopology(context.Background(), &types.GetClusterTopologyRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if topology.GetTotalPartitions() != 3 || topology.GetLeaderPartitions() != 3 || topology.GetIsClusterMode() {
		t.Fatalf("total %d, led %d, cluster %v; want 3, 3, false",
			topology.GetTotalPartitions(), topology.GetLeaderPartitions(), topology.GetIsClusterMode())
	}
	for i, p := range topology.GetPartitions() {
		if p.GetPartitionId() != int32(i) || p.GetLeaderId() != "solo" || !p.GetLeaderReported() ||
			!slices.Equal(p.GetReplicas(), []string{"solo"}) || !slices.Equal(p.GetIsr(), []string{"solo"}) {
			t.Errorf("partition at %d: %v", i, p)
		}
	}
	if got := topology.GetPartitions()[1].GetLeaderHighWatermark(); got != 1 {
		t.Errorf("high watermark of partition 1 = %d, want 1", got)
	}
}

// The groups of a node were reported with the partition of whichever record
// came first, which changed from call to call, and counted members that a
// killed node had left behind.
func TestListConsumerGroupsMergesPartitions(t *testing.T) {
	h, pm := standaloneAdmin(t)
	for id := range int32(3) {
		p, err := pm.GetInternalPartition(id)
		if err != nil {
			t.Fatal(err)
		}
		if err := p.ConsumerGroup.CreateGroup("billing", "orders", []int32{id}); err != nil {
			t.Fatal(err)
		}
		if err := p.ConsumerGroup.JoinGroup("billing", "left-behind", "", "orders", id); err != nil {
			t.Fatal(err)
		}
		if id == 0 {
			continue // nobody reads partition 0 at the moment
		}
		sub := &delivery.Subscription{ID: fmt.Sprintf("reader-p%d", id), ConsumerGroup: "billing", Topic: "orders", Partition: &types.Partition{ID: id}}
		if err := p.Dispatcher.Subscribe(sub); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = p.Dispatcher.Unsubscribe(sub.ID) })
	}
	resp, err := h.ListConsumerGroups(context.Background(), &types.AdminListConsumerGroupsRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.GetGroups()) != 1 {
		t.Fatalf("groups: %v", resp.GetGroups())
	}
	if g := resp.GetGroups()[0]; !slices.Equal(g.GetPartitions(), []int32{0, 1, 2}) || g.GetMemberCount() != 2 {
		t.Errorf("partitions %v with %d open subscriptions, want [0 1 2] with 2", g.GetPartitions(), g.GetMemberCount())
	}
}

func TestPartitionHealthReportsLogSize(t *testing.T) {
	h, pm := standaloneAdmin(t)
	p, err := pm.GetInternalPartition(1)
	if err != nil {
		t.Fatal(err)
	}
	health, err := h.GetPartitionHealth(context.Background(), &types.PartitionHealth{PartitionId: 1})
	if err != nil {
		t.Fatal(err)
	}
	if want := p.Wal.GetActiveSegment().GetSize(); health.GetDiskUsageBytes() != want || want == 0 {
		t.Errorf("disk usage %d, want %d", health.GetDiskUsageBytes(), want)
	}
	if health.GetFirstOffset() != p.Wal.GetFirstOffset() {
		t.Errorf("first offset %d, want %d", health.GetFirstOffset(), p.Wal.GetFirstOffset())
	}
}
