package api

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jatin711-debug/cronos_db_golang/internal/partition"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"google.golang.org/grpc/codes"
)

// A replicated partition that does not lead must refuse Snapshot requests so a
// follower or demoted node cannot stream a stale/divergent log as an authoritative
// snapshot.
func TestSnapshot_ReplicatedNonLeaderRefusesSnapshot(t *testing.T) {
	r := newReplicaLog(t, "node-b")
	if resp := r.send("node-a", 3, entries("a", 3, 0, 4)); !resp.GetSuccess() {
		t.Fatalf("append setup: %s", resp.GetError())
	}

	stream := &mockReplicationSnapshotStream{ctx: context.Background()}
	err := r.h.Snapshot(&types.ReplicationSnapshotRequest{PartitionId: 0, SupportsDeadLetters: true}, stream)
	wantCode(t, err, codes.FailedPrecondition, "non-leader snapshot request")
	if len(stream.chunks) != 0 {
		t.Fatalf("non-leader sent %d snapshot chunks before refusing", len(stream.chunks))
	}

	// Promote and then demote: a demoted leader must also refuse Snapshot.
	if err := r.pm.PromoteToLeader(0, 4); err != nil {
		t.Fatal(err)
	}
	if err := r.pm.DemoteFromLeader(0); err != nil {
		t.Fatal(err)
	}
	stream = &mockReplicationSnapshotStream{ctx: context.Background()}
	err = r.h.Snapshot(&types.ReplicationSnapshotRequest{PartitionId: 0, SupportsDeadLetters: true}, stream)
	wantCode(t, err, codes.FailedPrecondition, "demoted leader snapshot request")
}

// SyncPartitionFromLeader must refuse to install a snapshot over a partition
// currently led by this node.
func TestSnapshot_LeaderRefusesSyncPartitionFromLeader(t *testing.T) {
	source := newReplicaLog(t, "node-a")
	if err := source.pm.PromoteToLeader(0, 2); err != nil {
		t.Fatal(err)
	}
	if err := source.p.Wal.AppendBatch(orders("src", 3)); err != nil {
		t.Fatal(err)
	}

	leader := newReplicaLog(t, "node-b")
	if err := leader.pm.PromoteToLeader(0, 3); err != nil {
		t.Fatal(err)
	}
	if err := leader.p.Wal.AppendBatch(orders("local", 5)); err != nil {
		t.Fatal(err)
	}

	err := leader.pm.SyncPartitionFromLeader(0, source.serveReplication())
	if err == nil || !strings.Contains(err.Error(), "led by this node") {
		t.Fatalf("leader accepted SyncPartitionFromLeader: %v", err)
	}
	if got := len(leader.log()); got != 5 {
		t.Fatalf("leader log altered after refused snapshot: got %d entries, want 5", got)
	}
}

// A follower that already holds offsets at epoch E must refuse a same-epoch
// snapshot that ends at an earlier offset rather than rewinding its WAL.
func TestSnapshot_SameEpochOlderOffsetIsRefused(t *testing.T) {
	source := newReplicaLog(t, "node-a")
	if err := source.pm.PromoteToLeader(0, 4); err != nil {
		t.Fatal(err)
	}
	if err := source.p.Wal.AppendBatch(orders("snap", 3)); err != nil {
		t.Fatal(err)
	}

	replica := newReplicaLog(t, "node-b")
	if resp := replica.send("node-a", 4, entries("live", 4, 0, 9)); !resp.GetSuccess() {
		t.Fatalf("setup append: %s", resp.GetError())
	}

	err := replica.pm.SyncPartitionFromLeader(0, source.serveReplication())
	if err == nil || !strings.Contains(err.Error(), "behind local offset") {
		t.Fatalf("same-epoch snapshot with older LastOffset was not refused: %v", err)
	}
	if got := len(replica.log()); got != 10 {
		t.Fatalf("replica log rewound to %d entries, want 10", got)
	}
}

// If a node crashes after swapping a higher-term WAL onto disk but before
// persisting epoch.json, reopening the replicated partition must raise its
// durable epoch to the WAL's last entry term so older leaders remain fenced.
func TestPartitionReopen_ReconcilesStaleEpochFromWALTerm(t *testing.T) {
	dir := t.TempDir()
	cfg := func() *types.Config {
		return &types.Config{
			DataDir:           dir,
			PartitionCount:    1,
			ReplicationFactor: 3,
			MinInSyncReplicas: 2,
			TickMS:            10,
			WheelSize:         100,
			SegmentSizeBytes:  1 << 20,
			IndexInterval:     1,
			FsyncMode:         "batch",
			FlushIntervalMS:   50,
			DedupTTLHours:     24,
			BloomCapacity:     1000,
		}
	}

	pm1 := partition.NewPartitionManager("node-b", cfg())
	if err := pm1.CreatePartition(0, "orders"); err != nil {
		t.Fatal(err)
	}
	h1 := NewReplicationServiceHandler(pm1)
	resp, err := h1.Append(context.Background(), &types.ReplicationAppendRequest{
		PartitionId: 0,
		Term:        7,
		LeaderId:    "node-a",
		Events:      entries("e7", 7, 0, 3),
	})
	if err != nil || !resp.GetSuccess() {
		t.Fatalf("append term 7: %v %+v", err, resp)
	}
	pm1.Close()

	// Simulate a crash before PersistEpoch by regressing epoch.json back to 2.
	epochPath := filepath.Join(dir, "partitions", "0", "epoch.json")
	staleEpoch, _ := json.Marshal(struct {
		Epoch int64 `json:"epoch"`
	}{Epoch: 2})
	if err := os.WriteFile(epochPath, staleEpoch, 0644); err != nil {
		t.Fatal(err)
	}

	pm2 := partition.NewPartitionManager("node-b", cfg())
	defer pm2.Close()
	if err := pm2.CreatePartition(0, "orders"); err != nil {
		t.Fatalf("reopen partition: %v", err)
	}
	p2, err := pm2.GetInternalPartition(0)
	if err != nil {
		t.Fatal(err)
	}
	if got := p2.Epoch(); got != 7 {
		t.Fatalf("reopened partition epoch = %d, want reconciled WAL term 7", got)
	}
	h2 := NewReplicationServiceHandler(pm2)
	staleResp, err := h2.Append(context.Background(), &types.ReplicationAppendRequest{
		PartitionId: 0,
		Term:        5,
		LeaderId:    "node-old",
		Events:      entries("old", 5, 4, 4),
	})
	if err != nil {
		t.Fatalf("stale append returned transport error: %v", err)
	}
	if staleResp.GetSuccess() {
		t.Fatal("reopened partition accepted an append from stale term 5 after holding term 7 WAL entries")
	}
}
