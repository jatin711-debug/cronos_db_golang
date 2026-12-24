package replication

import (
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/internal/storage"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

// reportedLag returns the replication lag gauges of a partition by follower.
func reportedLag(t *testing.T, partition string) map[string]float64 {
	t.Helper()
	ch := make(chan prometheus.Metric, 1024)
	replicationLag.Collect(ch)
	close(ch)
	lag := map[string]float64{}
	for metric := range ch {
		var m dto.Metric
		if err := metric.Write(&m); err != nil {
			t.Fatal(err)
		}
		labels := map[string]string{}
		for _, label := range m.GetLabel() {
			labels[label.GetName()] = label.GetValue()
		}
		if labels["partition"] == partition {
			lag[labels["follower"]] = m.GetGauge().GetValue()
		}
	}
	return lag
}

// The lag of a follower that no longer answers grows with the leader's log. It
// used to be updated by the follower's answers only, and so stayed what it was
// when the follower went away. A node that stops leading reports none: what it
// last knew would stay on show beside what the new leader reports.
func TestReplicationLagOfASilentFollowerGrows(t *testing.T) {
	const partition = 4711
	wal, err := storage.NewWAL(t.TempDir(), partition, &storage.WALConfig{SegmentSizeBytes: 1 << 20, IndexInterval: 1, FsyncMode: "batch"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer wal.Close()
	l := NewLeader(partition, 100, 5*time.Millisecond, wal, 1, "leader", nil)
	defer l.Stop()
	if err := wal.AppendBatch(batchAt(0, 10)); err != nil {
		t.Fatal(err)
	}
	l.followers["silent"] = &FollowerInfo{ID: "silent", HighWatermark: 9}
	l.followers["dropped"] = &FollowerInfo{ID: "dropped", HighWatermark: 4}
	l.reportLag()
	if got := reportedLag(t, "4711"); got["silent"] != 0 || got["dropped"] != 5 {
		t.Fatalf("lag = %v, want silent 0 and dropped 5", got)
	}

	if err := wal.AppendBatch(batchAt(10, 20)); err != nil {
		t.Fatal(err)
	}
	l.Start()
	deadline := time.Now().Add(20 * time.Second)
	for reportedLag(t, "4711")["silent"] != 20 {
		if time.Now().After(deadline) {
			t.Fatalf("lag = %v, want 20 for the follower that does not answer", reportedLag(t, "4711"))
		}
		time.Sleep(5 * time.Millisecond)
	}
	if err := l.RemoveFollower("dropped"); err != nil {
		t.Fatal(err)
	}
	if _, reported := reportedLag(t, "4711")["dropped"]; reported {
		t.Error("the lag of a follower that was removed is still reported")
	}
	l.Stop()
	if got := reportedLag(t, "4711"); len(got) != 0 {
		t.Errorf("a leader that stopped still reports lag: %v", got)
	}
}
