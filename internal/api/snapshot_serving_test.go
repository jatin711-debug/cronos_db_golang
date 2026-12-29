package api

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/internal/partition"
	"github.com/jatin711-debug/cronos_db_golang/internal/storage"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"

	"google.golang.org/grpc"
)

// heldSnapshots serves snapshots from a real replication handler and stops
// each before the first thing it sends, until it is told to go on.
type heldSnapshots struct {
	types.ReplicationServiceServer
	reached chan struct{}
	resume  chan struct{}
	release func()
}

// holdSnapshots holds the snapshots source sends. A partition is not closed
// while one is being sent, so call it after the replicas of the test are set
// up: they are closed only once the snapshot has been let go.
func holdSnapshots(t *testing.T, source *replicaLog) *heldSnapshots {
	held := &heldSnapshots{ReplicationServiceServer: source.h, reached: make(chan struct{}), resume: make(chan struct{})}
	held.release = sync.OnceFunc(func() { close(held.resume) })
	t.Cleanup(held.release)
	return held
}

func (s *heldSnapshots) Snapshot(req *types.ReplicationSnapshotRequest, stream grpc.ServerStreamingServer[types.ReplicationSnapshotChunk]) error {
	return s.ReplicationServiceServer.Snapshot(req, &heldSnapshotStream{ServerStreamingServer: stream, held: s})
}

type heldSnapshotStream struct {
	grpc.ServerStreamingServer[types.ReplicationSnapshotChunk]
	held *heldSnapshots
	sent bool
}

func (s *heldSnapshotStream) Send(chunk *types.ReplicationSnapshotChunk) error {
	if !s.sent {
		s.sent = true
		close(s.held.reached)
		<-s.held.resume
	}
	return s.ServerStreamingServer.Send(chunk)
}

// largeEntries are entries big enough that a few of them fill a segment.
func largeEntries(tag string, term, from, to int64) []*types.Event {
	events := entries(tag, term, from, to)
	for _, event := range events {
		event.Payload = make([]byte, 128<<10)
	}
	return events
}

// A node that sends another a snapshot of a partition goes on with the
// partition: it sends the files of its own log, as they were when the log was
// cut, instead of copying them all first with the lock held that every publish
// and every promotion takes. What it appends and removes meanwhile does not
// change what the other node gets, and nothing is left behind.
func TestSnapshot_IsServedFromTheLogsOwnFiles(t *testing.T) {
	source := newReplicaLog(t, "node-a")
	const last = 39
	for from := int64(0); from <= last; from += 5 {
		if resp := source.send("node-c", 3, largeEntries("a", 3, from, from+4)); !resp.GetSuccess() {
			t.Fatalf("setup: %s", resp.GetError())
		}
	}
	want := describe(source.log())

	replica := newReplicaLog(t, "node-b")
	held := holdSnapshots(t, source)
	addr := serveReplicationService(t, held)
	installed := make(chan error, 1)
	go func() { installed <- replica.pm.SyncPartitionFromLeader(0, addr) }()
	select {
	case <-held.reached:
	case err := <-installed:
		t.Fatalf("the transfer ended before it began: %v", err)
	case <-time.After(20 * time.Second):
		t.Fatal("the transfer did not begin")
	}

	serving := filepath.Join(source.p.DataDir, storage.ServedSnapshotDir)
	segments, err := filepath.Glob(filepath.Join(serving, "*", "segments", "*.log"))
	if err != nil || len(segments) < 3 {
		t.Fatalf("the node serves %d segment files from %s (%v), want its log's", len(segments), serving, err)
	}
	for _, path := range segments {
		own, ownErr := os.Stat(filepath.Join(source.p.DataDir, "segments", filepath.Base(path)))
		served, err := os.Stat(path)
		if err != nil || ownErr != nil || !os.SameFile(own, served) {
			t.Fatalf("%s is a copy (%v, %v)", path, err, ownErr)
		}
	}

	// The log goes on: it takes entries, and lets the oldest go.
	if resp := source.send("node-c", 3, largeEntries("a", 3, last+1, last+20)); !resp.GetSuccess() {
		t.Fatalf("append while a snapshot is sent: %s", resp.GetError())
	}
	if dropped, err := source.p.Wal.DropBelow(last); err != nil || dropped == 0 {
		t.Fatalf("retention while a snapshot is sent: %d segments removed, %v", dropped, err)
	}

	held.release()
	if err := <-installed; err != nil {
		t.Fatalf("install the snapshot: %v", err)
	}
	if got := describe(replica.log()); got != want {
		t.Fatalf("the snapshot is not the log as it was cut:\n got %s\nwant %s", got, want)
	}
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		left, err := os.ReadDir(serving)
		if err == nil && len(left) == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("left in %s after the transfer: %v (%v)", serving, left, err)
		}
	}
}

// A replica that sends a snapshot and has to discard the end of its log
// meanwhile, because a new leader does not have it, does not complete the
// snapshot. The other node keeps the log it has and asks again.
func TestSnapshot_OfALogThatIsCutShortIsNotCompleted(t *testing.T) {
	source := newReplicaLog(t, "node-a")
	if resp := source.send("node-c", 3, largeEntries("a", 3, 0, 3)); !resp.GetSuccess() {
		t.Fatalf("setup: %s", resp.GetError())
	}
	replica := newReplicaLog(t, "node-b")
	if resp := replica.send("node-c", 3, largeEntries("a", 3, 0, 1)); !resp.GetSuccess() {
		t.Fatalf("setup: %s", resp.GetError())
	}
	want := describe(replica.log())

	held := holdSnapshots(t, source)
	addr := serveReplicationService(t, held)
	installed := make(chan error, 1)
	go func() { installed <- replica.pm.SyncPartitionFromLeader(0, addr) }()
	<-held.reached
	if resp := source.sendAfter("node-d", 4, 3, entries("d", 4, 2, 9)); !resp.GetSuccess() {
		t.Fatalf("append of the new leader: %+v", resp)
	}
	held.release()
	if err := <-installed; err == nil {
		t.Fatalf("a snapshot of a log that was cut short meanwhile was installed: %s", describe(replica.log()))
	}
	if got := describe(replica.log()); got != want {
		t.Fatalf("the refused snapshot changed the log:\n got %s\nwant %s", got, want)
	}
}

// What a crash leaves of a transfer is removed when the partition opens again.
func TestSnapshot_LeftoversOfATransferAreRemovedAtStart(t *testing.T) {
	dataDir := t.TempDir()
	serving := filepath.Join(dataDir, "partitions", "0", storage.ServedSnapshotDir)
	left := filepath.Join(serving, "snapshot-1", "segments")
	if err := os.MkdirAll(left, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(left, fmt.Sprintf("%020d.log", 0)), []byte("left"), 0o600); err != nil {
		t.Fatal(err)
	}
	pm := partition.NewPartitionManager("node-a", &types.Config{DataDir: dataDir, PartitionCount: 1, ReplicationFactor: 3, MinInSyncReplicas: 2, TickMS: 10, WheelSize: 100, SegmentSizeBytes: 1 << 20, IndexInterval: 1, FsyncMode: "periodic", FlushIntervalMS: 50, DedupTTLHours: 24, BloomCapacity: 1000})
	t.Cleanup(func() { pm.Close() })
	if err := pm.CreatePartition(0, "orders"); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(serving); !os.IsNotExist(err) {
		t.Fatalf("%s is still there after a start (%v)", left, err)
	}
}

// A node that is shut down while it copies a partition from another stops at
// once. The copy may take minutes; the partition cannot be closed while it
// runs, and the process was killed when its time to stop ran out.
func TestSnapshot_ACopyEndsWhenTheNodeStops(t *testing.T) {
	source := newReplicaLog(t, "node-a")
	if resp := source.send("node-c", 3, entries("a", 3, 0, 9)); !resp.GetSuccess() {
		t.Fatalf("setup: %s", resp.GetError())
	}
	replica := newReplicaLog(t, "node-b")
	held := holdSnapshots(t, source)
	addr := serveReplicationService(t, held)
	copied := make(chan error, 1)
	go func() { copied <- replica.pm.SyncPartitionFromLeader(0, addr) }()
	<-held.reached

	closed := make(chan error, 1)
	go func() { closed <- replica.pm.Close() }()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatalf("close: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the node does not stop while it copies a partition")
	}
	if err := <-copied; err == nil {
		t.Fatal("a copy that was broken off reported success")
	}
	// Nor does it begin another.
	if err := replica.pm.SyncPartitionFromLeader(0, addr); err == nil || !strings.Contains(err.Error(), "closing") {
		t.Fatalf("a copy after the node has stopped: %v", err)
	}
}
