package cluster

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/raft"
)

// The fixtures' store keeps schemas as the Raft node does.
func (s *fsmStore) HasSchemas() bool                              { return s.fsm.HasSchemas() }
func (s *fsmStore) SchemaTopic(topic string) (TopicSchemas, bool) { return s.fsm.SchemaTopic(topic) }
func (s *fsmStore) SchemaTopics() []TopicSchemas                  { return s.fsm.SchemaTopics() }
func (s *fsmStore) SchemaIndex() uint64                           { return s.fsm.SchemaIndex() }
func (s *fsmStore) AppliedIndex() uint64                          { return uint64(s.proposals) }

func (s *fsmStore) ProposeSchemaAppend(req SchemaAppend) (uint64, error) {
	payload, _ := json.Marshal(req)
	return s.applySchema(Command{Type: CommandTypeAppendSchemas, Payload: payload})
}

func (s *fsmStore) ProposeSchemaCompatibility(topic, mode string) (uint64, error) {
	payload, _ := json.Marshal(schemaCompatibility{Topic: topic, Mode: mode})
	return s.applySchema(Command{Type: CommandTypeSetSchemaCompatibility, Payload: payload})
}

func (s *fsmStore) applySchema(cmd Command) (uint64, error) {
	if !s.leader {
		return 0, errors.New("not leader")
	}
	s.proposals++
	data, _ := json.Marshal(cmd)
	if err, ok := s.fsm.Apply(&raft.Log{Data: data}).(error); ok && err != nil {
		return 0, err
	}
	return uint64(s.proposals), nil
}

func applySchemaAppend(t *testing.T, fsm *ClusterFSM, req SchemaAppend) error {
	t.Helper()
	payload, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	data, _ := json.Marshal(Command{Type: CommandTypeAppendSchemas, Payload: payload})
	if err, ok := fsm.Apply(&raft.Log{Data: data}).(error); ok {
		return err
	}
	return nil
}

func version(n int, def string) SchemaVersion {
	return SchemaVersion{Version: n, Type: "json", Definition: def, Hash: uint64(1000 + n)}
}

// An append applies only to the state of the topic it was checked against:
// every node decides the same, whatever its build makes of the definitions.
func TestFSM_SchemaAppendAppliesOnlyToTheStateItWasCheckedAgainst(t *testing.T) {
	fsm := NewClusterFSM()
	if err := applySchemaAppend(t, fsm, SchemaAppend{Topic: "orders", Versions: []SchemaVersion{version(1, `{"type":"object"}`)}}); err != nil {
		t.Fatal(err)
	}

	for name, req := range map[string]SchemaAppend{
		"checked against no version":         {Topic: "orders", Versions: []SchemaVersion{version(2, "{}")}},
		"checked against another definition": {Topic: "orders", BaseVersion: 1, BaseHash: 7, Versions: []SchemaVersion{version(2, "{}")}},
		"checked against another mode":       {Topic: "orders", BaseVersion: 1, BaseHash: 1001, BaseCompatibility: "NONE", Versions: []SchemaVersion{version(2, "{}")}},
	} {
		if err := applySchemaAppend(t, fsm, req); !errors.Is(err, ErrSchemaConflict) {
			t.Fatalf("%s: err = %v, want ErrSchemaConflict", name, err)
		}
	}
	for name, req := range map[string]SchemaAppend{
		"no topic":                     {Versions: []SchemaVersion{version(1, "{}")}},
		"nothing to add":               {Topic: "orders", BaseVersion: 1, BaseHash: 1001},
		"a version that does not rise": {Topic: "orders", BaseVersion: 1, BaseHash: 1001, Versions: []SchemaVersion{version(1, "{}")}},
		"an empty definition":          {Topic: "orders", BaseVersion: 1, BaseHash: 1001, Versions: []SchemaVersion{version(2, " ")}},
	} {
		if err := applySchemaAppend(t, fsm, req); err == nil || errors.Is(err, ErrSchemaConflict) {
			t.Fatalf("%s: err = %v, want a refusal", name, err)
		}
	}
	if got, _ := fsm.SchemaTopic("orders"); len(got.Versions) != 1 || got.Compatibility != "" {
		t.Fatalf("refused appends changed the topic: %+v", got)
	}

	// Gaps are allowed: an import carries what a node held, which may have them.
	if err := applySchemaAppend(t, fsm, SchemaAppend{Topic: "orders", BaseVersion: 1, BaseHash: 1001,
		Versions: []SchemaVersion{version(2, "{}"), version(4, `{"type":"object"}`)}, Compatibility: "FULL"}); err != nil {
		t.Fatal(err)
	}
	if err := applySchemaAppend(t, fsm, SchemaAppend{Topic: "orders", BaseVersion: 4, BaseHash: 1004, BaseCompatibility: "FULL", Compatibility: "NONE"}); err != nil {
		t.Fatalf("an append that only sets the mode: %v", err)
	}
	got, ok := fsm.SchemaTopic("orders")
	if !ok || got.Compatibility != "NONE" {
		t.Fatalf("topic = %+v, want mode NONE", got)
	}
	if v, h := got.Latest(); v != 4 || h != 1004 || len(got.Versions) != 3 {
		t.Fatalf("topic holds %+v, want versions 1, 2 and 4", got.Versions)
	}
}

// The schemas are part of the snapshot, which an older build reads as before,
// and a snapshot an older build wrote restores with none.
func TestFSM_SchemasSurviveSnapshotsBothWays(t *testing.T) {
	fsm := NewClusterFSM()
	fsm.state.Partitions[3] = &PartitionInfo{ID: 3, LeaderID: "a", Epoch: 9}
	if err := applySchemaAppend(t, fsm, SchemaAppend{Topic: "orders", Versions: []SchemaVersion{version(1, "{}")}, Compatibility: "FULL"}); err != nil {
		t.Fatal(err)
	}
	payload, _ := json.Marshal(schemaCompatibility{Topic: "users", Mode: "NONE"})
	data, _ := json.Marshal(Command{Type: CommandTypeSetSchemaCompatibility, Payload: payload})
	if err, ok := fsm.Apply(&raft.Log{Data: data}).(error); ok && err != nil {
		t.Fatal(err)
	}

	snap, err := fsm.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if err := snap.(*FSMSnapshot).Persist(&bufferSink{Buffer: &buf}); err != nil {
		t.Fatal(err)
	}
	raw := buf.Bytes()

	var older ClusterState
	if err := json.Unmarshal(raw, &older); err != nil || older.Partitions[3] == nil || older.Partitions[3].Epoch != 9 {
		t.Fatalf("an older build reads the snapshot as %+v (err %v)", older.Partitions, err)
	}

	restored := NewClusterFSM()
	var reported []TopicSchemas
	restored.SetOnSchemaChange(func(topics []TopicSchemas) { reported = append(reported, topics...) })
	if err := restored.Restore(io.NopCloser(bytes.NewReader(raw))); err != nil {
		t.Fatal(err)
	}
	if got, _ := restored.SchemaTopic("orders"); got.Topic != "orders" || got.Compatibility != "FULL" || len(got.Versions) != 1 || got.Versions[0].Definition != "{}" {
		t.Fatalf("restored orders = %+v", got)
	}
	if got, _ := restored.SchemaTopic("users"); got.Compatibility != "NONE" || len(got.Versions) != 0 {
		t.Fatalf("restored users = %+v", got)
	}
	if len(reported) != 2 || reported[0].Topic != "orders" || reported[1].Topic != "users" {
		t.Fatalf("the restore reported %+v, want both topics in order", reported)
	}

	fromOlder, _ := json.Marshal(&ClusterState{Partitions: map[int32]*PartitionInfo{3: {ID: 3, Epoch: 9}}})
	if err := restored.Restore(io.NopCloser(bytes.NewReader(fromOlder))); err != nil {
		t.Fatal(err)
	}
	if restored.HasSchemas() {
		t.Fatal("a snapshot without schemas left schemas in place")
	}
	if info, ok := restored.Partition(3); !ok || info.Epoch != 9 {
		t.Fatalf("partition 3 = %+v after restoring an older snapshot", info)
	}
}

// The listener hears first of what the metadata holds when it is set, then
// of each change, in the order applied.
func TestFSM_SchemaListenerHearsWhatIsHeldThenEachChange(t *testing.T) {
	fsm := NewClusterFSM()
	for _, topic := range []string{"b", "a"} {
		if err := applySchemaAppend(t, fsm, SchemaAppend{Topic: topic, Versions: []SchemaVersion{version(1, "{}")}}); err != nil {
			t.Fatal(err)
		}
	}
	var (
		mu    sync.Mutex
		heard [][]string
	)
	fsm.SetOnSchemaChange(func(topics []TopicSchemas) {
		mu.Lock()
		defer mu.Unlock()
		var names []string
		for _, t := range topics {
			names = append(names, t.Topic)
		}
		heard = append(heard, names)
	})
	if err := applySchemaAppend(t, fsm, SchemaAppend{Topic: "a", BaseVersion: 1, BaseHash: 1001, Versions: []SchemaVersion{version(2, "{}")}}); err != nil {
		t.Fatal(err)
	}
	if err := applySchemaAppend(t, fsm, SchemaAppend{Topic: "a", Versions: []SchemaVersion{version(1, "{}")}}); err == nil {
		t.Fatal("a stale append was applied")
	}
	mu.Lock()
	defer mu.Unlock()
	if got := strings.Join(joinEach(heard), " | "); got != "a,b | a" {
		t.Fatalf("heard %q, want %q", got, "a,b | a")
	}
}

func joinEach(lists [][]string) []string {
	out := make([]string, 0, len(lists))
	for _, l := range lists {
		out = append(out, strings.Join(l, ","))
	}
	return out
}

// The first schema is committed only when every Raft voter is up and keeps
// schemas: one that does not would leave them out of its snapshots. From then
// on the cluster holds schemas, admits only voters that keep them, and takes
// changes with a majority alone.
func TestSchemaWrites_FirstNeedsEveryVoterThenTheRequirementStays(t *testing.T) {
	f := newLeadershipFixture(t, "a", "a", 3, 2, "a", "b", "c")
	f.store.voters = []string{"a", "b", "c", "d"}
	f.advertise([]string{CapabilitySchemaRegistry}, "a", "b")
	f.advertise([]string{CapabilityTermStart}, "c")

	_, err := f.manager.ProposeSchemaAppend(SchemaAppend{Topic: "orders", Versions: []SchemaVersion{version(1, "{}")}})
	if !errors.Is(err, ErrSchemaRegistryUnsupported) || !strings.Contains(err.Error(), "c runs a build without it") || !strings.Contains(err.Error(), "d is not reachable") {
		t.Fatalf("err = %v, want a refusal naming c and d", err)
	}
	if f.store.HasSchemas() {
		t.Fatal("a refused schema was committed")
	}
	if !f.manager.admitsVoter(&Node{ID: "legacy"}) {
		t.Fatal("a cluster without schemas refused a voter that does not keep them")
	}

	f.store.voters = []string{"a", "b", "c"}
	f.advertise([]string{CapabilityTermStart, CapabilitySchemaRegistry}, "c")
	index, err := f.manager.ProposeSchemaAppend(SchemaAppend{Topic: "orders", Versions: []SchemaVersion{version(1, "{}")}})
	if err != nil || index == 0 {
		t.Fatalf("index %d, err %v once every voter keeps schemas", index, err)
	}

	delete(f.membership.nodes, "c") // down
	if _, err := f.manager.ProposeSchemaCompatibility("orders", "FULL"); err != nil {
		t.Fatalf("a change once the cluster holds schemas, with a voter down: %v", err)
	}
	if f.manager.admitsVoter(&Node{ID: "legacy"}) {
		t.Fatal("a voter that does not keep schemas was admitted to a cluster that holds some")
	}
	if !f.manager.admitsVoter(&Node{ID: "e", Capabilities: []string{CapabilitySchemaRegistry}}) {
		t.Fatal("a voter that keeps schemas was refused")
	}

	f.store.leader = false
	if _, err := f.manager.ProposeSchemaAppend(SchemaAppend{Topic: "orders", BaseVersion: 1, BaseHash: 1001, Versions: []SchemaVersion{version(2, "{}")}}); !errors.Is(err, ErrNotCoordinator) {
		t.Fatalf("err = %v on a node that does not lead Raft, want ErrNotCoordinator", err)
	}
}

// Through Raft: a follower applies the schemas the leader commits, and has
// them at its next start from its own snapshot, before it hears from anyone.
func TestRaft_SchemasReplicateAndSurviveARestart(t *testing.T) {
	leader := plainRaft(t, "node-a", freeAddr(t), t.TempDir())
	defer func() { _ = leader.Shutdown() }()
	followerAddr, followerDir := freeAddr(t), t.TempDir()
	follower := plainRaft(t, "node-b", followerAddr, followerDir)
	followerShutDown := false
	defer func() {
		if !followerShutDown {
			_ = follower.Shutdown()
		}
	}()
	if err := leader.Bootstrap(); err != nil {
		t.Fatal(err)
	}
	if err := leader.WaitForLeader(15 * time.Second); err != nil {
		t.Fatal(err)
	}
	if err := leader.Join("node-b", followerAddr); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the leader's metadata is current", leader.MetadataCurrent)

	var (
		mu    sync.Mutex
		heard []TopicSchemas
	)
	follower.SetOnSchemaChange(func(topics []TopicSchemas) {
		mu.Lock()
		heard = append(heard, topics...)
		mu.Unlock()
	})
	index, err := leader.ProposeSchemaAppend(SchemaAppend{Topic: "orders", Versions: []SchemaVersion{version(1, `{"type":"object"}`)}, Compatibility: "FULL"})
	if err != nil || index == 0 {
		t.Fatalf("index %d, err %v", index, err)
	}
	if _, err := leader.ProposeSchemaAppend(SchemaAppend{Topic: "orders", Versions: []SchemaVersion{version(1, "{}")}}); !errors.Is(err, ErrSchemaConflict) {
		t.Fatalf("a stale append through Raft: err = %v, want ErrSchemaConflict", err)
	}
	eventually(t, "the follower applied the schema", func() bool { return follower.AppliedIndex() >= index })
	if got, ok := follower.SchemaTopic("orders"); !ok || got.Compatibility != "FULL" || len(got.Versions) != 1 {
		t.Fatalf("the follower holds %+v", got)
	}
	mu.Lock()
	if len(heard) != 1 || heard[0].Topic != "orders" {
		t.Fatalf("the follower's listener heard %+v", heard)
	}
	mu.Unlock()

	followerShutDown = true
	if err := follower.Shutdown(); err != nil { // takes a snapshot
		t.Fatal(err)
	}
	again := plainRaft(t, "node-b", followerAddr, followerDir)
	defer func() { _ = again.Shutdown() }()
	if got, ok := again.SchemaTopic("orders"); !ok || got.Compatibility != "FULL" || len(got.Versions) != 1 {
		t.Fatalf("after a restart, before hearing from the leader, the follower holds %+v (found=%v)", got, ok)
	}
}

// The index a node reports with a topic covers what it read of the topic,
// changes of others included, and survives a snapshot. A refused change does
// not move it.
func TestFSM_SchemaIndexCoversTheLastChange(t *testing.T) {
	fsm := NewClusterFSM()
	apply := func(index uint64, cmdType CommandType, payload any) {
		t.Helper()
		raw, _ := json.Marshal(payload)
		data, _ := json.Marshal(Command{Type: cmdType, Payload: raw})
		fsm.Apply(&raft.Log{Index: index, Data: data})
	}
	var seen uint64
	fsm.SetOnSchemaChange(func([]TopicSchemas) { seen = fsm.SchemaIndex() })
	apply(5, CommandTypeAppendSchemas, SchemaAppend{Topic: "orders", Versions: []SchemaVersion{version(1, "{}")}})
	if seen != 5 {
		t.Errorf("the index was %d when the change was reported, want 5", seen)
	}
	apply(7, CommandTypeSetSchemaCompatibility, schemaCompatibility{Topic: "orders", Mode: "FULL"})
	apply(8, CommandTypeAppendSchemas, SchemaAppend{Topic: "orders", Versions: []SchemaVersion{version(1, "{}")}}) // refused
	if got := fsm.SchemaIndex(); got != 7 {
		t.Fatalf("SchemaIndex = %d, want 7", got)
	}

	snapshot, err := fsm.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if err := snapshot.Persist(&bufferSink{Buffer: &buf}); err != nil {
		t.Fatal(err)
	}
	restored := NewClusterFSM()
	if err := restored.Restore(io.NopCloser(&buf)); err != nil {
		t.Fatal(err)
	}
	if index, applied := restored.SchemaIndex(), restored.AppliedIndex(); index < 7 || applied < index {
		t.Fatalf("restored: schema index %d, applied %d; want an applied index that covers entry 7", index, applied)
	}
}
