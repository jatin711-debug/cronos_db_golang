package api

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/jatin711-debug/cronos_db_golang/internal/cluster"
	"github.com/jatin711-debug/cronos_db_golang/internal/schema"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	ordersV1      = `{"type":"object","properties":{"id":{"type":"string"}}}`
	ordersV2      = `{"type":"object","properties":{"id":{"type":"string"},"note":{"type":"string"}}}`
	ordersBreaks  = `{"type":"object","properties":{"id":{"type":"string"},"currency":{"type":"string"}},"required":["id","currency"]}`
	ordersConcurr = `{"type":"object","properties":{"id":{"type":"string"},"tag":{"type":"string"}}}`
)

// metadataLog is the cluster metadata log of a test: one FSM, applied in
// place, whose schema changes reach every node's registry.
type metadataLog struct {
	mu         sync.Mutex
	fsm        *cluster.ClusterFSM
	applied    uint64
	gate       error
	registries []*schema.Registry
	// beforePropose, if set, runs before the next proposal and is cleared.
	beforePropose func()
}

func newMetadataLog(registries ...*schema.Registry) *metadataLog {
	l := &metadataLog{fsm: cluster.NewClusterFSM(), registries: registries}
	l.fsm.SetOnSchemaChange(func(topics []cluster.TopicSchemas) {
		for _, r := range l.registries {
			SchemaChangeListener(r)(topics)
		}
	})
	return l
}

func (l *metadataLog) apply(cmdType cluster.CommandType, payload any) (uint64, error) {
	l.mu.Lock()
	hook := l.beforePropose
	l.beforePropose = nil
	gate := l.gate
	l.mu.Unlock()
	if hook != nil {
		hook()
	}
	if gate != nil {
		return 0, gate
	}
	raw, _ := json.Marshal(payload)
	data, _ := json.Marshal(cluster.Command{Type: cmdType, Payload: raw})
	l.mu.Lock()
	index := l.applied + 1
	l.mu.Unlock()
	resp := l.fsm.Apply(&raft.Log{Index: index, Data: data})
	l.mu.Lock()
	l.applied = index
	l.mu.Unlock()
	if err, ok := resp.(error); ok {
		return 0, err
	}
	return index, nil
}

func (l *metadataLog) appliedIndex() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.applied
}

// fakeSchemaCluster is one node's view of the metadata log.
type fakeSchemaCluster struct {
	log         *metadataLog
	leader      bool
	current     bool
	coordinator string
}

func (f *fakeSchemaCluster) IsLeader() bool        { return f.leader }
func (f *fakeSchemaCluster) MetadataCurrent() bool { return f.current }
func (f *fakeSchemaCluster) PeerTLS() *tls.Config  { return nil }
func (f *fakeSchemaCluster) SchemaTopic(topic string) (cluster.TopicSchemas, bool) {
	return f.log.fsm.SchemaTopic(topic)
}
func (f *fakeSchemaCluster) SchemaIndex() uint64 { return f.log.fsm.SchemaIndex() }
func (f *fakeSchemaCluster) ProposeSchemaAppend(req cluster.SchemaAppend) (uint64, error) {
	if !f.leader {
		return 0, cluster.ErrNotCoordinator
	}
	return f.log.apply(cluster.CommandTypeAppendSchemas, req)
}
func (f *fakeSchemaCluster) ProposeSchemaCompatibility(topic, mode string) (uint64, error) {
	if !f.leader {
		return 0, cluster.ErrNotCoordinator
	}
	return f.log.apply(cluster.CommandTypeSetSchemaCompatibility, map[string]string{"topic": topic, "mode": mode})
}
func (f *fakeSchemaCluster) WaitSchemaApplied(ctx context.Context, index uint64) error {
	for f.log.appliedIndex() < index {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Millisecond):
		}
	}
	return nil
}
func (f *fakeSchemaCluster) SchemaCoordinator() (string, string, bool) {
	return "leader", f.coordinator, f.coordinator != ""
}

func newTestRegistry(t *testing.T) (*schema.Registry, string) {
	t.Helper()
	dir := t.TempDir()
	r, err := schema.NewRegistry(dir)
	if err != nil {
		t.Fatal(err)
	}
	return r, dir
}

// testNodes is a leader and a follower that passes changes on to it.
func testNodes(t *testing.T) (leader, follower *ClusterSchemas, log *metadataLog) {
	t.Helper()
	leaderReg, _ := newTestRegistry(t)
	followerReg, _ := newTestRegistry(t)
	log = newMetadataLog(leaderReg, followerReg)
	leader = newClusterSchemas(&fakeSchemaCluster{log: log, leader: true, current: true}, leaderReg, "node-a", nil)
	follower = newClusterSchemas(&fakeSchemaCluster{log: log, current: true, coordinator: "node-a:7947"}, followerReg, "node-b",
		func(ctx context.Context, addr string, _ *tls.Config, req *types.RaftSchemaRequest) (*types.RaftSchemaResponse, error) {
			if addr != "node-a:7947" {
				return nil, fmt.Errorf("forwarded to %q", addr)
			}
			return leader.Propose(ctx, req)
		})
	for _, c := range []*ClusterSchemas{leader, follower} {
		c.retryFor, c.currentWait, c.importEvery = 300*time.Millisecond, 300*time.Millisecond, 10*time.Millisecond
	}
	return leader, follower, log
}

func TestClusterSchemas_RegisterOnAFollowerReachesEveryNode(t *testing.T) {
	leader, follower, log := testNodes(t)
	ctx := context.Background()

	version, mode, err := follower.RegisterSchema(ctx, "orders", schema.TypeJSON, ordersV1, "")
	if err != nil || version != 1 || mode != schema.CompatBackward {
		t.Fatalf("register on the follower: version %d, mode %s, err %v", version, mode, err)
	}
	for name, r := range map[string]*schema.Registry{"leader": leader.registry, "follower": follower.registry} {
		if err := r.Validate("orders", []byte(`{"id":7}`)); err == nil {
			t.Fatalf("the %s does not enforce the schema registered through the follower", name)
		}
	}

	// The same definition again commits nothing.
	applied := log.appliedIndex()
	if version, _, err := leader.RegisterSchema(ctx, "orders", schema.TypeJSON, ordersV1, ""); err != nil || version != 1 {
		t.Fatalf("registering v1 again: version %d, err %v", version, err)
	}
	if log.appliedIndex() != applied {
		t.Fatal("an unchanged definition was committed")
	}

	// A breaking change is refused under BACKWARD, and nothing is committed.
	if _, _, err := follower.RegisterSchema(ctx, "orders", schema.TypeJSON, ordersBreaks, ""); status.Code(err) != codes.InvalidArgument || !strings.Contains(err.Error(), "incompatible") {
		t.Fatalf("a breaking change: err = %v, want InvalidArgument naming the incompatibility", err)
	}

	// The mode set on the follower is the cluster's, and applies to the next check.
	if err := follower.SetSchemaCompatibility(ctx, "orders", schema.CompatNone); err != nil {
		t.Fatal(err)
	}
	if got := leader.registry.Compatibility("orders"); got != schema.CompatNone {
		t.Fatalf("the leader's mode is %s, want NONE", got)
	}
	version, mode, err = leader.RegisterSchema(ctx, "orders", schema.TypeJSON, ordersBreaks, "")
	if err != nil || version != 2 || mode != schema.CompatNone {
		t.Fatalf("register under NONE: version %d, mode %s, err %v", version, mode, err)
	}

	// A mode given with a registration becomes the topic's.
	if _, mode, err = follower.RegisterSchema(ctx, "orders", schema.TypeJSON, ordersBreaks, schema.CompatFull); err != nil || mode != schema.CompatFull {
		t.Fatalf("mode %s, err %v", mode, err)
	}
	if got, _ := log.fsm.SchemaTopic("orders"); got.Compatibility != "FULL" || len(got.Versions) != 2 {
		t.Fatalf("the log holds %+v", got)
	}

	// A topic the cluster keeps cannot be changed on one node alone.
	if _, err := follower.registry.Register("orders", schema.TypeJSON, ordersV1); !errors.Is(err, schema.ErrReplicatedTopic) {
		t.Fatalf("a local register of a replicated topic: err = %v", err)
	}
}

// A change checked against a state of the topic that moves on before it is
// committed is checked again against the new one.
func TestClusterSchemas_ARegistrationThatRacesAnotherIsCheckedAgain(t *testing.T) {
	leader, _, log := testNodes(t)
	ctx := context.Background()
	if _, _, err := leader.RegisterSchema(ctx, "orders", schema.TypeJSON, ordersV1, ""); err != nil {
		t.Fatal(err)
	}
	log.mu.Lock()
	log.beforePropose = func() {
		// Another registration gets in first.
		v1, _ := log.fsm.SchemaTopic("orders")
		base, hash := v1.Latest()
		if _, err := log.apply(cluster.CommandTypeAppendSchemas, cluster.SchemaAppend{Topic: "orders", BaseVersion: base, BaseHash: hash,
			Versions: []cluster.SchemaVersion{{Version: 2, Type: "json", Definition: ordersConcurr, Hash: schema.HashOf(ordersConcurr, nil)}}}); err != nil {
			t.Error(err)
		}
	}
	log.mu.Unlock()

	version, _, err := leader.RegisterSchema(ctx, "orders", schema.TypeJSON, ordersV2, "")
	if err != nil || version != 3 {
		t.Fatalf("version %d, err %v; want 3, after the version that got in first", version, err)
	}
	got, _ := log.fsm.SchemaTopic("orders")
	if len(got.Versions) != 3 || got.Versions[1].Definition != ordersConcurr || got.Versions[2].Definition != ordersV2 {
		t.Fatalf("the log holds %+v", got.Versions)
	}
}

func TestClusterSchemas_Refusals(t *testing.T) {
	leader, follower, log := testNodes(t)
	ctx := context.Background()

	log.gate = fmt.Errorf("%w: node-c runs a build without it", cluster.ErrSchemaRegistryUnsupported)
	if _, _, err := follower.RegisterSchema(ctx, "orders", schema.TypeJSON, ordersV1, ""); status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "node-c") {
		t.Fatalf("while a voter cannot keep schemas: err = %v, want FailedPrecondition naming it", err)
	}
	log.gate = nil

	if _, _, err := leader.RegisterSchema(ctx, "../orders", schema.TypeJSON, ordersV1, ""); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("an invalid topic: err = %v", err)
	}
	if _, _, err := leader.RegisterSchema(ctx, "orders", schema.TypeJSON, strings.Repeat(" ", maxSchemaDefinitionBytes+1), ""); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("an oversized definition: err = %v", err)
	}
	if _, err := leader.Propose(ctx, &types.RaftSchemaRequest{Operation: types.RaftSchemaOperation_RAFT_SCHEMA_OPERATION_REGISTER,
		Topic: "orders", SchemaType: "xml", Definition: "<x/>"}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("an unknown type passed on by another node: err = %v", err)
	}

	// A leader whose metadata is not current does not check against it.
	leader.cluster.(*fakeSchemaCluster).current = false
	if _, _, err := leader.RegisterSchema(ctx, "orders", schema.TypeJSON, ordersV1, ""); status.Code(err) != codes.Unavailable {
		t.Fatalf("a leader that is not current: err = %v, want Unavailable", err)
	}
	leader.cluster.(*fakeSchemaCluster).current = true

	// A node that is no longer the leader refuses a change passed on to it.
	leader.cluster.(*fakeSchemaCluster).leader = false
	if _, err := leader.Propose(ctx, &types.RaftSchemaRequest{Operation: types.RaftSchemaOperation_RAFT_SCHEMA_OPERATION_REGISTER, Topic: "orders"}); status.Code(err) != codes.Unavailable {
		t.Fatalf("a former leader: err = %v, want Unavailable", err)
	}
	leader.cluster.(*fakeSchemaCluster).leader = true

	// No leader: retried for a while, then Unavailable.
	follower.cluster.(*fakeSchemaCluster).coordinator = ""
	start := time.Now()
	if _, _, err := follower.RegisterSchema(ctx, "orders", schema.TypeJSON, ordersV1, ""); status.Code(err) != codes.Unavailable {
		t.Fatalf("without a leader: err = %v, want Unavailable", err)
	}
	if time.Since(start) < follower.retryFor {
		t.Fatal("gave up before retrying")
	}

	// A leader of an older build does not know the request.
	follower.cluster.(*fakeSchemaCluster).coordinator = "node-a:7947"
	follower.forward = func(context.Context, string, *tls.Config, *types.RaftSchemaRequest) (*types.RaftSchemaResponse, error) {
		return nil, status.Error(codes.Unimplemented, "method ProposeSchema not implemented")
	}
	if _, _, err := follower.RegisterSchema(ctx, "orders", schema.TypeJSON, ordersV1, ""); status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "upgrade") {
		t.Fatalf("a leader of an older build: err = %v, want FailedPrecondition asking for an upgrade", err)
	}
}

func writeSchemaFile(t *testing.T, dataDir, topic string, version int, def string) {
	t.Helper()
	data, _ := json.Marshal(schema.Schema{Topic: topic, Version: version, Type: schema.TypeJSON, Definition: def, Hash: schema.HashOf(def, nil)})
	if err := os.MkdirAll(filepath.Join(dataDir, "schemas"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dataDir, "schemas", fmt.Sprintf("%s_v%d.json", topic, version)), data, 0o600); err != nil {
		t.Fatal(err)
	}
}

// After an upgrade, what a node held in its own files is settled against the
// cluster: imported where the cluster lacks it, dropped where the cluster
// holds it, and set aside where the cluster holds something else.
func TestClusterSchemas_ImportsWhatANodeHeldOnItsOwn(t *testing.T) {
	leaderReg, _ := newTestRegistry(t)
	followerDir := t.TempDir()
	writeSchemaFile(t, followerDir, "fresh", 1, ordersV1)
	writeSchemaFile(t, followerDir, "fresh", 2, ordersV2)
	writeSchemaFile(t, followerDir, "same", 1, ordersV1)
	writeSchemaFile(t, followerDir, "differs", 1, ordersV2)
	writeSchemaFile(t, followerDir, "longer", 1, ordersV1)
	writeSchemaFile(t, followerDir, "longer", 2, ordersV2)
	if err := os.WriteFile(filepath.Join(followerDir, "schemas", "compatibility-modes"), []byte(`{"longer":"FULL","same":"NONE"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	followerReg, err := schema.NewRegistry(followerDir)
	if err != nil {
		t.Fatal(err)
	}

	log := newMetadataLog(leaderReg)
	seed := func(topic, def string, mode string) {
		if _, err := log.apply(cluster.CommandTypeAppendSchemas, cluster.SchemaAppend{Topic: topic, Compatibility: mode,
			Versions: []cluster.SchemaVersion{{Version: 1, Type: "json", Definition: def, Hash: schema.HashOf(def, nil)}}}); err != nil {
			t.Fatal(err)
		}
	}
	seed("same", ordersV1, "BACKWARD")
	seed("differs", ordersV1, "")
	seed("longer", ordersV1, "")
	// The follower starts: it restores what the log holds.
	log.registries = append(log.registries, followerReg)
	log.fsm.SetOnSchemaChange(func(topics []cluster.TopicSchemas) {
		for _, r := range log.registries {
			SchemaChangeListener(r)(topics)
		}
	})

	leader := newClusterSchemas(&fakeSchemaCluster{log: log, leader: true, current: true}, leaderReg, "node-a", nil)
	follower := newClusterSchemas(&fakeSchemaCluster{log: log, current: true, coordinator: "node-a:7947"}, followerReg, "node-b",
		func(ctx context.Context, _ string, _ *tls.Config, req *types.RaftSchemaRequest) (*types.RaftSchemaResponse, error) {
			return leader.Propose(ctx, req)
		})
	follower.importEvery, follower.retryFor = 10*time.Millisecond, 100*time.Millisecond

	// Until the cluster can take schemas, the node's own stay in force.
	log.gate = fmt.Errorf("%w: node-c is not reachable", cluster.ErrSchemaRegistryUnsupported)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	follower.Start(ctx)
	time.Sleep(50 * time.Millisecond)
	if err := followerReg.Validate("fresh", []byte(`{"id":7}`)); err == nil {
		t.Fatal("the node stopped enforcing its own schema before it was imported")
	}
	log.mu.Lock()
	log.gate = nil
	log.mu.Unlock()

	select {
	case <-follower.done:
	case <-time.After(10 * time.Second):
		t.Fatalf("the import did not finish; left: %+v", followerReg.LocalTopics())
	}

	want := map[string]struct {
		versions int
		latest   string
		mode     string
	}{
		"fresh":   {2, ordersV2, ""},
		"same":    {1, ordersV1, "BACKWARD"}, // the cluster's mode stands
		"differs": {1, ordersV1, ""},         // the cluster's history stands
		"longer":  {2, ordersV2, "FULL"},     // v2 and the mode were imported
	}
	for topic, w := range want {
		got, _ := log.fsm.SchemaTopic(topic)
		if len(got.Versions) != w.versions || got.Versions[len(got.Versions)-1].Definition != w.latest || got.Compatibility != w.mode {
			t.Errorf("%s: the cluster holds %+v; want %d versions, the latest %s, mode %q", topic, got, w.versions, w.latest, w.mode)
		}
		for name, r := range map[string]*schema.Registry{"leader": leaderReg, "follower": followerReg} {
			if latest, ok := r.Get(topic); !ok || latest.Definition != w.latest {
				t.Errorf("%s: the %s enforces %+v", topic, name, latest)
			}
		}
	}
	if left := followerReg.LocalTopics(); len(left) != 0 {
		t.Fatalf("left unsettled: %+v", left)
	}
	conflict, err := os.ReadFile(filepath.Join(followerDir, "schemas", "differs_v1.json.conflict"))
	if err != nil || !strings.Contains(string(conflict), `\"note\"`) {
		t.Fatalf("the node's own differing version was not kept aside: %s (err %v)", conflict, err)
	}
}

// A follower that is told that its change was nothing new answers once it has
// what it was told of, as it does after a change. Its caller would otherwise be
// told of version 1 by a node that does not enforce it yet.
func TestClusterSchemas_AnUnchangedAnswerWaitsForThisNodeToHoldIt(t *testing.T) {
	leaderReg, _ := newTestRegistry(t)
	followerReg, _ := newTestRegistry(t)
	leaderLog, followerLog := newMetadataLog(leaderReg), newMetadataLog(followerReg)
	leader := newClusterSchemas(&fakeSchemaCluster{log: leaderLog, leader: true, current: true}, leaderReg, "node-a", nil)
	follower := newClusterSchemas(&fakeSchemaCluster{log: followerLog, current: true, coordinator: "node-a:7947"}, followerReg, "node-b",
		func(ctx context.Context, _ string, _ *tls.Config, req *types.RaftSchemaRequest) (*types.RaftSchemaResponse, error) {
			return leader.Propose(ctx, req)
		})
	ctx := context.Background()
	if _, _, err := leader.RegisterSchema(ctx, "orders", schema.TypeJSON, ordersV1, schema.CompatFull); err != nil {
		t.Fatal(err)
	}
	definition := &types.RaftSchemaVersion{Version: 1, SchemaType: "json", Definition: ordersV1}
	other := &types.RaftSchemaVersion{Version: 1, SchemaType: "json", Definition: ordersV2}
	for name, ask := range map[string]func() error{
		"the same definition": func() error {
			_, _, err := follower.RegisterSchema(ctx, "orders", schema.TypeJSON, ordersV1, "")
			return err
		},
		"the same compatibility mode": func() error { return follower.SetSchemaCompatibility(ctx, "orders", schema.CompatFull) },
		"an import of what the cluster has": func() error {
			_, err := follower.commit(ctx, &types.RaftSchemaRequest{Operation: types.RaftSchemaOperation_RAFT_SCHEMA_OPERATION_IMPORT, Topic: "orders", Versions: []*types.RaftSchemaVersion{definition}})
			return err
		},
		"an import that differs": func() error {
			_, err := follower.commit(ctx, &types.RaftSchemaRequest{Operation: types.RaftSchemaOperation_RAFT_SCHEMA_OPERATION_IMPORT, Topic: "orders", Versions: []*types.RaftSchemaVersion{other}})
			return err
		},
	} {
		// The follower has not applied the leader's entry yet.
		followerLog.mu.Lock()
		followerLog.applied = 0
		followerLog.mu.Unlock()
		answered := make(chan error, 1)
		go func() { answered <- ask() }()
		select {
		case err := <-answered:
			t.Errorf("%s: answered before the node held the schema (err %v)", name, err)
			continue
		case <-time.After(100 * time.Millisecond):
		}
		followerLog.mu.Lock()
		followerLog.applied = leaderLog.appliedIndex()
		followerLog.mu.Unlock()
		if err := <-answered; err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// A topic the leader refuses to import does not keep the node's other topics
// out of the cluster.
func TestClusterSchemas_ARefusedTopicDoesNotHoldUpTheOthers(t *testing.T) {
	dir := t.TempDir()
	writeSchemaFile(t, dir, "a-refused", 1, ordersV1)
	writeSchemaFile(t, dir, "b-orders", 1, ordersV1)
	followerReg, err := schema.NewRegistry(dir)
	if err != nil {
		t.Fatal(err)
	}
	leaderReg, _ := newTestRegistry(t)
	log := newMetadataLog(leaderReg, followerReg)
	leader := newClusterSchemas(&fakeSchemaCluster{log: log, leader: true, current: true}, leaderReg, "node-a", nil)
	follower := newClusterSchemas(&fakeSchemaCluster{log: log, current: true, coordinator: "node-a:7947"}, followerReg, "node-b",
		func(ctx context.Context, _ string, _ *tls.Config, req *types.RaftSchemaRequest) (*types.RaftSchemaResponse, error) {
			if req.GetTopic() == "a-refused" {
				return nil, status.Error(codes.InvalidArgument, "no")
			}
			return leader.Propose(ctx, req)
		})
	done, reason := follower.importPass(context.Background())
	if done || !strings.Contains(reason, "a-refused") {
		t.Errorf("done %v, reason %q; want the refused topic to be named", done, reason)
	}
	if _, ok := log.fsm.SchemaTopic("b-orders"); !ok {
		t.Error("the topic after the refused one was not imported")
	}
}
