package schema

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const (
	defObject   = `{"type":"object"}`
	defRequired = `{"type":"object","properties":{"id":{"type":"string"}},"required":["id"]}`
	defString   = `{"type":"string"}`
)

func replicatedVersion(topic string, version int, def string) Schema {
	return Schema{Topic: topic, Version: version, Type: TypeJSON, Definition: def, Hash: HashOf(def, nil)}
}

func readSchemaFile(t *testing.T, path string) Schema {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var s Schema
	if err := json.Unmarshal(data, &s); err != nil {
		t.Fatal(err)
	}
	return s
}

// Compatibility modes were kept in memory only, and every restart put every
// topic back to BACKWARD.
func TestRegistry_CompatibilityModesSurviveARestart(t *testing.T) {
	dir := t.TempDir()
	r, err := NewRegistry(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.SetCompatibility("orders", CompatNone); err != nil {
		t.Fatal(err)
	}
	if _, mode, err := r.RegisterWithCompatibility("users", TypeJSON, defObject, nil, CompatFull); err != nil || mode != CompatFull {
		t.Fatalf("mode %q, err %v", mode, err)
	}
	if err := r.SetCompatibility("../escape", CompatNone); err == nil {
		t.Fatal("a mode for an invalid topic was saved")
	}

	again, err := NewRegistry(dir)
	if err != nil {
		t.Fatal(err)
	}
	if got := again.Compatibility("orders"); got != CompatNone {
		t.Fatalf("orders: %s after a restart, want NONE", got)
	}
	if got := again.Compatibility("users"); got != CompatFull {
		t.Fatalf("users: %s after a restart, want FULL", got)
	}
	if got := again.Compatibility("other"); got != CompatBackward {
		t.Fatalf("a topic without a mode: %s, want BACKWARD", got)
	}
	// The file is not a schema file: an audit and a load skip it.
	audit, err := AuditDir(dir)
	if err != nil || len(audit) != 1 || audit[0].Topic != "users" {
		t.Fatalf("audit = %+v (err %v), want the users schema alone", audit, err)
	}

	if err := os.WriteFile(filepath.Join(dir, "schemas", compatibilityFile), []byte(`{"orders":"SIDEWAYS"}`), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := NewRegistry(dir); err == nil {
		t.Fatal("an unknown compatibility mode did not fail the start")
	}
}

// What the cluster holds takes precedence over what the node holds on its
// own, and is saved in its schema directory, setting aside a file of the node
// with another definition of the same version.
func TestRegistry_ReplicatedSchemasTakePrecedenceAndAreMirrored(t *testing.T) {
	dataDir := t.TempDir()
	r, err := NewRegistry(dataDir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Register("orders", TypeJSON, defString); err != nil {
		t.Fatal(err)
	}
	if err := r.Validate("orders", []byte(`"text"`)); err != nil {
		t.Fatalf("the node's own schema: %v", err)
	}

	r.ApplyReplicated([]ReplicatedTopic{
		{Topic: "orders", Versions: []Schema{replicatedVersion("orders", 1, defRequired)}, Compatibility: CompatNone},
		{Topic: "users", Versions: []Schema{replicatedVersion("users", 1, defObject)}},
	})

	if err := r.Validate("orders", []byte(`"text"`)); err == nil {
		t.Fatal("the node's own version is still enforced over the cluster's")
	}
	if err := r.Validate("orders", []byte(`{"id":"x"}`)); err != nil {
		t.Fatalf("the cluster's version: %v", err)
	}
	if got := r.Compatibility("orders"); got != CompatNone {
		t.Fatalf("orders mode %s, want the cluster's NONE", got)
	}
	if list := r.List(); len(list) != 2 || list[0].Topic != "orders" || list[1].Topic != "users" {
		t.Fatalf("list = %+v", list)
	}

	schemasDir := filepath.Join(dataDir, "schemas")
	if got := readSchemaFile(t, filepath.Join(schemasDir, "orders_v1.json")); got.Definition != defRequired {
		t.Fatalf("orders_v1.json holds %q, want the cluster's definition", got.Definition)
	}
	if got := readSchemaFile(t, filepath.Join(schemasDir, "orders_v1.json.conflict")); got.Definition != defString {
		t.Fatalf("the node's own orders v1 was not kept aside: %q", got.Definition)
	}
	if got := readSchemaFile(t, filepath.Join(schemasDir, "users_v1.json")); got.Definition != defObject {
		t.Fatalf("users_v1.json holds %q", got.Definition)
	}

	// Changes on this node alone to a topic the cluster keeps are refused.
	if _, err := r.Register("orders", TypeJSON, defObject); !errors.Is(err, ErrReplicatedTopic) {
		t.Fatalf("register: err = %v, want ErrReplicatedTopic", err)
	}
	if err := r.SetCompatibility("users", CompatFull); !errors.Is(err, ErrReplicatedTopic) {
		t.Fatalf("set compatibility: err = %v, want ErrReplicatedTopic", err)
	}

	// A restart, before the cluster metadata is applied again, enforces the
	// mirror: the cluster's state as the node last had it.
	again, err := NewRegistry(dataDir)
	if err != nil {
		t.Fatal(err)
	}
	if err := again.Validate("orders", []byte(`{"id":"x"}`)); err != nil {
		t.Fatalf("after a restart: %v", err)
	}
	if got := again.Compatibility("orders"); got != CompatNone {
		t.Fatalf("after a restart orders mode is %s, want NONE", got)
	}

	// Applying the same again writes nothing and sets nothing aside.
	before, _ := os.ReadDir(schemasDir)
	again.ApplyReplicated([]ReplicatedTopic{
		{Topic: "orders", Versions: []Schema{replicatedVersion("orders", 1, defRequired)}, Compatibility: CompatNone},
	})
	after, _ := os.ReadDir(schemasDir)
	if len(before) != len(after) {
		t.Fatalf("re-applying the same schemas changed the directory: %d files, then %d", len(before), len(after))
	}
}

// Until a topic is settled, the node enforces its own versions unless the
// cluster holds some: a mode alone does not replace them.
func TestRegistry_OwnVersionsStayEnforcedUntilTheClusterHoldsSome(t *testing.T) {
	r, err := NewRegistry(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Register("orders", TypeJSON, defRequired); err != nil {
		t.Fatal(err)
	}
	r.ApplyReplicated([]ReplicatedTopic{{Topic: "orders", Compatibility: CompatFull}})
	if err := r.Validate("orders", []byte(`{}`)); err == nil {
		t.Fatal("the node's own version stopped being enforced when the cluster set only a mode")
	}
	if got := r.Compatibility("orders"); got != CompatFull {
		t.Fatalf("mode %s, want the cluster's FULL", got)
	}
}

func TestCompareLocal(t *testing.T) {
	cluster := ReplicatedTopic{Topic: "t", Versions: []Schema{
		replicatedVersion("t", 1, defObject), replicatedVersion("t", 2, defRequired),
	}}
	local := func(mode CompatibilityMode, versions ...Schema) LocalTopic {
		return LocalTopic{Topic: "t", Versions: versions, Compatibility: mode}
	}
	for name, tc := range map[string]struct {
		cluster ReplicatedTopic
		local   LocalTopic
		want    LocalStatus
		at      int
	}{
		"the same":                      {cluster, local("", replicatedVersion("t", 1, defObject), replicatedVersion("t", 2, defRequired)), LocalCovered, 0},
		"a prefix":                      {cluster, local("", replicatedVersion("t", 1, defObject)), LocalCovered, 0},
		"a mode the cluster has":        {ReplicatedTopic{Topic: "t", Versions: cluster.Versions, Compatibility: CompatNone}, local(CompatFull), LocalCovered, 0},
		"a later version":               {cluster, local("", replicatedVersion("t", 1, defObject), replicatedVersion("t", 2, defRequired), replicatedVersion("t", 3, defObject)), LocalAhead, 0},
		"a topic the cluster lacks":     {ReplicatedTopic{Topic: "t"}, local("", replicatedVersion("t", 1, defString)), LocalAhead, 0},
		"a mode the cluster lacks":      {cluster, local(CompatFull), LocalAhead, 0},
		"another definition":            {cluster, local("", replicatedVersion("t", 1, defObject), replicatedVersion("t", 2, defString)), LocalDiverged, 2},
		"a version the cluster skipped": {ReplicatedTopic{Topic: "t", Versions: []Schema{replicatedVersion("t", 2, defRequired)}}, local("", replicatedVersion("t", 1, defObject)), LocalDiverged, 1},
	} {
		got, at := CompareLocal(tc.cluster, tc.local)
		if got != tc.want || at != tc.at {
			t.Errorf("%s: CompareLocal = %v at %d, want %v at %d", name, got, at, tc.want, tc.at)
		}
	}
	// A wrong hash in a file written by hand does not make it differ.
	wrongHash := replicatedVersion("t", 1, defObject)
	wrongHash.Hash = 1
	if got, _ := CompareLocal(cluster, local("", wrongHash)); got != LocalCovered {
		t.Errorf("a recorded hash that is wrong: %v, want LocalCovered", got)
	}
}

// Settling a topic that differs sets aside the node's files that are not the
// cluster's, and forgetting it leaves the cluster's versions alone in force.
func TestRegistry_SetAsideAndForgetLocal(t *testing.T) {
	dataDir := t.TempDir()
	r, err := NewRegistry(dataDir)
	if err != nil {
		t.Fatal(err)
	}
	for _, def := range []string{defObject, defRequired} {
		if _, _, err := r.RegisterWithCompatibility("t", TypeJSON, def, nil, CompatNone); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := r.Register("t", TypeJSON, defString); err != nil {
		t.Fatal(err)
	}
	if got := r.LocalTopics(); len(got) != 1 || len(got[0].Versions) != 3 || got[0].Compatibility != CompatNone {
		t.Fatalf("local topics = %+v", got)
	}

	// The cluster holds v1 as the node does, and another v2.
	r.ApplyReplicated([]ReplicatedTopic{{Topic: "t", Versions: []Schema{
		replicatedVersion("t", 1, defObject), replicatedVersion("t", 2, defString),
	}}})
	r.SetAsideLocal("t")
	r.ForgetLocal("t")

	schemasDir := filepath.Join(dataDir, "schemas")
	entries, _ := os.ReadDir(schemasDir)
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	got := strings.Join(names, " ")
	for _, want := range []string{"t_v1.json", "t_v2.json", "t_v2.json.conflict", "t_v3.json.conflict"} {
		if !strings.Contains(got, want) {
			t.Fatalf("schema directory holds %q; want %s among it", got, want)
		}
	}
	if strings.Contains(got, "t_v1.json.conflict") || strings.Contains(got, "t_v3.json ") || strings.HasSuffix(got, "t_v3.json") {
		t.Fatalf("schema directory holds %q; the node's v1 is the cluster's and its v3 is to be set aside", got)
	}
	if latest, ok := r.Get("t"); !ok || latest.Version != 2 || latest.Definition != defString {
		t.Fatalf("latest = %+v, want the cluster's v2", latest)
	}
	if got := r.LocalTopics(); len(got) != 0 {
		t.Fatalf("local topics after forgetting = %+v", got)
	}
	if got := r.Compatibility("t"); got != CompatBackward {
		t.Fatalf("mode %s after forgetting the node's own NONE, want BACKWARD", got)
	}
	// The next start loads the cluster's versions alone.
	again, err := NewRegistry(dataDir)
	if err != nil {
		t.Fatal(err)
	}
	if latest, ok := again.Get("t"); !ok || latest.Version != 2 || latest.Definition != defString {
		t.Fatalf("after a restart latest = %+v", latest)
	}
}
