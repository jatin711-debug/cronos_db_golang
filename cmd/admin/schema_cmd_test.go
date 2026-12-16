package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jatin711-debug/cronos_db_golang/internal/api"
	"github.com/jatin711-debug/cronos_db_golang/internal/partition"
	"github.com/jatin711-debug/cronos_db_golang/internal/schema"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

func TestSchemaValidateCmd(t *testing.T) {
	dir := t.TempDir()
	schemaPath := filepath.Join(dir, "orders.json")
	if err := os.WriteFile(schemaPath, []byte(`{"type":"object","required":["id"],"properties":{"id":{"type":"string","minLength":2}}}`), 0600); err != nil {
		t.Fatal(err)
	}

	var out bytes.Buffer
	cmd := schemaCmd()
	cmd.SetOut(&out)
	cmd.SetArgs([]string{"validate", "--file", schemaPath, "--payload", `{"id":"ord-1"}`})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("schema validate failed: %v", err)
	}
	if !strings.Contains(out.String(), "valid") {
		t.Fatalf("unexpected output: %q", out.String())
	}

	// Failing payload returns error.
	cmd = schemaCmd()
	cmd.SetArgs([]string{"validate", "--file", schemaPath, "--payload", `{"id":"x"}`})
	if err := cmd.Execute(); err == nil {
		t.Fatal("expected error for invalid payload")
	}
}

func TestSchemaCheckDirCmd(t *testing.T) {
	dataDir := t.TempDir()
	schemaDir := filepath.Join(dataDir, "schemas")
	if err := os.MkdirAll(schemaDir, 0755); err != nil {
		t.Fatal(err)
	}
	legacy, _ := json.Marshal(schema.Schema{
		Topic:      "legacy",
		Version:    1,
		Type:       schema.TypeJSON,
		Definition: `{"type":"object","properties":{"code":{"type":"string","pattern":"^(?=foo)bar$"}}}`,
	})
	if err := os.WriteFile(filepath.Join(schemaDir, "legacy_v1.json"), legacy, 0600); err != nil {
		t.Fatal(err)
	}

	// Without --strict, legacy fallback is reported and exits 0.
	var out bytes.Buffer
	cmd := schemaCmd()
	cmd.SetOut(&out)
	cmd.SetArgs([]string{"check-dir", "--data-dir", dataDir})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("check-dir failed: %v", err)
	}
	if !strings.Contains(out.String(), "LEGACY") {
		t.Fatalf("expected LEGACY marker in output, got %q", out.String())
	}

	// With --strict, legacy fallback returns an error.
	cmd = schemaCmd()
	cmd.SetOut(&bytes.Buffer{})
	cmd.SetArgs([]string{"check-dir", "--data-dir", dataDir, "--strict"})
	if err := cmd.Execute(); err == nil {
		t.Fatal("expected error under --strict when legacy fallback schema exists")
	}
}

func TestSchemaRegisterCmdAgainstHTTPAdmin(t *testing.T) {
	dataDir := t.TempDir()
	reg, err := schema.NewRegistry(dataDir)
	if err != nil {
		t.Fatal(err)
	}
	cfg := &types.Config{
		NodeID:           "test-node",
		DataDir:          dataDir,
		PartitionCount:   1,
		TickMS:           10,
		WheelSize:        100,
		SegmentSizeBytes: 1 << 20,
		IndexInterval:    1,
		FsyncMode:        "periodic",
		FlushIntervalMS:  100,
		DedupTTLHours:    1,
		BloomCapacity:    1000,
	}
	pm := partition.NewPartitionManager("test-node", cfg)
	admin := api.NewAdminServiceHandler(pm, nil, nil, "test-node", dataDir, reg, nil)
	wh := api.NewWebHandler(admin, nil)
	mux := http.NewServeMux()
	wh.Register(mux)
	srv := httptest.NewServer(mux)
	defer srv.Close()

	schemaPath := filepath.Join(t.TempDir(), "orders.json")
	if err := os.WriteFile(schemaPath, []byte(`{"type":"object","required":["id"],"properties":{"id":{"type":"string"}}}`), 0600); err != nil {
		t.Fatal(err)
	}

	// Dry-run validate against server.
	var out bytes.Buffer
	cmd := schemaCmd()
	cmd.SetOut(&out)
	cmd.SetArgs([]string{"register", "--http-url", srv.URL, "--topic", "orders", "--file", schemaPath, "--dry-run", "--payload", `{"id":"ok"}`})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("schema register --dry-run failed: %v", err)
	}
	if _, exists := reg.Get("orders"); exists {
		t.Fatal("dry-run should not register schema")
	}

	// Actual register persists version 1.
	out.Reset()
	cmd = schemaCmd()
	cmd.SetOut(&out)
	cmd.SetArgs([]string{"register", "--http-url", srv.URL, "--topic", "orders", "--file", schemaPath, "--compat", "FULL"})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("schema register failed: %v", err)
	}
	got, ok := reg.Get("orders")
	if !ok || got.Version != 1 {
		t.Fatalf("expected registered version 1, got ok=%v version=%d", ok, got.Version)
	}
	if mode := reg.Compatibility("orders"); mode != schema.CompatFull {
		t.Fatalf("expected FULL compatibility, got %s", mode)
	}
}
