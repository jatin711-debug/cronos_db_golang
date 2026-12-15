package schema

import (
	"encoding/json"
	"hash/fnv"
	"os"
	"path/filepath"
	"testing"
)

// writeStoredSchema writes a schema file the way a v0.14.3 registry persisted it.
func writeStoredSchema(t *testing.T, dataDir, topic string, version int, definition string) {
	t.Helper()
	dir := filepath.Join(dataDir, "schemas")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	h := fnv.New64a()
	h.Write([]byte(definition))
	data, err := json.Marshal(Schema{Topic: topic, Version: version, Type: TypeJSON, Definition: definition, Hash: h.Sum64()})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, topic+"_v1.json"), data, 0o600); err != nil {
		t.Fatal(err)
	}
}

// A JSON schema accepted before v0.15.0 that the full validator cannot compile
// must not stop the node from starting, and must keep the old enforcement.
func TestRegistryLoadKeepsPreV015JSONSchemasThatNoLongerCompile(t *testing.T) {
	for _, tc := range []struct {
		name       string
		definition string
		// typedID is true when the stored schema types "id" as a string.
		typedID bool
	}{
		{"ecmascript lookahead pattern", `{"type":"object","required":["id"],"properties":{"id":{"type":"string","pattern":"^(?=.*[0-9]).+$"}}}`, true},
		{"external ref", `{"type":"object","required":["id"],"properties":{"id":{"$ref":"https://example.com/id.json"}}}`, false},
		{"empty enum", `{"type":"object","required":["id"],"properties":{"id":{"type":"string","enum":[]}}}`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fresh, err := NewRegistry(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			if _, err := fresh.Register("orders", TypeJSON, tc.definition); err == nil {
				t.Fatal("new registrations must still be compiled strictly")
			}

			dataDir := t.TempDir()
			writeStoredSchema(t, dataDir, "orders", 1, tc.definition)
			r, err := NewRegistry(dataDir)
			if err != nil {
				t.Fatalf("a schema stored by v0.14.3 must not fail startup: %v", err)
			}

			// The v0.14.3 subset still applies: type, required, property types.
			if err := r.Validate("orders", []byte(`{"id":"abc"}`)); err != nil {
				t.Fatalf("payload valid under the v0.14.3 subset was rejected: %v", err)
			}
			if err := r.Validate("orders", []byte(`{}`)); err == nil {
				t.Fatal("required property must still be enforced")
			}
			if err := r.Validate("orders", []byte(`123`)); err == nil {
				t.Fatal("root type must still be enforced")
			}
			if err := r.Validate("orders", []byte(`{`)); err == nil {
				t.Fatal("malformed payload must be rejected")
			}
			if tc.typedID {
				if err := r.Validate("orders", []byte(`{"id":5}`)); err == nil {
					t.Fatal("property type must still be enforced")
				}
			}

			// Re-registering the stored definition stays idempotent.
			if v, err := r.Register("orders", TypeJSON, tc.definition); err != nil || v != 1 {
				t.Fatalf("re-registering the stored definition: version %d, err %v", v, err)
			}

			// A corrected version moves the topic to full validation.
			fixed := `{"type":"object","required":["id"],"properties":{"id":{"type":"string","pattern":"^[a-z]+$"}}}`
			v, err := r.Register("orders", TypeJSON, fixed)
			if err != nil {
				t.Fatalf("register corrected version: %v", err)
			}
			if v != 2 {
				t.Fatalf("corrected version = %d, want 2", v)
			}
			if err := r.Validate("orders", []byte(`{"id":"abc1"}`)); err == nil {
				t.Fatal("corrected version must be fully validated")
			}
			if err := r.Validate("orders", []byte(`{"id":"abc"}`)); err != nil {
				t.Fatalf("corrected version rejected a valid payload: %v", err)
			}

			reopened, err := NewRegistry(dataDir)
			if err != nil {
				t.Fatalf("reopen after correction: %v", err)
			}
			if err := reopened.Validate("orders", []byte(`{"id":"abc1"}`)); err == nil {
				t.Fatal("full validation must survive a restart")
			}
			if old, ok := reopened.GetVersion("orders", 1); !ok || old.legacyJSON == nil || old.parsedJSON != nil {
				t.Fatal("stored v1 must reload with the legacy subset")
			}
		})
	}
}
