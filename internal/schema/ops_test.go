package schema

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestParseTypeAndCompatibilityMode(t *testing.T) {
	for _, tc := range []struct {
		in   string
		want Type
	}{
		{"json", TypeJSON},
		{"JSON", TypeJSON},
		{" avro ", TypeAvro},
		{"protobuf", TypeProtobuf},
	} {
		got, err := ParseType(tc.in)
		if err != nil || got != tc.want {
			t.Fatalf("ParseType(%q) = (%q, %v), want %q", tc.in, got, err, tc.want)
		}
	}
	if _, err := ParseType("xml"); err == nil {
		t.Fatal("expected error for unsupported schema type")
	}

	for _, tc := range []struct {
		in   string
		want CompatibilityMode
	}{
		{"none", CompatNone},
		{"BACKWARD", CompatBackward},
		{"forward", CompatForward},
		{"Full", CompatFull},
	} {
		got, err := ParseCompatibilityMode(tc.in)
		if err != nil || got != tc.want {
			t.Fatalf("ParseCompatibilityMode(%q) = (%q, %v), want %q", tc.in, got, err, tc.want)
		}
	}
	if _, err := ParseCompatibilityMode("STRICT"); err == nil {
		t.Fatal("expected error for unsupported compatibility mode")
	}
}

func TestValidateDefinitionAndPayload(t *testing.T) {
	def := `{"type":"object","required":["id"],"properties":{"id":{"type":"string","minLength":2}},"additionalProperties":false}`
	if err := ValidateDefinition(TypeJSON, def); err != nil {
		t.Fatalf("valid JSON schema rejected: %v", err)
	}
	if err := ValidateDefinition(TypeJSON, `{"$ref":"https://example.com/schema.json"}`); err == nil {
		t.Fatal("expected external $ref to be rejected")
	}
	if err := ValidatePayload(TypeJSON, def, []byte(`{"id":"ok"}`)); err != nil {
		t.Fatalf("valid payload rejected: %v", err)
	}
	if err := ValidatePayload(TypeJSON, def, []byte(`{"id":"x"}`)); err == nil {
		t.Fatal("expected short id to fail minLength")
	}
	if err := ValidatePayload(TypeJSON, def, []byte(`{"id":"ok","extra":1}`)); err == nil {
		t.Fatal("expected extra field to fail additionalProperties:false")
	}
}

func TestValidateRegistrationDryRun(t *testing.T) {
	reg, err := NewRegistry(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	v1 := `{"type":"object","required":["id"],"properties":{"id":{"type":"string"}}}`
	if _, err := reg.Register("orders", TypeJSON, v1); err != nil {
		t.Fatal(err)
	}

	// Compatible addition of optional field passes dry run without bumping version.
	v2Compat := `{"type":"object","required":["id"],"properties":{"id":{"type":"string"},"note":{"type":"string"}}}`
	if err := reg.ValidateRegistration("orders", TypeJSON, v2Compat, ""); err != nil {
		t.Fatalf("compatible dry run failed: %v", err)
	}
	if got, ok := reg.Get("orders"); !ok || got.Version != 1 {
		t.Fatalf("dry run mutated registry: version=%d ok=%v", got.Version, ok)
	}

	// Breaking addition of new required field fails under default BACKWARD.
	v2Break := `{"type":"object","required":["id","amount"],"properties":{"id":{"type":"string"},"amount":{"type":"integer"}}}`
	if err := reg.ValidateRegistration("orders", TypeJSON, v2Break, ""); err == nil {
		t.Fatal("expected breaking change to fail BACKWARD compatibility")
	}
	// Same schema passes when mode override is NONE.
	if err := reg.ValidateRegistration("orders", TypeJSON, v2Break, CompatNone); err != nil {
		t.Fatalf("expected NONE override to allow breaking change: %v", err)
	}
}

func TestAuditDir(t *testing.T) {
	dataDir := t.TempDir()
	// Missing schemas dir returns empty slice, no error.
	empty, err := AuditDir(dataDir)
	if err != nil || len(empty) != 0 {
		t.Fatalf("AuditDir on empty dir: (%v, %v)", empty, err)
	}

	schemaDir := filepath.Join(dataDir, "schemas")
	if err := os.MkdirAll(schemaDir, 0755); err != nil {
		t.Fatal(err)
	}
	write := func(name string, s Schema) {
		b, _ := json.Marshal(s)
		if err := os.WriteFile(filepath.Join(schemaDir, name), b, 0600); err != nil {
			t.Fatal(err)
		}
	}
	write("a_v1.json", Schema{
		Topic:      "a",
		Version:    1,
		Type:       TypeJSON,
		Definition: `{"type":"object","required":["id"],"properties":{"id":{"type":"string"}}}`,
	})
	write("b_v1.json", Schema{
		Topic:      "b",
		Version:    1,
		Type:       TypeJSON,
		Definition: `{"type":"object","properties":{"code":{"type":"string","pattern":"^(?=foo)bar$"}}}`,
	})
	if err := os.WriteFile(filepath.Join(schemaDir, "c_v1.json"), []byte(`{not-json`), 0600); err != nil {
		t.Fatal(err)
	}

	entries, err := AuditDir(dataDir)
	if err != nil {
		t.Fatalf("AuditDir: %v", err)
	}
	if len(entries) != 3 {
		t.Fatalf("expected 3 entries, got %d: %+v", len(entries), entries)
	}
	if entries[0].Status != AuditStatusValid || entries[0].Topic != "a" {
		t.Fatalf("entry 0 = %+v, want valid for topic a", entries[0])
	}
	if entries[1].Status != AuditStatusLegacyFallback || entries[1].Topic != "b" || !strings.Contains(entries[1].Error, "pattern") {
		t.Fatalf("entry 1 = %+v, want legacy_fallback with pattern error", entries[1])
	}
	if entries[2].Status != AuditStatusInvalid {
		t.Fatalf("entry 2 = %+v, want invalid", entries[2])
	}
}

// One text can define more than one type. Registering it as another type is a
// change like any other: refused unless compatibility is off, and then a new
// version. It used to be answered as the version there was, of the old type.
func TestRegisteringTheSameTextAsAnotherTypeIsAChange(t *testing.T) {
	r, err := NewRegistry(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	const definition = `{"type":"string"}`
	if version, err := r.Register("orders", TypeJSON, definition); err != nil || version != 1 {
		t.Fatalf("register: version %d, %v", version, err)
	}
	if version, err := r.Register("orders", TypeAvro, definition); err == nil {
		t.Fatalf("the change of type was accepted as version %d", version)
	}
	version, _, err := r.RegisterWithCompatibility("orders", TypeAvro, definition, nil, CompatNone)
	if err != nil || version != 2 {
		t.Fatalf("change the type without a compatibility check: version %d, %v", version, err)
	}
	if latest, ok := r.Get("orders"); !ok || latest.Type != TypeAvro {
		t.Fatalf("latest is %+v, want the Avro schema", latest)
	}
	if version, _, err := r.RegisterWithCompatibility("orders", TypeAvro, definition, nil, ""); err != nil || version != 2 {
		t.Fatalf("the same definition and type again: version %d, %v", version, err)
	}
}
