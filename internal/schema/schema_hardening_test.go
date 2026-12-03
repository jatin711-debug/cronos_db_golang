package schema

import (
	"testing"
)

func TestRegistry_RejectsPathTraversalTopics(t *testing.T) {
	reg, err := NewRegistry(t.TempDir())
	if err != nil {
		t.Fatalf("NewRegistry: %v", err)
	}

	badTopics := []string{"", " ", ".", "..", "../escape", "a/b", `a\b`, "orders..v1", "bad\x00topic"}
	for _, topic := range badTopics {
		if _, err := reg.Register(topic, TypeJSON, `{"type":"object"}`); err == nil {
			t.Errorf("expected Register(%q) to fail", topic)
		}
	}
}

func TestRegistry_CachesCompiledSchemasAcrossLoad(t *testing.T) {
	dir := t.TempDir()
	reg, err := NewRegistry(dir)
	if err != nil {
		t.Fatalf("NewRegistry: %v", err)
	}

	jsonDef := `{"type":"object","required":["id"],"properties":{"id":{"type":"integer"}}}`
	if _, err := reg.Register("orders", TypeJSON, jsonDef); err != nil {
		t.Fatalf("Register JSON: %v", err)
	}
	avroDef := `{"type":"record","name":"Evt","fields":[{"name":"id","type":"long"}]}`
	if _, err := reg.Register("events", TypeAvro, avroDef); err != nil {
		t.Fatalf("Register Avro: %v", err)
	}

	sJSON, ok := reg.Get("orders")
	if !ok || sJSON.parsedJSON == nil {
		t.Fatal("expected JSON schema to be pre-compiled on Register")
	}
	sAvro, ok := reg.Get("events")
	if !ok || sAvro.parsedAvro == nil {
		t.Fatal("expected Avro schema to be pre-compiled on Register")
	}

	// Reload from disk and verify cached compiled schemas are populated on Load.
	reloaded, err := NewRegistry(dir)
	if err != nil {
		t.Fatalf("reload NewRegistry: %v", err)
	}
	rJSON, ok := reloaded.Get("orders")
	if !ok || rJSON.parsedJSON == nil {
		t.Fatal("expected JSON schema to be pre-compiled on Load")
	}
	rAvro, ok := reloaded.Get("events")
	if !ok || rAvro.parsedAvro == nil {
		t.Fatal("expected Avro schema to be pre-compiled on Load")
	}

	if err := reloaded.Validate("orders", []byte(`{"id":42}`)); err != nil {
		t.Fatalf("Validate valid JSON failed: %v", err)
	}
	if err := reloaded.Validate("orders", []byte(`{}`)); err == nil {
		t.Fatal("expected missing required field to fail validation")
	}
}
