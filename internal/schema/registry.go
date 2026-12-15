// Package schema implements a durable topic schema registry with versioning,
// compatibility checks, and payload validation for JSON, Avro, and Protobuf.
//
// Schemas are persisted under <dataDir>/schemas as one JSON file per version.
// Validate enforces the latest registered schema when present; topics with no
// schema allow all payloads.
package schema

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"github.com/iskorotkov/avro/v2"
	"github.com/jatin711-debug/cronos_db_golang/pkg/utils"
)

// Type identifies the schema format.
type Type string

const (
	// TypeJSON is a JSON Schema definition.
	TypeJSON Type = "json"
	// TypeAvro is an Apache Avro schema.
	TypeAvro Type = "avro"
	// TypeProtobuf is a Protocol Buffers message type (optionally with descriptor).
	TypeProtobuf Type = "protobuf"
)

// Schema represents a versioned schema for a topic.
type Schema struct {
	// Topic is the topic this schema applies to.
	Topic string `json:"topic"`
	// Version is the monotonic schema version for the topic (starts at 1).
	Version int `json:"version"`
	// Type is the schema format (json, avro, or protobuf).
	Type Type `json:"type"`
	// Definition is the schema body (JSON Schema text, Avro JSON, or message name).
	Definition string `json:"definition"`
	// Hash is an FNV-64a content hash of Definition and optional Descriptor.
	Hash uint64 `json:"hash"`
	// Descriptor holds FileDescriptorProto bytes for protobuf dynamic validation.
	Descriptor []byte `json:"descriptor,omitempty"`

	// Cached compiled representations populated at Register/Load time so hot-path
	// Validate calls do not re-parse schema definitions on every publish.
	parsedJSON *compiledJSONSchema
	parsedAvro avro.Schema
	// legacyJSON is set instead of parsedJSON for a JSON definition stored
	// before v0.15.0 that full validation cannot compile; see
	// legacy_json_schema.go.
	legacyJSON map[string]any
}

func validateSchemaTopic(topic string) error {
	if topic == "" || strings.TrimSpace(topic) == "" {
		return fmt.Errorf("topic is required")
	}
	if len(topic) > 255 {
		return fmt.Errorf("topic exceeds 255 characters")
	}
	if topic == "." || topic == ".." || strings.ContainsAny(topic, "/\\\x00") || strings.Contains(topic, "..") {
		return fmt.Errorf("invalid topic name %q", topic)
	}
	return nil
}

func compileSchema(s *Schema) error {
	switch s.Type {
	case TypeJSON:
		parsed, err := parseJSONSchema(s.Definition)
		if err != nil {
			return err
		}
		s.parsedJSON = parsed
	case TypeAvro:
		parsed, err := parseAvroSchema(s.Definition)
		if err != nil {
			return err
		}
		s.parsedAvro = parsed
	case TypeProtobuf:
	default:
		return fmt.Errorf("unsupported schema type %q", s.Type)
	}
	return nil
}

// CompatibilityMode defines schema evolution policy when registering a new version.
type CompatibilityMode string

const (
	// CompatNone skips compatibility checks on registration.
	CompatNone CompatibilityMode = "NONE"
	// CompatBackward requires new schemas to be readable by consumers of the old schema.
	CompatBackward CompatibilityMode = "BACKWARD"
	// CompatForward requires old data to be readable under the new schema.
	CompatForward CompatibilityMode = "FORWARD"
	// CompatFull requires both backward and forward compatibility.
	CompatFull CompatibilityMode = "FULL"
)

// Registry manages topic schemas with versioning and on-disk persistence.
type Registry struct {
	mu          sync.RWMutex
	schemas     map[string][]Schema          // topic -> sorted by version ascending
	compatModes map[string]CompatibilityMode // topic -> compatibility mode
	dir         string
}

// NewRegistry creates a schema registry.
func NewRegistry(dataDir string) (*Registry, error) {
	dir := filepath.Join(dataDir, "schemas")
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, fmt.Errorf("create schema dir: %w", err)
	}
	r := &Registry{
		schemas:     make(map[string][]Schema),
		compatModes: make(map[string]CompatibilityMode),
		dir:         dir,
	}
	if err := r.Load(); err != nil {
		return nil, err
	}
	return r, nil
}

// Register adds a new schema version for a topic.
func (r *Registry) Register(topic string, schemaType Type, definition string) (int, error) {
	return r.RegisterWithDescriptor(topic, schemaType, definition, nil)
}

// RegisterWithDescriptor adds a new schema version with an optional protobuf descriptor.
func (r *Registry) RegisterWithDescriptor(topic string, schemaType Type, definition string, descriptor []byte) (int, error) {
	if err := validateSchemaTopic(topic); err != nil {
		return 0, err
	}
	h := fnv.New64a()
	h.Write([]byte(definition))
	if len(descriptor) > 0 {
		h.Write(descriptor)
	}
	hash := h.Sum64()

	r.mu.Lock()
	defer r.mu.Unlock()

	versions := r.schemas[topic]
	newVersion := 1
	if len(versions) > 0 {
		last := versions[len(versions)-1]
		if last.Hash == hash {
			return last.Version, nil // Idempotent
		}
		// Compatibility check
		mode := r.compatModes[topic]
		if mode == "" {
			mode = CompatBackward
		}
		if mode != CompatNone {
			if err := checkCompatibility(last, Schema{Topic: topic, Type: schemaType, Definition: definition, Descriptor: descriptor}, mode); err != nil {
				return 0, fmt.Errorf("incompatible schema: %w", err)
			}
		}
		newVersion = last.Version + 1
	}

	schema := Schema{
		Topic:      topic,
		Version:    newVersion,
		Type:       schemaType,
		Definition: definition,
		Hash:       hash,
		Descriptor: descriptor,
	}
	if err := compileSchema(&schema); err != nil {
		return 0, err
	}

	// Persist atomically before publishing in memory so a disk failure never
	// leaves in-memory state ahead of disk.
	if err := r.persist(schema); err != nil {
		return 0, err
	}
	r.schemas[topic] = append(versions, schema)
	return newVersion, nil
}

// SetCompatibility sets the compatibility mode for a topic.
func (r *Registry) SetCompatibility(topic string, mode CompatibilityMode) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.compatModes[topic] = mode
}

// Get returns the latest schema for a topic.
func (r *Registry) Get(topic string) (Schema, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	versions, ok := r.schemas[topic]
	if !ok || len(versions) == 0 {
		return Schema{}, false
	}
	return versions[len(versions)-1], true
}

// GetVersion returns a specific schema version.
func (r *Registry) GetVersion(topic string, version int) (Schema, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	versions, ok := r.schemas[topic]
	if !ok {
		return Schema{}, false
	}
	for _, s := range versions {
		if s.Version == version {
			return s, true
		}
	}
	return Schema{}, false
}

// Validate checks if a payload conforms to the latest schema.
// For JSON schemas, performs basic structural validation.
// For AVRO schemas, validates binary-encoded data against the schema.
// For PROTOBUF schemas, validates well-known types or notes full validation requires descriptor.
func (r *Registry) Validate(topic string, payload []byte) error {
	schema, ok := r.Get(topic)
	if !ok {
		return nil // No schema registered = allow all
	}

	switch schema.Type {
	case TypeJSON:
		if schema.parsedJSON != nil {
			return validateCompiledJSONSchema(schema.parsedJSON, payload)
		}
		if schema.legacyJSON != nil {
			return validateLegacyJSONSchema(schema.legacyJSON, payload)
		}
		return validateJSONSchema(schema.Definition, payload)
	case TypeAvro:
		if schema.parsedAvro != nil {
			return validateCompiledAvro(schema.parsedAvro, payload)
		}
		return validateAvro(schema.Definition, payload)
	case TypeProtobuf:
		return validateProtobuf(schema.Definition, payload, schema.Descriptor)
	default:
		return fmt.Errorf("unsupported schema type %q", schema.Type)
	}
}

// SchemaSummary is a lightweight summary of a registered topic suitable for
// admin/listing APIs.
type SchemaSummary struct {
	// Topic is the registered topic name.
	Topic string
	// LatestVersion is the highest schema version for the topic.
	LatestVersion int
	// CompatibilityMode is the evolution policy (defaults to BACKWARD if unset).
	CompatibilityMode CompatibilityMode
}

// List returns a summary for every topic registered in the registry,
// ordered by topic name. If no schemas are registered the result is empty
// (not nil), which makes the wire response shape stable.
func (r *Registry) List() []SchemaSummary {
	r.mu.RLock()
	defer r.mu.RUnlock()

	topics := make([]string, 0, len(r.schemas))
	for topic := range r.schemas {
		topics = append(topics, topic)
	}
	sort.Strings(topics)

	summaries := make([]SchemaSummary, 0, len(topics))
	for _, topic := range topics {
		versions := r.schemas[topic]
		if len(versions) == 0 {
			continue
		}
		latest := versions[len(versions)-1]
		mode := r.compatModes[topic]
		if mode == "" {
			mode = CompatBackward
		}
		summaries = append(summaries, SchemaSummary{
			Topic:             topic,
			LatestVersion:     latest.Version,
			CompatibilityMode: mode,
		})
	}
	return summaries
}

// Load reads all schema JSON files from the registry directory into memory.
// Invalid or unreadable files fail the load without replacing the active registry.
// Versions for each topic are sorted ascending.
func (r *Registry) Load() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	loaded := make(map[string][]Schema)
	entries, err := os.ReadDir(r.dir)
	if err != nil {
		return fmt.Errorf("read schema dir: %w", err)
	}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		data, err := os.ReadFile(filepath.Join(r.dir, entry.Name()))
		if err != nil {
			return fmt.Errorf("read schema %s: %w", entry.Name(), err)
		}
		var s Schema
		if err := json.Unmarshal(data, &s); err != nil {
			return fmt.Errorf("decode schema %s: %w", entry.Name(), err)
		}
		if err := validateSchemaTopic(s.Topic); err != nil {
			return fmt.Errorf("schema %s has invalid topic: %w", entry.Name(), err)
		}
		if s.Version < 1 || strings.TrimSpace(s.Definition) == "" {
			return fmt.Errorf("schema %s requires topic, positive version and definition", entry.Name())
		}
		if err := compileSchema(&s); err != nil {
			if s.Type != TypeJSON {
				return fmt.Errorf("schema %s invalid definition: %w", entry.Name(), err)
			}
			legacy, legacyErr := parseLegacyJSONSchema(s.Definition)
			if legacyErr != nil {
				return fmt.Errorf("schema %s invalid definition: %w", entry.Name(), err)
			}
			s.legacyJSON = legacy
			slog.Warn("stored JSON schema does not compile under full JSON Schema validation; "+
				"enforcing only type, properties, required and items for it as before v0.15.0. "+
				"Correct the definition or add a corrected version to enable full validation",
				"topic", s.Topic, "version", s.Version, "file", entry.Name(), "error", err)
		}
		loaded[s.Topic] = append(loaded[s.Topic], s)
	}
	// Sort versions ascending for each topic
	for topic, versions := range loaded {
		sort.Slice(versions, func(i, j int) bool {
			return versions[i].Version < versions[j].Version
		})
		for i := 1; i < len(versions); i++ {
			if versions[i-1].Version == versions[i].Version {
				return fmt.Errorf("duplicate schema version %d for topic %q", versions[i].Version, topic)
			}
		}
		loaded[topic] = versions
	}
	r.schemas = loaded
	return nil
}

func (r *Registry) persist(s Schema) error {
	if err := validateSchemaTopic(s.Topic); err != nil {
		return err
	}
	filename := fmt.Sprintf("%s_v%d.json", s.Topic, s.Version)
	path := filepath.Join(r.dir, filename)
	if filepath.Dir(path) != filepath.Clean(r.dir) {
		return fmt.Errorf("schema path escapes registry directory")
	}
	data, err := json.Marshal(s)
	if err != nil {
		return err
	}
	return utils.AtomicWriteFile(path, data, 0600)
}
