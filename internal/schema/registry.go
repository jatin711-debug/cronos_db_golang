// Package schema implements a durable topic schema registry with versioning,
// compatibility checks, and payload validation for JSON, Avro, and Protobuf.
//
// Schemas are persisted under <dataDir>/schemas as one JSON file per version,
// and compatibility modes in <dataDir>/schemas/compatibility-modes. Validate
// enforces the latest registered schema when present; topics with no schema
// allow all payloads.
//
// In a cluster the registry is a copy of the schemas the cluster metadata log
// holds (ApplyReplicated), which take precedence over the node's own files,
// and the files mirror them. Schemas a node holds only in its own files, as
// every node did before schemas were replicated, stay enforced on that node
// until they are imported into the cluster (LocalTopics).
package schema

import (
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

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

// ValidateTopic checks that topic can name a schema: it is not empty, not
// longer than 255 characters, and holds no path separators.
func ValidateTopic(topic string) error { return validateSchemaTopic(topic) }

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

// HashOf returns the content hash a schema version records: FNV-64a of the
// definition and the descriptor, if any.
func HashOf(definition string, descriptor []byte) uint64 {
	h := fnv.New64a()
	h.Write([]byte(definition))
	if len(descriptor) > 0 {
		h.Write(descriptor)
	}
	return h.Sum64()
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

// compileStored compiles a definition that was accepted before: one stored on
// disk, or committed by the cluster. A JSON definition that full validation
// cannot compile falls back to the subset enforced before v0.15.0 (see
// legacy_json_schema.go). source names where it came from, for the warning.
func compileStored(s *Schema, source string) error {
	err := compileSchema(s)
	if err == nil {
		return nil
	}
	if s.Type != TypeJSON {
		return err
	}
	legacy, legacyErr := parseLegacyJSONSchema(s.Definition)
	if legacyErr != nil {
		return err
	}
	s.legacyJSON = legacy
	slog.Warn("stored JSON schema does not compile under full JSON Schema validation; "+
		"enforcing only type, properties, required and items for it as before v0.15.0. "+
		"Correct the definition or add a corrected version to enable full validation",
		"topic", s.Topic, "version", s.Version, "source", source, "error", err)
	return nil
}

// PrepareNext checks a definition proposed for topic, whose latest version is
// latest (nil when it has none), under compatibility mode, and returns the
// version to register: compiled, hashed and numbered after latest. When the
// definition and its type are latest's, unchanged is set and latest is returned
// instead.
func PrepareNext(latest *Schema, mode CompatibilityMode, topic string, schemaType Type, definition string, descriptor []byte) (next Schema, unchanged bool, err error) {
	if err := validateSchemaTopic(topic); err != nil {
		return Schema{}, false, err
	}
	hash := HashOf(definition, descriptor)
	// The hash covers the text alone, and one text can be a definition of more
	// than one type: {"type":"string"} is both JSON Schema and Avro.
	if latest != nil && latest.Hash == hash && latest.Type == schemaType {
		return *latest, true, nil // Idempotent
	}
	newVersion := 1
	if latest != nil {
		if mode == "" {
			mode = CompatBackward
		}
		if mode != CompatNone {
			if err := checkCompatibility(*latest, Schema{Topic: topic, Type: schemaType, Definition: definition, Descriptor: descriptor}, mode); err != nil {
				return Schema{}, false, fmt.Errorf("incompatible schema: %w", err)
			}
		}
		newVersion = latest.Version + 1
	}
	next = Schema{
		Topic:      topic,
		Version:    newVersion,
		Type:       schemaType,
		Definition: definition,
		Hash:       hash,
		Descriptor: descriptor,
	}
	if err := compileSchema(&next); err != nil {
		return Schema{}, false, err
	}
	return next, false, nil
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

// compatibilityFile holds the topics' compatibility modes, as a JSON object
// of topic to mode. Its name does not end in .json, which marks schema files.
const compatibilityFile = "compatibility-modes"

// ErrReplicatedTopic answers a change made on this node alone to a topic
// whose schemas the cluster keeps.
var ErrReplicatedTopic = errors.New("the cluster keeps this topic's schemas; change them through the cluster")

// Registry manages topic schemas with versioning and on-disk persistence.
type Registry struct {
	mu sync.RWMutex
	// schemas and compatModes are this node's own: read from its files, or
	// registered on it alone. Versions are sorted ascending.
	schemas     map[string][]Schema
	compatModes map[string]CompatibilityMode
	// replicated holds what the cluster metadata log holds for each topic
	// (ApplyReplicated). A topic's replicated versions, once it has any,
	// replace its own, and its replicated mode, once set, its own.
	replicated map[string]*replicatedTopic
	// files is what each schema file holds, by topic and version, and
	// fileModes what the compatibility file holds.
	files     map[string]map[int]schemaFile
	fileModes map[string]CompatibilityMode
	dir       string
}

type replicatedTopic struct {
	versions []Schema
	mode     CompatibilityMode
}

type schemaFile struct {
	name   string
	schema Schema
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
		replicated:  make(map[string]*replicatedTopic),
		files:       make(map[string]map[int]schemaFile),
		fileModes:   make(map[string]CompatibilityMode),
		dir:         dir,
	}
	if err := r.Load(); err != nil {
		return nil, err
	}
	return r, nil
}

// versionsLocked returns the versions enforced for topic. The caller holds mu.
func (r *Registry) versionsLocked(topic string) []Schema {
	if rt := r.replicated[topic]; rt != nil && len(rt.versions) > 0 {
		return rt.versions
	}
	return r.schemas[topic]
}

// modeLocked returns the compatibility mode in force for topic. The caller
// holds mu.
func (r *Registry) modeLocked(topic string) CompatibilityMode {
	if rt := r.replicated[topic]; rt != nil && rt.mode != "" {
		return rt.mode
	}
	if mode := r.compatModes[topic]; mode != "" {
		return mode
	}
	return CompatBackward
}

// Register adds a new schema version for a topic.
func (r *Registry) Register(topic string, schemaType Type, definition string) (int, error) {
	return r.RegisterWithDescriptor(topic, schemaType, definition, nil)
}

// RegisterWithDescriptor adds a new schema version with an optional protobuf descriptor.
func (r *Registry) RegisterWithDescriptor(topic string, schemaType Type, definition string, descriptor []byte) (int, error) {
	version, _, err := r.RegisterWithCompatibility(topic, schemaType, definition, descriptor, "")
	return version, err
}

// RegisterWithCompatibility registers a schema version on this node alone,
// checked against the latest under mode, and makes mode the topic's
// compatibility mode, unless it is "": then the topic's mode applies. It
// returns the version, which is the latest's when the definition is
// unchanged, and the topic's mode. A topic whose schemas the cluster keeps
// is refused with ErrReplicatedTopic.
func (r *Registry) RegisterWithCompatibility(topic string, schemaType Type, definition string, descriptor []byte, mode CompatibilityMode) (int, CompatibilityMode, error) {
	if err := validateSchemaTopic(topic); err != nil {
		return 0, "", err
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.replicated[topic] != nil {
		return 0, "", ErrReplicatedTopic
	}

	effective := mode
	if effective == "" {
		effective = r.modeLocked(topic)
	}
	versions := r.schemas[topic]
	var latest *Schema
	if len(versions) > 0 {
		latest = &versions[len(versions)-1]
	}
	next, unchanged, err := PrepareNext(latest, effective, topic, schemaType, definition, descriptor)
	if err != nil {
		return 0, "", err
	}
	if !unchanged {
		// Persist atomically before publishing in memory so a disk failure never
		// leaves in-memory state ahead of disk.
		if err := r.writeFileLocked(next); err != nil {
			return 0, "", err
		}
		r.schemas[topic] = append(versions, next)
	}
	if mode != "" && r.compatModes[topic] != mode {
		r.compatModes[topic] = mode
		if err := r.writeModesLocked(); err != nil {
			return 0, "", err
		}
	}
	return next.Version, r.modeLocked(topic), nil
}

// SetCompatibility sets the compatibility mode for a topic on this node
// alone and saves it. A topic whose schemas the cluster keeps is refused
// with ErrReplicatedTopic.
func (r *Registry) SetCompatibility(topic string, mode CompatibilityMode) error {
	if err := validateSchemaTopic(topic); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.replicated[topic] != nil {
		return ErrReplicatedTopic
	}
	r.compatModes[topic] = mode
	return r.writeModesLocked()
}

// Get returns the latest schema for a topic.
func (r *Registry) Get(topic string) (Schema, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	versions := r.versionsLocked(topic)
	if len(versions) == 0 {
		return Schema{}, false
	}
	return versions[len(versions)-1], true
}

// GetVersion returns a specific schema version.
func (r *Registry) GetVersion(topic string, version int) (Schema, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	for _, s := range r.versionsLocked(topic) {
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

	seen := make(map[string]bool, len(r.schemas)+len(r.replicated))
	topics := make([]string, 0, len(r.schemas)+len(r.replicated))
	for topic := range r.schemas {
		seen[topic] = true
		topics = append(topics, topic)
	}
	for topic := range r.replicated {
		if !seen[topic] {
			topics = append(topics, topic)
		}
	}
	sort.Strings(topics)

	summaries := make([]SchemaSummary, 0, len(topics))
	for _, topic := range topics {
		versions := r.versionsLocked(topic)
		if len(versions) == 0 {
			continue
		}
		summaries = append(summaries, SchemaSummary{
			Topic:             topic,
			LatestVersion:     versions[len(versions)-1].Version,
			CompatibilityMode: r.modeLocked(topic),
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
	files := make(map[string]map[int]schemaFile)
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
		if err := compileStored(&s, entry.Name()); err != nil {
			return fmt.Errorf("schema %s invalid definition: %w", entry.Name(), err)
		}
		loaded[s.Topic] = append(loaded[s.Topic], s)
		if files[s.Topic] == nil {
			files[s.Topic] = make(map[int]schemaFile)
		}
		files[s.Topic][s.Version] = schemaFile{name: entry.Name(), schema: s}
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
	modes, err := r.readModes()
	if err != nil {
		return err
	}
	r.schemas = loaded
	r.files = files
	r.compatModes = modes
	r.fileModes = maps.Clone(modes)
	return nil
}

// readModes reads the compatibility file; a missing one holds no modes.
func (r *Registry) readModes() (map[string]CompatibilityMode, error) {
	data, err := os.ReadFile(filepath.Join(r.dir, compatibilityFile))
	if errors.Is(err, os.ErrNotExist) {
		return make(map[string]CompatibilityMode), nil
	}
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", compatibilityFile, err)
	}
	var raw map[string]string
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil, fmt.Errorf("decode %s: %w", compatibilityFile, err)
	}
	modes := make(map[string]CompatibilityMode, len(raw))
	for topic, value := range raw {
		if err := validateSchemaTopic(topic); err != nil {
			return nil, fmt.Errorf("%s: %w", compatibilityFile, err)
		}
		mode, err := ParseCompatibilityMode(value)
		if err != nil {
			return nil, fmt.Errorf("%s: topic %q: %w", compatibilityFile, topic, err)
		}
		modes[topic] = mode
	}
	return modes, nil
}

// writeModesLocked saves the modes in force that were set explicitly, when
// they differ from what the file holds. The caller holds mu.
func (r *Registry) writeModesLocked() error {
	want := maps.Clone(r.compatModes)
	for topic, rt := range r.replicated {
		if rt.mode != "" {
			want[topic] = rt.mode
		}
	}
	if maps.Equal(want, r.fileModes) {
		return nil
	}
	data, err := json.Marshal(want)
	if err != nil {
		return err
	}
	if err := utils.AtomicWriteFile(filepath.Join(r.dir, compatibilityFile), data, 0600); err != nil {
		return fmt.Errorf("save compatibility modes: %w", err)
	}
	r.fileModes = want
	return nil
}

// writeFileLocked saves a schema version as <topic>_v<version>.json. The
// caller holds mu.
func (r *Registry) writeFileLocked(s Schema) error {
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
	if err := utils.AtomicWriteFile(path, data, 0600); err != nil {
		return err
	}
	if r.files[s.Topic] == nil {
		r.files[s.Topic] = make(map[int]schemaFile)
	}
	r.files[s.Topic][s.Version] = schemaFile{name: filename, schema: s}
	return nil
}

// setAsideLocked renames the file holding a topic's version so that it is no
// longer loaded, and keeps it for the operator as <name>.conflict. The caller
// holds mu.
func (r *Registry) setAsideLocked(topic string, version int, why string) {
	file, ok := r.files[topic][version]
	if !ok {
		return
	}
	from := filepath.Join(r.dir, file.name)
	to := from + ".conflict"
	if _, err := os.Stat(to); err == nil {
		to = fmt.Sprintf("%s.conflict-%d", from, time.Now().UnixNano())
	}
	if err := os.Rename(from, to); err != nil && !errors.Is(err, os.ErrNotExist) {
		slog.Error("could not set aside a schema file the cluster's schemas replace; it will be loaded again at the next start",
			"topic", topic, "version", version, "file", from, "error", err)
		return
	}
	delete(r.files[topic], version)
	slog.Warn("set aside a schema file of this node: "+why,
		"topic", topic, "version", version, "kept_as", to)
}
