package schema

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// AuditStatus describes how a stored schema file behaves under strict v0.15+
// compilation.
type AuditStatus string

const (
	// AuditStatusValid means the stored schema compiles strictly under full
	// validation.
	AuditStatusValid AuditStatus = "valid"
	// AuditStatusLegacyFallback means a stored JSON schema does not compile
	// under full Draft-07 / Draft 2020-12 validation and falls back to the
	// pre-v0.15.0 subset (type, properties, required, items) on Load.
	AuditStatusLegacyFallback AuditStatus = "legacy_fallback"
	// AuditStatusInvalid means the file cannot be loaded at all (malformed
	// JSON, invalid topic/version, or unsupported schema type) and will prevent
	// server startup.
	AuditStatusInvalid AuditStatus = "invalid"
)

// AuditEntry summarizes the strict-compilation check of one file in
// <dataDir>/schemas.
type AuditEntry struct {
	File    string      `json:"file"`
	Topic   string      `json:"topic,omitempty"`
	Version int         `json:"version,omitempty"`
	Type    Type        `json:"type,omitempty"`
	Status  AuditStatus `json:"status"`
	Error   string      `json:"error,omitempty"`
}

// ParseType parses a schema format name ("json", "avro", "protobuf").
func ParseType(s string) (Type, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case string(TypeJSON):
		return TypeJSON, nil
	case string(TypeAvro):
		return TypeAvro, nil
	case string(TypeProtobuf):
		return TypeProtobuf, nil
	default:
		return "", fmt.Errorf("unsupported schema type %q (expected json, avro, or protobuf)", s)
	}
}

// ParseCompatibilityMode parses a compatibility policy string (NONE, BACKWARD,
// FORWARD, FULL).
func ParseCompatibilityMode(s string) (CompatibilityMode, error) {
	switch strings.ToUpper(strings.TrimSpace(s)) {
	case string(CompatNone):
		return CompatNone, nil
	case string(CompatBackward):
		return CompatBackward, nil
	case string(CompatForward):
		return CompatForward, nil
	case string(CompatFull):
		return CompatFull, nil
	default:
		return "", fmt.Errorf("unsupported compatibility mode %q (expected NONE, BACKWARD, FORWARD, or FULL)", s)
	}
}

// ValidateDefinition strictly compiles a schema definition without registering
// it. Returns nil if the definition is valid for new registration.
func ValidateDefinition(schemaType Type, definition string) error {
	if strings.TrimSpace(definition) == "" {
		return fmt.Errorf("schema definition is required")
	}
	s := Schema{Type: schemaType, Definition: definition}
	return compileSchema(&s)
}

// ValidatePayload compiles definition strictly and validates payload against it.
func ValidatePayload(schemaType Type, definition string, payload []byte) error {
	if strings.TrimSpace(definition) == "" {
		return fmt.Errorf("schema definition is required")
	}
	s := Schema{Type: schemaType, Definition: definition}
	if err := compileSchema(&s); err != nil {
		return err
	}
	switch s.Type {
	case TypeJSON:
		return validateCompiledJSONSchema(s.parsedJSON, payload)
	case TypeAvro:
		return validateCompiledAvro(s.parsedAvro, payload)
	case TypeProtobuf:
		return validateProtobuf(s.Definition, payload, nil)
	default:
		return fmt.Errorf("unsupported schema type %q", s.Type)
	}
}

// Compatibility returns the configured compatibility mode for topic (or
// CompatBackward if none was explicitly set).
func (r *Registry) Compatibility(topic string) CompatibilityMode {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if mode := r.compatModes[topic]; mode != "" {
		return mode
	}
	return CompatBackward
}

// ValidateRegistration performs a dry-run check of registering definition for
// topic without modifying the registry or writing to disk: it validates topic,
// compiles definition strictly, and checks compatibility against the latest
// registered version (if any) using mode (or the topic's configured mode when
// mode is empty).
func (r *Registry) ValidateRegistration(topic string, schemaType Type, definition string, mode CompatibilityMode) error {
	if topic != "" {
		if err := validateSchemaTopic(topic); err != nil {
			return err
		}
	}
	if err := ValidateDefinition(schemaType, definition); err != nil {
		return err
	}
	if topic == "" {
		return nil
	}
	r.mu.RLock()
	versions := r.schemas[topic]
	effectiveMode := mode
	if effectiveMode == "" {
		effectiveMode = r.compatModes[topic]
	}
	if effectiveMode == "" {
		effectiveMode = CompatBackward
	}
	var last Schema
	hasLast := len(versions) > 0
	if hasLast {
		last = versions[len(versions)-1]
	}
	r.mu.RUnlock()

	if hasLast && effectiveMode != CompatNone {
		if err := checkCompatibility(last, Schema{Topic: topic, Type: schemaType, Definition: definition}, effectiveMode); err != nil {
			return fmt.Errorf("incompatible schema: %w", err)
		}
	}
	return nil
}

// AuditDir inspects every stored schema JSON file in <dataDir>/schemas without
// modifying disk and reports whether each file compiles strictly under v0.15+,
// falls back to legacy pre-v0.15.0 validation, or fails to load.
func AuditDir(dataDir string) ([]AuditEntry, error) {
	dir := filepath.Join(dataDir, "schemas")
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return []AuditEntry{}, nil
		}
		return nil, fmt.Errorf("read schema dir: %w", err)
	}
	var results []AuditEntry
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		res := AuditEntry{File: entry.Name()}
		data, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil {
			res.Status = AuditStatusInvalid
			res.Error = fmt.Sprintf("read file: %v", err)
			results = append(results, res)
			continue
		}
		var s Schema
		if err := json.Unmarshal(data, &s); err != nil {
			res.Status = AuditStatusInvalid
			res.Error = fmt.Sprintf("decode schema JSON: %v", err)
			results = append(results, res)
			continue
		}
		res.Topic = s.Topic
		res.Version = s.Version
		res.Type = s.Type
		if err := validateSchemaTopic(s.Topic); err != nil {
			res.Status = AuditStatusInvalid
			res.Error = err.Error()
			results = append(results, res)
			continue
		}
		if s.Version < 1 || strings.TrimSpace(s.Definition) == "" {
			res.Status = AuditStatusInvalid
			res.Error = "requires positive version and non-empty definition"
			results = append(results, res)
			continue
		}
		if err := compileSchema(&s); err != nil {
			if s.Type == TypeJSON {
				if _, legacyErr := parseLegacyJSONSchema(s.Definition); legacyErr == nil {
					res.Status = AuditStatusLegacyFallback
					res.Error = err.Error()
					results = append(results, res)
					continue
				}
			}
			res.Status = AuditStatusInvalid
			res.Error = err.Error()
			results = append(results, res)
			continue
		}
		res.Status = AuditStatusValid
		results = append(results, res)
	}
	sort.Slice(results, func(i, j int) bool {
		return results[i].File < results[j].File
	})
	return results, nil
}
