package schema

import (
	"encoding/json"
	"fmt"
)

// Before v0.15.0 the registry accepted any JSON object as a JSON Schema
// definition and enforced only type, properties, required and items. A stored
// definition that the full validator now refuses to compile (an ECMAScript
// lookahead pattern RE2 cannot parse, an external $ref, an empty enum, ...)
// keeps that subset when it is loaded, so upgrading a node never stops it from
// starting and never loosens what a topic enforced before. Correcting the
// definition, or adding a version that compiles, moves the topic to full
// validation.

// parseLegacyJSONSchema parses a definition as v0.14.3 did.
func parseLegacyJSONSchema(schemaDef string) (map[string]any, error) {
	var schema map[string]any
	if err := json.Unmarshal([]byte(schemaDef), &schema); err != nil {
		return nil, fmt.Errorf("parse json schema: %w", err)
	}
	if schema == nil {
		return nil, fmt.Errorf("parse json schema: expected JSON object")
	}
	return schema, nil
}

// validateLegacyJSONSchema validates a payload with the v0.14.3 subset.
func validateLegacyJSONSchema(schema map[string]any, payload []byte) error {
	var value any
	if err := json.Unmarshal(payload, &value); err != nil {
		return fmt.Errorf("invalid json payload: %w", err)
	}
	return validateLegacyJSONValue(schema, value)
}

func validateLegacyJSONValue(schema map[string]any, value any) error {
	if schema == nil {
		return nil
	}

	typ, _ := schema["type"].(string)
	if typ != "" {
		if err := checkJSONType(typ, value); err != nil {
			return err
		}
	}

	switch typ {
	case "object":
		obj, ok := value.(map[string]any)
		if !ok {
			return fmt.Errorf("expected object, got %T", value)
		}
		if required, ok := schema["required"].([]any); ok {
			for _, entry := range required {
				name, ok := entry.(string)
				if !ok {
					continue
				}
				if _, exists := obj[name]; !exists {
					return fmt.Errorf("missing required property %q", name)
				}
			}
		}
		if props, ok := schema["properties"].(map[string]any); ok {
			for name, propSchema := range props {
				propMap, ok := propSchema.(map[string]any)
				if !ok {
					continue
				}
				if v, exists := obj[name]; exists {
					if err := validateLegacyJSONValue(propMap, v); err != nil {
						return fmt.Errorf("property %q: %w", name, err)
					}
				}
			}
		}
	case "array":
		arr, ok := value.([]any)
		if !ok {
			return fmt.Errorf("expected array, got %T", value)
		}
		if itemsSchema, ok := schema["items"].(map[string]any); ok {
			for i, item := range arr {
				if err := validateLegacyJSONValue(itemsSchema, item); err != nil {
					return fmt.Errorf("item %d: %w", i, err)
				}
			}
		}
	}

	return nil
}
