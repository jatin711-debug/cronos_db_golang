package schema

import (
	"fmt"

	"github.com/iskorotkov/avro/v2"
)

// Publish limits payloads to 4 MiB. Bound decoder allocations as well: Avro
// block counts come from the payload and need independent array/map limits.
var avroValidationCodec = avro.Config{
	MaxByteSliceSize:  4 << 20,
	MaxSliceAllocSize: 65_536,
	MaxMapAllocSize:   65_536,
}.Freeze()

func parseAvroSchema(schemaDef string) (avro.Schema, error) {
	schema, err := avro.Parse(schemaDef)
	if err != nil {
		return nil, fmt.Errorf("parse avro schema: %w", err)
	}
	return schema, nil
}

// validateAvro validates that binary payload conforms to an Avro schema definition.
func validateAvro(schemaDef string, payload []byte) error {
	schema, err := parseAvroSchema(schemaDef)
	if err != nil {
		return err
	}
	return validateCompiledAvro(schema, payload)
}

func validateCompiledAvro(schema avro.Schema, payload []byte) error {
	// Unmarshal into a generic map — any decode error means payload doesn't match schema
	var dummy map[string]interface{}
	if err := avroValidationCodec.Unmarshal(schema, payload, &dummy); err != nil {
		return fmt.Errorf("avro decode mismatch: %w", err)
	}
	return nil
}
