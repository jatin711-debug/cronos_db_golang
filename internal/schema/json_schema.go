package schema

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"
)

const maxJSONSchemaDepth = 64

// compiledJSONSchema is a pre-compiled representation of a JSON Schema
// (Draft-07 / Draft 2020-12 core validation keywords) built once at
// Register/Load time so hot-path Validate calls avoid re-parsing or regex
// compilation.
type compiledJSONSchema struct {
	always *bool

	refTarget *compiledJSONSchema

	types []string

	hasConst bool
	constVal any
	hasEnum  bool
	enumVals []any

	// String constraints
	minLength *int
	maxLength *int
	pattern   *regexp.Regexp
	patternRe string

	// Numeric constraints
	minimum          *big.Rat
	exclusiveMinBool bool
	maximum          *big.Rat
	exclusiveMaxBool bool
	exclusiveMin     *big.Rat
	exclusiveMax     *big.Rat
	multipleOf       *big.Rat

	// Object constraints
	required             []string
	properties           map[string]*compiledJSONSchema
	patternProperties    []compiledPatternProperty
	additionalProperties *compiledJSONSchema
	minProperties        *int
	maxProperties        *int
	propertyNames        *compiledJSONSchema
	dependentRequired    map[string][]string
	dependentSchemas     map[string]*compiledJSONSchema

	// Array constraints
	prefixItems     []*compiledJSONSchema
	items           *compiledJSONSchema
	tupleItems      []*compiledJSONSchema
	additionalItems *compiledJSONSchema
	minItems        *int
	maxItems        *int
	uniqueItems     bool
	contains        *compiledJSONSchema
	minContains     *int
	maxContains     *int

	// Combinators and conditionals
	allOf     []*compiledJSONSchema
	anyOf     []*compiledJSONSchema
	oneOf     []*compiledJSONSchema
	not       *compiledJSONSchema
	ifSchema  *compiledJSONSchema
	then      *compiledJSONSchema
	elseBlock *compiledJSONSchema
}

type compiledPatternProperty struct {
	raw string
	re  *regexp.Regexp
	sub *compiledJSONSchema
}

type jsonSchemaCompiler struct {
	root  map[string]any
	cache map[string]*compiledJSONSchema
}

func decodeJSONStrict(data []byte) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var value any
	if err := dec.Decode(&value); err != nil {
		return nil, err
	}
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		if err == nil {
			return nil, fmt.Errorf("unexpected trailing JSON token")
		}
		return nil, err
	}
	return value, nil
}

// parseJSONSchema parses and compiles a JSON Schema definition.
//
// Supported keywords (Draft-07 / Draft 2020-12 core validation):
//   - type (string or array of types), const, enum
//   - string: minLength, maxLength, pattern (RE2)
//   - number/integer: minimum, maximum, exclusiveMinimum, exclusiveMaximum, multipleOf
//   - object: required, properties, patternProperties, additionalProperties,
//     minProperties, maxProperties, propertyNames, dependentRequired, dependencies
//   - array: items, prefixItems, additionalItems, minItems, maxItems,
//     uniqueItems, contains, minContains, maxContains
//   - combinators: allOf, anyOf, oneOf, not, if/then/else
//   - local JSON Pointer $ref (#, #/$defs/..., #/definitions/...)
//
// External $ref URIs are rejected to prevent network/file lookups.
// Annotation and unrecognized keywords remain ignored.
func parseJSONSchema(schemaDef string) (*compiledJSONSchema, error) {
	raw, err := decodeJSONStrict([]byte(schemaDef))
	if err != nil {
		return nil, fmt.Errorf("parse json schema: %w", err)
	}
	rootObj, ok := raw.(map[string]any)
	if !ok || rootObj == nil {
		return nil, fmt.Errorf("parse json schema: expected JSON object")
	}
	c := &jsonSchemaCompiler{
		root:  rootObj,
		cache: make(map[string]*compiledJSONSchema),
	}
	compiled := &compiledJSONSchema{}
	c.cache["#"] = compiled
	if err := c.compileObjectInto(compiled, rootObj, 0); err != nil {
		return nil, fmt.Errorf("compile json schema: %w", err)
	}
	return compiled, nil
}

func (c *jsonSchemaCompiler) compileNode(raw any, depth int) (*compiledJSONSchema, error) {
	if depth > maxJSONSchemaDepth {
		return nil, fmt.Errorf("schema nesting exceeds maximum depth %d", maxJSONSchemaDepth)
	}
	switch v := raw.(type) {
	case bool:
		b := v
		return &compiledJSONSchema{always: &b}, nil
	case map[string]any:
		s := &compiledJSONSchema{}
		if err := c.compileObjectInto(s, v, depth); err != nil {
			return nil, err
		}
		return s, nil
	default:
		return nil, fmt.Errorf("schema must be an object or boolean, got %T", raw)
	}
}

func (c *jsonSchemaCompiler) compileObjectInto(s *compiledJSONSchema, obj map[string]any, depth int) error {
	if depth > maxJSONSchemaDepth {
		return fmt.Errorf("schema nesting exceeds maximum depth %d", maxJSONSchemaDepth)
	}

	if rawRef, exists := obj["$ref"]; exists {
		refStr, ok := rawRef.(string)
		if !ok || refStr == "" {
			return fmt.Errorf("$ref must be a non-empty string")
		}
		target, err := c.resolveRef(refStr, depth+1)
		if err != nil {
			return err
		}
		s.refTarget = target
	}

	if rawType, exists := obj["type"]; exists {
		types, err := parseSchemaTypes(rawType)
		if err != nil {
			return err
		}
		s.types = types
	}

	if rawConst, exists := obj["const"]; exists {
		s.hasConst = true
		s.constVal = rawConst
	}

	if rawEnum, exists := obj["enum"]; exists {
		arr, ok := rawEnum.([]any)
		if !ok || len(arr) == 0 {
			return fmt.Errorf("enum must be a non-empty array")
		}
		s.hasEnum = true
		s.enumVals = arr
	}

	// String keywords
	if v, ok, err := parseNonNegInt(obj, "minLength"); err != nil {
		return err
	} else if ok {
		s.minLength = &v
	}
	if v, ok, err := parseNonNegInt(obj, "maxLength"); err != nil {
		return err
	} else if ok {
		s.maxLength = &v
	}
	if rawPat, exists := obj["pattern"]; exists {
		pat, ok := rawPat.(string)
		if !ok {
			return fmt.Errorf("pattern must be a string")
		}
		re, err := regexp.Compile(pat)
		if err != nil {
			return fmt.Errorf("invalid pattern %q: %w", pat, err)
		}
		s.pattern = re
		s.patternRe = pat
	}

	// Numeric keywords
	if r, ok, err := parseSchemaRat(obj, "minimum"); err != nil {
		return err
	} else if ok {
		s.minimum = r
	}
	if r, ok, err := parseSchemaRat(obj, "maximum"); err != nil {
		return err
	} else if ok {
		s.maximum = r
	}
	if rawExMin, exists := obj["exclusiveMinimum"]; exists {
		switch v := rawExMin.(type) {
		case bool:
			s.exclusiveMinBool = v
		default:
			r, err := toBigRat(v)
			if err != nil {
				return fmt.Errorf("exclusiveMinimum: %w", err)
			}
			s.exclusiveMin = r
		}
	}
	if rawExMax, exists := obj["exclusiveMaximum"]; exists {
		switch v := rawExMax.(type) {
		case bool:
			s.exclusiveMaxBool = v
		default:
			r, err := toBigRat(v)
			if err != nil {
				return fmt.Errorf("exclusiveMaximum: %w", err)
			}
			s.exclusiveMax = r
		}
	}
	if r, ok, err := parseSchemaRat(obj, "multipleOf"); err != nil {
		return err
	} else if ok {
		if r.Sign() <= 0 {
			return fmt.Errorf("multipleOf must be strictly positive")
		}
		s.multipleOf = r
	}

	// Object keywords
	if rawReq, exists := obj["required"]; exists {
		list, err := parseStringArray(rawReq, "required")
		if err != nil {
			return err
		}
		s.required = list
	}
	if rawProps, exists := obj["properties"]; exists {
		propMap, ok := rawProps.(map[string]any)
		if !ok {
			return fmt.Errorf("properties must be an object")
		}
		s.properties = make(map[string]*compiledJSONSchema, len(propMap))
		for k, v := range propMap {
			sub, err := c.compileNode(v, depth+1)
			if err != nil {
				return fmt.Errorf("properties.%s: %w", k, err)
			}
			s.properties[k] = sub
		}
	}
	if rawPatProps, exists := obj["patternProperties"]; exists {
		ppMap, ok := rawPatProps.(map[string]any)
		if !ok {
			return fmt.Errorf("patternProperties must be an object")
		}
		s.patternProperties = make([]compiledPatternProperty, 0, len(ppMap))
		for pat, v := range ppMap {
			re, err := regexp.Compile(pat)
			if err != nil {
				return fmt.Errorf("patternProperties[%q]: invalid regex: %w", pat, err)
			}
			sub, err := c.compileNode(v, depth+1)
			if err != nil {
				return fmt.Errorf("patternProperties[%q]: %w", pat, err)
			}
			s.patternProperties = append(s.patternProperties, compiledPatternProperty{
				raw: pat,
				re:  re,
				sub: sub,
			})
		}
	}
	if rawAddProps, exists := obj["additionalProperties"]; exists {
		sub, err := c.compileNode(rawAddProps, depth+1)
		if err != nil {
			return fmt.Errorf("additionalProperties: %w", err)
		}
		s.additionalProperties = sub
	}
	if v, ok, err := parseNonNegInt(obj, "minProperties"); err != nil {
		return err
	} else if ok {
		s.minProperties = &v
	}
	if v, ok, err := parseNonNegInt(obj, "maxProperties"); err != nil {
		return err
	} else if ok {
		s.maxProperties = &v
	}
	if rawPropNames, exists := obj["propertyNames"]; exists {
		sub, err := c.compileNode(rawPropNames, depth+1)
		if err != nil {
			return fmt.Errorf("propertyNames: %w", err)
		}
		s.propertyNames = sub
	}
	if rawDepReq, exists := obj["dependentRequired"]; exists {
		depMap, ok := rawDepReq.(map[string]any)
		if !ok {
			return fmt.Errorf("dependentRequired must be an object")
		}
		s.dependentRequired = make(map[string][]string, len(depMap))
		for k, v := range depMap {
			req, err := parseStringArray(v, "dependentRequired."+k)
			if err != nil {
				return err
			}
			s.dependentRequired[k] = req
		}
	}
	if rawDeps, exists := obj["dependencies"]; exists {
		depMap, ok := rawDeps.(map[string]any)
		if !ok {
			return fmt.Errorf("dependencies must be an object")
		}
		for k, v := range depMap {
			if _, isArr := v.([]any); isArr {
				req, err := parseStringArray(v, "dependencies."+k)
				if err != nil {
					return err
				}
				if s.dependentRequired == nil {
					s.dependentRequired = make(map[string][]string)
				}
				s.dependentRequired[k] = append(s.dependentRequired[k], req...)
			} else {
				sub, err := c.compileNode(v, depth+1)
				if err != nil {
					return fmt.Errorf("dependencies.%s: %w", k, err)
				}
				if s.dependentSchemas == nil {
					s.dependentSchemas = make(map[string]*compiledJSONSchema)
				}
				s.dependentSchemas[k] = sub
			}
		}
	}
	if rawDepSchemas, exists := obj["dependentSchemas"]; exists {
		depMap, ok := rawDepSchemas.(map[string]any)
		if !ok {
			return fmt.Errorf("dependentSchemas must be an object")
		}
		if s.dependentSchemas == nil {
			s.dependentSchemas = make(map[string]*compiledJSONSchema, len(depMap))
		}
		for k, v := range depMap {
			sub, err := c.compileNode(v, depth+1)
			if err != nil {
				return fmt.Errorf("dependentSchemas.%s: %w", k, err)
			}
			s.dependentSchemas[k] = sub
		}
	}

	// Array keywords
	if rawPrefix, exists := obj["prefixItems"]; exists {
		subs, err := c.compileSchemaArray(rawPrefix, "prefixItems", depth+1)
		if err != nil {
			return err
		}
		s.prefixItems = subs
	}
	if rawItems, exists := obj["items"]; exists {
		if _, isArr := rawItems.([]any); isArr {
			subs, err := c.compileSchemaArray(rawItems, "items", depth+1)
			if err != nil {
				return err
			}
			s.tupleItems = subs
		} else {
			sub, err := c.compileNode(rawItems, depth+1)
			if err != nil {
				return fmt.Errorf("items: %w", err)
			}
			s.items = sub
		}
	}
	if rawAddItems, exists := obj["additionalItems"]; exists {
		sub, err := c.compileNode(rawAddItems, depth+1)
		if err != nil {
			return fmt.Errorf("additionalItems: %w", err)
		}
		s.additionalItems = sub
	}
	if v, ok, err := parseNonNegInt(obj, "minItems"); err != nil {
		return err
	} else if ok {
		s.minItems = &v
	}
	if v, ok, err := parseNonNegInt(obj, "maxItems"); err != nil {
		return err
	} else if ok {
		s.maxItems = &v
	}
	if rawUnique, exists := obj["uniqueItems"]; exists {
		b, ok := rawUnique.(bool)
		if !ok {
			return fmt.Errorf("uniqueItems must be a boolean")
		}
		s.uniqueItems = b
	}
	if rawContains, exists := obj["contains"]; exists {
		sub, err := c.compileNode(rawContains, depth+1)
		if err != nil {
			return fmt.Errorf("contains: %w", err)
		}
		s.contains = sub
	}
	if v, ok, err := parseNonNegInt(obj, "minContains"); err != nil {
		return err
	} else if ok {
		s.minContains = &v
	}
	if v, ok, err := parseNonNegInt(obj, "maxContains"); err != nil {
		return err
	} else if ok {
		s.maxContains = &v
	}

	// Combinators and conditionals
	if rawAll, exists := obj["allOf"]; exists {
		subs, err := c.compileSchemaArray(rawAll, "allOf", depth+1)
		if err != nil {
			return err
		}
		if len(subs) == 0 {
			return fmt.Errorf("allOf must be non-empty")
		}
		s.allOf = subs
	}
	if rawAny, exists := obj["anyOf"]; exists {
		subs, err := c.compileSchemaArray(rawAny, "anyOf", depth+1)
		if err != nil {
			return err
		}
		if len(subs) == 0 {
			return fmt.Errorf("anyOf must be non-empty")
		}
		s.anyOf = subs
	}
	if rawOne, exists := obj["oneOf"]; exists {
		subs, err := c.compileSchemaArray(rawOne, "oneOf", depth+1)
		if err != nil {
			return err
		}
		if len(subs) == 0 {
			return fmt.Errorf("oneOf must be non-empty")
		}
		s.oneOf = subs
	}
	if rawNot, exists := obj["not"]; exists {
		sub, err := c.compileNode(rawNot, depth+1)
		if err != nil {
			return fmt.Errorf("not: %w", err)
		}
		s.not = sub
	}
	if rawIf, exists := obj["if"]; exists {
		sub, err := c.compileNode(rawIf, depth+1)
		if err != nil {
			return fmt.Errorf("if: %w", err)
		}
		s.ifSchema = sub
	}
	if rawThen, exists := obj["then"]; exists {
		sub, err := c.compileNode(rawThen, depth+1)
		if err != nil {
			return fmt.Errorf("then: %w", err)
		}
		s.then = sub
	}
	if rawElse, exists := obj["else"]; exists {
		sub, err := c.compileNode(rawElse, depth+1)
		if err != nil {
			return fmt.Errorf("else: %w", err)
		}
		s.elseBlock = sub
	}

	return nil
}

func (c *jsonSchemaCompiler) compileSchemaArray(raw any, name string, depth int) ([]*compiledJSONSchema, error) {
	arr, ok := raw.([]any)
	if !ok {
		return nil, fmt.Errorf("%s must be an array", name)
	}
	out := make([]*compiledJSONSchema, len(arr))
	for i, item := range arr {
		sub, err := c.compileNode(item, depth)
		if err != nil {
			return nil, fmt.Errorf("%s[%d]: %w", name, i, err)
		}
		out[i] = sub
	}
	return out, nil
}

func (c *jsonSchemaCompiler) resolveRef(ref string, depth int) (*compiledJSONSchema, error) {
	if !strings.HasPrefix(ref, "#") {
		return nil, fmt.Errorf("external $ref %q is not supported", ref)
	}
	if cached, ok := c.cache[ref]; ok {
		return cached, nil
	}
	targetRaw, err := lookupJSONPointer(c.root, ref)
	if err != nil {
		return nil, fmt.Errorf("$ref %q: %w", ref, err)
	}
	switch v := targetRaw.(type) {
	case bool:
		b := v
		compiled := &compiledJSONSchema{always: &b}
		c.cache[ref] = compiled
		return compiled, nil
	case map[string]any:
		// Pre-register before recursing so self-referential definitions compile cleanly.
		compiled := &compiledJSONSchema{}
		c.cache[ref] = compiled
		if err := c.compileObjectInto(compiled, v, depth); err != nil {
			delete(c.cache, ref)
			return nil, fmt.Errorf("$ref %q: %w", ref, err)
		}
		return compiled, nil
	default:
		return nil, fmt.Errorf("$ref %q points to non-schema %T", ref, targetRaw)
	}
}

func lookupJSONPointer(root map[string]any, ref string) (any, error) {
	if ref == "#" {
		return root, nil
	}
	if !strings.HasPrefix(ref, "#/") {
		return nil, fmt.Errorf("invalid JSON pointer")
	}
	var cur any = root
	for _, token := range strings.Split(ref[2:], "/") {
		unescaped := strings.ReplaceAll(strings.ReplaceAll(token, "~1", "/"), "~0", "~")
		switch node := cur.(type) {
		case map[string]any:
			next, exists := node[unescaped]
			if !exists {
				return nil, fmt.Errorf("pointer segment %q not found", unescaped)
			}
			cur = next
		case []any:
			idx, err := strconv.Atoi(unescaped)
			if err != nil || idx < 0 || idx >= len(node) {
				return nil, fmt.Errorf("array pointer segment %q out of range", unescaped)
			}
			cur = node[idx]
		default:
			return nil, fmt.Errorf("cannot traverse %T at segment %q", cur, unescaped)
		}
	}
	return cur, nil
}

func parseSchemaTypes(raw any) ([]string, error) {
	valid := func(t string) bool {
		switch t {
		case "object", "array", "string", "number", "integer", "boolean", "null":
			return true
		}
		return false
	}
	switch v := raw.(type) {
	case string:
		if !valid(v) {
			return nil, fmt.Errorf("unknown JSON Schema type %q", v)
		}
		return []string{v}, nil
	case []any:
		if len(v) == 0 {
			return nil, fmt.Errorf("type array must be non-empty")
		}
		out := make([]string, 0, len(v))
		for _, elem := range v {
			s, ok := elem.(string)
			if !ok || !valid(s) {
				return nil, fmt.Errorf("invalid JSON Schema type %v", elem)
			}
			out = append(out, s)
		}
		return out, nil
	default:
		return nil, fmt.Errorf("type must be a string or array of strings")
	}
}

func parseStringArray(raw any, name string) ([]string, error) {
	arr, ok := raw.([]any)
	if !ok {
		return nil, fmt.Errorf("%s must be an array of strings", name)
	}
	out := make([]string, len(arr))
	for i, item := range arr {
		str, ok := item.(string)
		if !ok {
			return nil, fmt.Errorf("%s[%d] must be a string", name, i)
		}
		out[i] = str
	}
	return out, nil
}

func parseNonNegInt(obj map[string]any, key string) (int, bool, error) {
	raw, exists := obj[key]
	if !exists {
		return 0, false, nil
	}
	r, err := toBigRat(raw)
	if err != nil {
		return 0, false, fmt.Errorf("%s: %w", key, err)
	}
	if !r.IsInt() || r.Sign() < 0 {
		return 0, false, fmt.Errorf("%s must be a non-negative integer", key)
	}
	num := r.Num()
	if !num.IsInt64() || num.Int64() > math.MaxInt {
		return 0, false, fmt.Errorf("%s exceeds platform integer range", key)
	}
	return int(num.Int64()), true, nil
}

func parseSchemaRat(obj map[string]any, key string) (*big.Rat, bool, error) {
	raw, exists := obj[key]
	if !exists {
		return nil, false, nil
	}
	r, err := toBigRat(raw)
	if err != nil {
		return nil, false, fmt.Errorf("%s: %w", key, err)
	}
	return r, true, nil
}

func validateJSONSchema(schemaDef string, payload []byte) error {
	compiled, err := parseJSONSchema(schemaDef)
	if err != nil {
		return err
	}
	return validateCompiledJSONSchema(compiled, payload)
}

func validateCompiledJSONSchema(schema *compiledJSONSchema, payload []byte) error {
	value, err := decodeJSONStrict(payload)
	if err != nil {
		return fmt.Errorf("invalid json payload: %w", err)
	}
	return schema.validate(value, 0)
}

func (s *compiledJSONSchema) validate(value any, depth int) error {
	if s == nil {
		return nil
	}
	if depth > maxJSONSchemaDepth {
		return fmt.Errorf("validation depth exceeds maximum %d", maxJSONSchemaDepth)
	}
	if s.always != nil {
		if !*s.always {
			return fmt.Errorf("value rejected by false schema")
		}
		return nil
	}
	if s.refTarget != nil {
		if err := s.refTarget.validate(value, depth+1); err != nil {
			return err
		}
	}

	if len(s.types) > 0 {
		matched := false
		for _, typ := range s.types {
			if checkJSONType(typ, value) == nil {
				matched = true
				break
			}
		}
		if !matched {
			if len(s.types) == 1 {
				return checkJSONType(s.types[0], value)
			}
			return fmt.Errorf("expected type in %v, got %s", s.types, jsonTypeName(value))
		}
	}

	if s.hasConst && !jsonValuesEqual(value, s.constVal) {
		return fmt.Errorf("value does not match const")
	}

	if s.hasEnum {
		matched := false
		for _, allowed := range s.enumVals {
			if jsonValuesEqual(value, allowed) {
				matched = true
				break
			}
		}
		if !matched {
			return fmt.Errorf("value is not one of the allowed enum values")
		}
	}

	switch v := value.(type) {
	case string:
		if err := s.validateString(v); err != nil {
			return err
		}
	case json.Number, float64, int, int64, int32, uint, uint64:
		if err := s.validateNumber(v); err != nil {
			return err
		}
	case map[string]any:
		if err := s.validateObject(v, depth); err != nil {
			return err
		}
	case []any:
		if err := s.validateArray(v, depth); err != nil {
			return err
		}
	}

	for i, sub := range s.allOf {
		if err := sub.validate(value, depth+1); err != nil {
			return fmt.Errorf("allOf[%d]: %w", i, err)
		}
	}
	if len(s.anyOf) > 0 {
		matched := false
		for _, sub := range s.anyOf {
			if sub.validate(value, depth+1) == nil {
				matched = true
				break
			}
		}
		if !matched {
			return fmt.Errorf("value did not match any schema in anyOf")
		}
	}
	if len(s.oneOf) > 0 {
		matches := 0
		for _, sub := range s.oneOf {
			if sub.validate(value, depth+1) == nil {
				matches++
			}
		}
		if matches != 1 {
			return fmt.Errorf("value matched %d schemas in oneOf (expected exactly 1)", matches)
		}
	}
	if s.not != nil {
		if s.not.validate(value, depth+1) == nil {
			return fmt.Errorf("value must not match schema in not")
		}
	}
	if s.ifSchema != nil {
		if s.ifSchema.validate(value, depth+1) == nil {
			if s.then != nil {
				if err := s.then.validate(value, depth+1); err != nil {
					return fmt.Errorf("then: %w", err)
				}
			}
		} else if s.elseBlock != nil {
			if err := s.elseBlock.validate(value, depth+1); err != nil {
				return fmt.Errorf("else: %w", err)
			}
		}
	}

	return nil
}

func (s *compiledJSONSchema) validateString(v string) error {
	if s.minLength != nil || s.maxLength != nil {
		n := utf8.RuneCountInString(v)
		if s.minLength != nil && n < *s.minLength {
			return fmt.Errorf("string length %d is less than minLength %d", n, *s.minLength)
		}
		if s.maxLength != nil && n > *s.maxLength {
			return fmt.Errorf("string length %d exceeds maxLength %d", n, *s.maxLength)
		}
	}
	if s.pattern != nil && !s.pattern.MatchString(v) {
		return fmt.Errorf("string %q does not match pattern %q", v, s.patternRe)
	}
	return nil
}

func (s *compiledJSONSchema) validateNumber(v any) error {
	if s.minimum == nil && s.maximum == nil && s.exclusiveMin == nil && s.exclusiveMax == nil && s.multipleOf == nil {
		return nil
	}
	r, err := toBigRat(v)
	if err != nil {
		return fmt.Errorf("invalid number: %w", err)
	}
	if s.minimum != nil {
		cmp := r.Cmp(s.minimum)
		if s.exclusiveMinBool {
			if cmp <= 0 {
				return fmt.Errorf("number %s must be > %s", formatRat(r), formatRat(s.minimum))
			}
		} else if cmp < 0 {
			return fmt.Errorf("number %s is less than minimum %s", formatRat(r), formatRat(s.minimum))
		}
	}
	if s.exclusiveMin != nil && r.Cmp(s.exclusiveMin) <= 0 {
		return fmt.Errorf("number %s must be > exclusiveMinimum %s", formatRat(r), formatRat(s.exclusiveMin))
	}
	if s.maximum != nil {
		cmp := r.Cmp(s.maximum)
		if s.exclusiveMaxBool {
			if cmp >= 0 {
				return fmt.Errorf("number %s must be < %s", formatRat(r), formatRat(s.maximum))
			}
		} else if cmp > 0 {
			return fmt.Errorf("number %s exceeds maximum %s", formatRat(r), formatRat(s.maximum))
		}
	}
	if s.exclusiveMax != nil && r.Cmp(s.exclusiveMax) >= 0 {
		return fmt.Errorf("number %s must be < exclusiveMaximum %s", formatRat(r), formatRat(s.exclusiveMax))
	}
	if s.multipleOf != nil {
		quot := new(big.Rat).Quo(r, s.multipleOf)
		if !quot.IsInt() {
			return fmt.Errorf("number %s is not a multiple of %s", formatRat(r), formatRat(s.multipleOf))
		}
	}
	return nil
}

func (s *compiledJSONSchema) validateObject(obj map[string]any, depth int) error {
	if s.minProperties != nil && len(obj) < *s.minProperties {
		return fmt.Errorf("object has %d properties, less than minProperties %d", len(obj), *s.minProperties)
	}
	if s.maxProperties != nil && len(obj) > *s.maxProperties {
		return fmt.Errorf("object has %d properties, exceeds maxProperties %d", len(obj), *s.maxProperties)
	}
	for _, name := range s.required {
		if _, exists := obj[name]; !exists {
			return fmt.Errorf("missing required property %q", name)
		}
	}
	for key, reqList := range s.dependentRequired {
		if _, present := obj[key]; !present {
			continue
		}
		for _, req := range reqList {
			if _, exists := obj[req]; !exists {
				return fmt.Errorf("property %q requires sibling property %q", key, req)
			}
		}
	}
	for key, depSchema := range s.dependentSchemas {
		if _, present := obj[key]; !present {
			continue
		}
		if err := depSchema.validate(obj, depth+1); err != nil {
			return fmt.Errorf("dependency %q: %w", key, err)
		}
	}
	for k, v := range obj {
		if s.propertyNames != nil {
			if err := s.propertyNames.validate(k, depth+1); err != nil {
				return fmt.Errorf("property name %q: %w", k, err)
			}
		}
		matched := false
		if propSchema, exists := s.properties[k]; exists {
			matched = true
			if err := propSchema.validate(v, depth+1); err != nil {
				return fmt.Errorf("property %q: %w", k, err)
			}
		}
		for _, pp := range s.patternProperties {
			if pp.re.MatchString(k) {
				matched = true
				if err := pp.sub.validate(v, depth+1); err != nil {
					return fmt.Errorf("property %q (pattern %q): %w", k, pp.raw, err)
				}
			}
		}
		if !matched && s.additionalProperties != nil {
			if err := s.additionalProperties.validate(v, depth+1); err != nil {
				return fmt.Errorf("additional property %q: %w", k, err)
			}
		}
	}
	return nil
}

func (s *compiledJSONSchema) validateArray(arr []any, depth int) error {
	if s.minItems != nil && len(arr) < *s.minItems {
		return fmt.Errorf("array length %d is less than minItems %d", len(arr), *s.minItems)
	}
	if s.maxItems != nil && len(arr) > *s.maxItems {
		return fmt.Errorf("array length %d exceeds maxItems %d", len(arr), *s.maxItems)
	}
	if len(s.prefixItems) > 0 {
		for i := 0; i < len(arr) && i < len(s.prefixItems); i++ {
			if err := s.prefixItems[i].validate(arr[i], depth+1); err != nil {
				return fmt.Errorf("item %d: %w", i, err)
			}
		}
		if s.items != nil {
			for i := len(s.prefixItems); i < len(arr); i++ {
				if err := s.items.validate(arr[i], depth+1); err != nil {
					return fmt.Errorf("item %d: %w", i, err)
				}
			}
		}
	} else if len(s.tupleItems) > 0 {
		for i := 0; i < len(arr) && i < len(s.tupleItems); i++ {
			if err := s.tupleItems[i].validate(arr[i], depth+1); err != nil {
				return fmt.Errorf("item %d: %w", i, err)
			}
		}
		if s.additionalItems != nil {
			for i := len(s.tupleItems); i < len(arr); i++ {
				if err := s.additionalItems.validate(arr[i], depth+1); err != nil {
					return fmt.Errorf("additional item %d: %w", i, err)
				}
			}
		}
	} else if s.items != nil {
		for i, item := range arr {
			if err := s.items.validate(item, depth+1); err != nil {
				return fmt.Errorf("item %d: %w", i, err)
			}
		}
	}
	if s.uniqueItems {
		for i := 0; i < len(arr); i++ {
			for j := i + 1; j < len(arr); j++ {
				if jsonValuesEqual(arr[i], arr[j]) {
					return fmt.Errorf("array items %d and %d are duplicates", i, j)
				}
			}
		}
	}
	if s.contains != nil {
		matches := 0
		for _, item := range arr {
			if s.contains.validate(item, depth+1) == nil {
				matches++
			}
		}
		minC := 1
		if s.minContains != nil {
			minC = *s.minContains
		}
		if matches < minC {
			return fmt.Errorf("array contains %d matching items, requires at least %d", matches, minC)
		}
		if s.maxContains != nil && matches > *s.maxContains {
			return fmt.Errorf("array contains %d matching items, exceeds maxContains %d", matches, *s.maxContains)
		}
	}
	return nil
}

func checkJSONType(expected string, value any) error {
	switch expected {
	case "object":
		if _, ok := value.(map[string]any); !ok {
			return fmt.Errorf("expected object, got %T", value)
		}
	case "array":
		if _, ok := value.([]any); !ok {
			return fmt.Errorf("expected array, got %T", value)
		}
	case "string":
		if _, ok := value.(string); !ok {
			return fmt.Errorf("expected string, got %T", value)
		}
	case "number":
		if !isJSONNumber(value) {
			return fmt.Errorf("expected number, got %T", value)
		}
	case "integer":
		if !isJSONInteger(value) {
			return fmt.Errorf("expected integer, got %T", value)
		}
	case "boolean":
		if _, ok := value.(bool); !ok {
			return fmt.Errorf("expected boolean, got %T", value)
		}
	case "null":
		if value != nil {
			return fmt.Errorf("expected null, got %T", value)
		}
	}
	return nil
}

func jsonTypeName(value any) string {
	switch {
	case value == nil:
		return "null"
	case isJSONInteger(value):
		return "integer"
	case isJSONNumber(value):
		return "number"
	}
	switch value.(type) {
	case string:
		return "string"
	case bool:
		return "boolean"
	case []any:
		return "array"
	case map[string]any:
		return "object"
	default:
		return fmt.Sprintf("%T", value)
	}
}

func isJSONNumber(value any) bool {
	switch v := value.(type) {
	case json.Number:
		_, err := toBigRat(v)
		return err == nil
	case float64:
		return !math.IsNaN(v) && !math.IsInf(v, 0)
	case int, int64, int32, uint, uint64:
		return true
	}
	return false
}

func isJSONInteger(value any) bool {
	switch v := value.(type) {
	case int, int64, int32, uint, uint64:
		return true
	case json.Number:
		r, err := toBigRat(v)
		return err == nil && r.IsInt()
	case float64:
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return false
		}
		_, frac := math.Modf(v)
		return frac == 0
	}
	return false
}

func toBigRat(value any) (*big.Rat, error) {
	switch v := value.(type) {
	case json.Number:
		s := string(v)
		// Guard against pathological exponents (e.g. 1e99999999) before big.Rat allocation.
		f, err := strconv.ParseFloat(s, 64)
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
			return nil, fmt.Errorf("number %q out of finite range", s)
		}
		if idx := strings.IndexAny(s, "eE"); idx >= 0 {
			exp, err := strconv.Atoi(s[idx+1:])
			if err != nil || exp > 308 || exp < -308 {
				return nil, fmt.Errorf("number %q exponent out of supported range", s)
			}
		}
		r, ok := new(big.Rat).SetString(s)
		if !ok {
			return nil, fmt.Errorf("invalid number %q", s)
		}
		return r, nil
	case float64:
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return nil, fmt.Errorf("non-finite float")
		}
		r, ok := new(big.Rat).SetString(strconv.FormatFloat(v, 'g', -1, 64))
		if !ok {
			return nil, fmt.Errorf("invalid float %v", v)
		}
		return r, nil
	case int:
		return big.NewRat(int64(v), 1), nil
	case int32:
		return big.NewRat(int64(v), 1), nil
	case int64:
		return big.NewRat(v, 1), nil
	case uint:
		return new(big.Rat).SetInt(new(big.Int).SetUint64(uint64(v))), nil
	case uint64:
		return new(big.Rat).SetInt(new(big.Int).SetUint64(v)), nil
	default:
		return nil, fmt.Errorf("expected number, got %T", value)
	}
}

func formatRat(r *big.Rat) string {
	if r.IsInt() {
		return r.Num().String()
	}
	f, _ := r.Float64()
	return strconv.FormatFloat(f, 'g', -1, 64)
}

func jsonValuesEqual(a, b any) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	if isJSONNumber(a) && isJSONNumber(b) {
		ra, errA := toBigRat(a)
		rb, errB := toBigRat(b)
		return errA == nil && errB == nil && ra.Cmp(rb) == 0
	}
	switch va := a.(type) {
	case string:
		vb, ok := b.(string)
		return ok && va == vb
	case bool:
		vb, ok := b.(bool)
		return ok && va == vb
	case []any:
		vb, ok := b.([]any)
		if !ok || len(va) != len(vb) {
			return false
		}
		for i := range va {
			if !jsonValuesEqual(va[i], vb[i]) {
				return false
			}
		}
		return true
	case map[string]any:
		vb, ok := b.(map[string]any)
		if !ok || len(va) != len(vb) {
			return false
		}
		for k, v := range va {
			other, exists := vb[k]
			if !exists || !jsonValuesEqual(v, other) {
				return false
			}
		}
		return true
	}
	return false
}
