package schema

import (
	"strings"
	"testing"
)

func TestJSONSchema_Keywords(t *testing.T) {
	tests := []struct {
		name   string
		schema string
		valid  []string
		reject []string
	}{
		{
			name:   "enum and const with numeric equivalence",
			schema: `{"type":"object","properties":{"status":{"enum":["pending","paid",1]},"version":{"const":2}}}`,
			valid: []string{
				`{"status":"pending","version":2}`,
				`{"status":1.0,"version":2.0}`,
				`{}`,
			},
			reject: []string{
				`{"status":"cancelled"}`,
				`{"status":true}`,
				`{"version":3}`,
				`{"version":"2"}`,
			},
		},
		{
			name:   "union type array",
			schema: `{"type":"object","properties":{"note":{"type":["string","null"]}}}`,
			valid:  []string{`{"note":"hi"}`, `{"note":null}`, `{}`},
			reject: []string{`{"note":42}`, `{"note":false}`},
		},
		{
			name:   "string minLength maxLength Unicode runes and pattern",
			schema: `{"type":"object","properties":{"code":{"type":"string","minLength":2,"maxLength":4,"pattern":"^[A-Z0-9]+$"},"emoji":{"type":"string","minLength":2,"maxLength":2}}}`,
			valid: []string{
				`{"code":"AB12"}`,
				`{"code":"A1"}`,
				`{"emoji":"😀🚀"}`,
			},
			reject: []string{
				`{"code":"A"}`,
				`{"code":"ABCDE"}`,
				`{"code":"ab12"}`,
				`{"emoji":"😀"}`,
				`{"emoji":"😀🚀✨"}`,
			},
		},
		{
			name:   "numeric ranges exclusive bounds and exact multipleOf",
			schema: `{"type":"object","properties":{"qty":{"type":"integer","minimum":1,"maximum":10},"rate":{"type":"number","exclusiveMinimum":0,"exclusiveMaximum":1},"price":{"type":"number","multipleOf":0.1},"draft4":{"type":"number","minimum":5,"exclusiveMinimum":true,"maximum":10,"exclusiveMaximum":true}}}`,
			valid: []string{
				`{"qty":1,"rate":0.5,"price":0.3,"draft4":7.5}`,
				`{"qty":10,"price":1.2}`,
				`{"qty":5.0}`,
			},
			reject: []string{
				`{"qty":0}`,
				`{"qty":11}`,
				`{"qty":1.5}`,
				`{"rate":0}`,
				`{"rate":1}`,
				`{"price":0.35}`,
				`{"draft4":5}`,
				`{"draft4":10}`,
			},
		},
		{
			name:   "object additionalProperties false and subschema, patternProperties, min/maxProperties, propertyNames",
			schema: `{"type":"object","properties":{"id":{"type":"string"}},"patternProperties":{"^x_":{"type":"integer"}},"additionalProperties":false,"minProperties":1,"maxProperties":3,"propertyNames":{"pattern":"^[a-z0-9_]+$"}}`,
			valid: []string{
				`{"id":"abc"}`,
				`{"id":"abc","x_retry":2}`,
				`{"x_a":1,"x_b":2}`,
			},
			reject: []string{
				`{}`,
				`{"id":"abc","extra":true}`,
				`{"id":"abc","x_retry":"nope"}`,
				`{"id":"abc","x_a":1,"x_b":2,"x_c":3}`,
			},
		},
		{
			name:   "object additionalProperties subschema and dependentRequired/dependencies",
			schema: `{"type":"object","properties":{"card":{"type":"string"},"billing":{"type":"string"}},"additionalProperties":{"type":"string"},"dependentRequired":{"card":["billing"]},"dependencies":{"coupon":{"required":["id"]}}}`,
			valid: []string{
				`{"card":"4242","billing":"123 Main","note":"ok"}`,
				`{"id":"1","coupon":"SAVE10"}`,
			},
			reject: []string{
				`{"card":"4242"}`,
				`{"coupon":"SAVE10"}`,
				`{"extra":123}`,
			},
		},
		{
			name:   "object keywords apply even without explicit type object",
			schema: `{"required":["order_id"],"additionalProperties":false,"properties":{"order_id":{"type":"string"}}}`,
			valid:  []string{`{"order_id":"o-1"}`, `"non-object-passes-object-keywords"`},
			reject: []string{`{}`, `{"order_id":"o-1","extra":1}`},
		},
		{
			name:   "array minItems maxItems uniqueItems contains minContains maxContains",
			schema: `{"type":"array","items":{"type":"integer"},"minItems":2,"maxItems":4,"uniqueItems":true,"contains":{"minimum":10},"minContains":1,"maxContains":2}`,
			valid: []string{
				`[1,10]`,
				`[1,10,20,2]`,
			},
			reject: []string{
				`[10]`,
				`[1,2,3,10,20]`,
				`[10,10.0]`,
				`[1,2,3]`,
				`[10,20,30]`,
			},
		},
		{
			name:   "array prefixItems and Draft-07 tuple items with additionalItems",
			schema: `{"type":"object","properties":{"pair":{"type":"array","prefixItems":[{"type":"string"},{"type":"integer"}],"items":{"type":"boolean"}},"legacy":{"type":"array","items":[{"type":"string"},{"type":"integer"}],"additionalItems":false}}}`,
			valid: []string{
				`{"pair":["a",1]}`,
				`{"pair":["a",1,true,false]}`,
				`{"legacy":["x",2]}`,
			},
			reject: []string{
				`{"pair":[1,"a"]}`,
				`{"pair":["a",1,"not-bool"]}`,
				`{"legacy":["x",2,"extra"]}`,
			},
		},
		{
			name:   "combinators allOf anyOf oneOf not and if/then/else",
			schema: `{"type":"object","allOf":[{"required":["kind"]}],"anyOf":[{"required":["a"]},{"required":["b"]}],"properties":{"kind":{"type":"string"},"tag":{"not":{"const":"forbidden"}},"choice":{"oneOf":[{"type":"integer","multipleOf":3},{"type":"integer","multipleOf":5}]}},"if":{"properties":{"kind":{"const":"scheduled"}}},"then":{"required":["run_at"]},"else":{"properties":{"run_at":false}}}`,
			valid: []string{
				`{"kind":"scheduled","a":1,"run_at":123,"choice":9}`,
				`{"kind":"immediate","b":1,"choice":10,"tag":"ok"}`,
			},
			reject: []string{
				`{"a":1}`,
				`{"kind":"immediate"}`,
				`{"kind":"immediate","a":1,"tag":"forbidden"}`,
				`{"kind":"immediate","a":1,"choice":15}`,
				`{"kind":"immediate","a":1,"choice":7}`,
				`{"kind":"scheduled","a":1}`,
				`{"kind":"immediate","a":1,"run_at":123}`,
			},
		},
		{
			name:   "local $ref including recursive tree definition",
			schema: `{"$defs":{"node":{"type":"object","required":["name"],"additionalProperties":false,"properties":{"name":{"type":"string","minLength":1},"child":{"$ref":"#/$defs/node"}}}},"$ref":"#/$defs/node"}`,
			valid: []string{
				`{"name":"root"}`,
				`{"name":"root","child":{"name":"leaf"}}`,
			},
			reject: []string{
				`{"name":""}`,
				`{"name":"root","child":{"name":""}}`,
				`{"name":"root","child":{"name":"leaf","bad":true}}`,
			},
		},
		{
			name:   "high precision 64-bit integer preserved",
			schema: `{"type":"integer","minimum":9007199254740993,"maximum":9007199254740993}`,
			valid:  []string{`9007199254740993`},
			reject: []string{`9007199254740992`, `9007199254740994`},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			reg, err := NewRegistry(t.TempDir())
			if err != nil {
				t.Fatalf("NewRegistry: %v", err)
			}
			if _, err := reg.Register("topic", TypeJSON, tc.schema); err != nil {
				t.Fatalf("Register failed: %v", err)
			}
			for _, payload := range tc.valid {
				if err := reg.Validate("topic", []byte(payload)); err != nil {
					t.Errorf("expected valid payload %s to pass, got: %v", payload, err)
				}
			}
			for _, payload := range tc.reject {
				if err := reg.Validate("topic", []byte(payload)); err == nil {
					t.Errorf("expected invalid payload %s to fail", payload)
				}
			}
		})
	}
}

func TestJSONSchema_CompileRejectsMalformedAndUnsafeSchemas(t *testing.T) {
	badSchemas := []struct {
		name   string
		schema string
	}{
		{"invalid regex pattern", `{"type":"string","pattern":"[unclosed"}`},
		{"invalid patternProperties regex", `{"patternProperties":{"(bad":{"type":"string"}}}`},
		{"unknown type", `{"type":"date"}`},
		{"empty type array", `{"type":[]}`},
		{"negative minLength", `{"minLength":-1}`},
		{"non-integer maxItems", `{"maxItems":1.5}`},
		{"zero multipleOf", `{"multipleOf":0}`},
		{"negative multipleOf", `{"multipleOf":-2}`},
		{"empty enum", `{"enum":[]}`},
		{"external http ref", `{"$ref":"https://example.com/schema.json"}`},
		{"external file ref", `{"$ref":"file:///etc/passwd"}`},
		{"missing local ref", `{"$ref":"#/$defs/does_not_exist"}`},
		{"non-object root", `["string"]`},
		{"trailing garbage", `{"type":"object"} {"extra":true}`},
	}

	reg, err := NewRegistry(t.TempDir())
	if err != nil {
		t.Fatalf("NewRegistry: %v", err)
	}
	for _, tc := range badSchemas {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := reg.Register("bad-"+strings.ReplaceAll(tc.name, " ", "-"), TypeJSON, tc.schema); err == nil {
				t.Fatalf("expected schema %s to be rejected at Register", tc.schema)
			}
		})
	}
}

func TestJSONSchema_PayloadSafetyBounds(t *testing.T) {
	reg, err := NewRegistry(t.TempDir())
	if err != nil {
		t.Fatalf("NewRegistry: %v", err)
	}
	if _, err := reg.Register("nums", TypeJSON, `{"type":"number","multipleOf":1}`); err != nil {
		t.Fatalf("Register: %v", err)
	}
	// Trailing JSON tokens must fail.
	if err := reg.Validate("nums", []byte(`1 2`)); err == nil {
		t.Fatal("expected trailing JSON token to fail")
	}
	// Pathological scientific exponent must fail safely without huge allocation.
	if err := reg.Validate("nums", []byte(`1e99999999`)); err == nil {
		t.Fatal("expected out-of-range exponent to fail")
	}

	// Recursive schema exceeding maxJSONSchemaDepth fails cleanly instead of overflowing stack.
	if _, err := reg.Register("tree", TypeJSON, `{"$defs":{"n":{"type":"object","properties":{"c":{"$ref":"#/$defs/n"}}}},"$ref":"#/$defs/n"}`); err != nil {
		t.Fatalf("Register tree: %v", err)
	}
	deep := strings.Repeat(`{"c":`, 80) + `{}` + strings.Repeat(`}`, 80)
	if err := reg.Validate("tree", []byte(deep)); err == nil {
		t.Fatal("expected excessively nested payload to fail depth check")
	}
}

func TestJSONSchema_CompatibilityHandlesUnionTypesAndBoolSubschemas(t *testing.T) {
	reg, err := NewRegistry(t.TempDir())
	if err != nil {
		t.Fatalf("NewRegistry: %v", err)
	}
	v1 := `{"type":"object","required":["id"],"properties":{"id":{"type":"string"},"note":{"type":["string","null"]},"extra":true}}`
	v2 := `{"type":"object","required":["id"],"properties":{"id":{"type":"string"},"note":{"type":["null","string"]},"extra":true,"tag":{"type":"string"}}}`
	if _, err := reg.Register("orders", TypeJSON, v1); err != nil {
		t.Fatalf("Register v1: %v", err)
	}
	if _, err := reg.Register("orders", TypeJSON, v2); err != nil {
		t.Fatalf("Register compatible v2: %v", err)
	}
	v3Bad := `{"type":"object","required":["id"],"properties":{"id":{"type":"string"},"note":{"type":"integer"}}}`
	if _, err := reg.Register("orders", TypeJSON, v3Bad); err == nil {
		t.Fatal("expected type change from [string,null] to integer to fail compatibility")
	}
}
