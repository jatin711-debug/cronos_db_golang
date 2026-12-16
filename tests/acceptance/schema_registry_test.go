//go:build acceptance

package acceptance

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/client"
)

// TestSchemaRegistryHTTPAdminAndCLIEndToEnd exercises the full schema workflow
// across cronos-admin CLI, the HTTP Admin API, on-disk schema persistence, and
// live Go SDK publishing on a 3-node cluster:
//  1. Offline `cronos-admin schema validate` (valid vs invalid sample payloads).
//  2. Online `cronos-admin schema register --dry-run` (validates without persisting).
//  3. Online `cronos-admin schema register --compat BACKWARD` across all 3 nodes.
//  4. Offline `cronos-admin schema check-dir --strict` on every node's data-dir.
//  5. Live SDK publish: valid v1 payload accepted, invalid payload rejected with ErrorKindValidation.
//  6. Breaking v2 registration rejected under BACKWARD compatibility.
//  7. HTTP `PUT /api/admin/schema/compatibility` -> NONE on all 3 nodes, then
//     registering v2 succeeds and live SDK validation enforces v2 immediately.
func TestSchemaRegistryHTTPAdminAndCLIEndToEnd(t *testing.T) {
	const topic = "orders-schema-e2e"

	c := newCluster(t)
	c.startAll()
	c.waitPlacement(c.running(), "before schema registry e2e", readyTimeout)

	admin := adminBinary(t)
	runAdminSchema := func(args ...string) (string, error) {
		cmd := exec.Command(admin, append([]string{"schema"}, args...)...)
		out, err := cmd.CombinedOutput()
		return strings.TrimSpace(string(out)), err
	}

	schemaDir := t.TempDir()
	v1Path := filepath.Join(schemaDir, "orders-v1.json")
	v2BreakingPath := filepath.Join(schemaDir, "orders-v2-breaking.json")

	const v1Schema = `{
		"$schema": "http://json-schema.org/draft-07/schema#",
		"type": "object",
		"properties": {
			"order_id": { "type": "string", "minLength": 1 },
			"amount":   { "type": "number", "minimum": 0 }
		},
		"required": ["order_id", "amount"],
		"additionalProperties": false
	}`
	// Adding a new required field ("currency") is a BACKWARD-incompatible change.
	const v2BreakingSchema = `{
		"$schema": "http://json-schema.org/draft-07/schema#",
		"type": "object",
		"properties": {
			"order_id": { "type": "string", "minLength": 1 },
			"amount":   { "type": "number", "minimum": 0 },
			"currency": { "type": "string", "minLength": 3, "maxLength": 3 }
		},
		"required": ["order_id", "amount", "currency"],
		"additionalProperties": false
	}`

	if err := os.WriteFile(v1Path, []byte(v1Schema), 0o644); err != nil {
		t.Fatalf("write v1 schema: %v", err)
	}
	if err := os.WriteFile(v2BreakingPath, []byte(v2BreakingSchema), 0o644); err != nil {
		t.Fatalf("write v2 schema: %v", err)
	}

	httpClient := &http.Client{Timeout: 10 * time.Second}

	// Step 1: offline `cronos-admin schema validate`.
	step(t, "step 1: offline schema validate via cronos-admin")
	out, err := runAdminSchema("validate", "--file", v1Path, "--type", "json", "--payload", `{"order_id":"ord-0","amount":12.5}`)
	if err != nil {
		t.Fatalf("schema validate (valid payload) failed: %v\n%s", err, out)
	}
	if !strings.Contains(out, "valid") {
		t.Fatalf("expected 'valid' in validate output, got %q", out)
	}
	if out, err := runAdminSchema("validate", "--file", v1Path, "--type", "json", "--payload", `{"order_id":"ord-0"}`); err == nil {
		t.Fatalf("expected schema validate to fail for payload missing 'amount', got success: %s", out)
	}

	// Step 2: online `--dry-run` against node 0 HTTP Admin API must validate without persisting.
	step(t, "step 2: online schema register --dry-run on %s", c.nodes[0].id)
	out, err = runAdminSchema(
		"register",
		"--http-url", "http://"+c.nodes[0].httpAddr,
		"--topic", topic,
		"--type", "json",
		"--file", v1Path,
		"--compat", "BACKWARD",
		"--dry-run",
		"--payload", `{"order_id":"dry-1","amount":9.99}`,
	)
	if err != nil {
		t.Fatalf("schema register --dry-run failed: %v\n%s", err, out)
	}
	if !strings.Contains(out, `"valid":true`) && !strings.Contains(out, `"valid": true`) {
		t.Fatalf("expected valid:true from --dry-run, got %q", out)
	}
	resp, err := httpClient.Get("http://" + c.nodes[0].httpAddr + "/api/admin/schema?topic=" + topic)
	if err != nil {
		t.Fatalf("GET /api/admin/schema after dry-run: %v", err)
	}
	_, _ = io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode < 400 {
		t.Fatalf("dry-run unexpectedly persisted schema for %s (HTTP %d)", topic, resp.StatusCode)
	}

	// Step 3: register v1 with BACKWARD compatibility on every node (schema
	// registries are node-local on disk).
	step(t, "step 3: registering v1 schema (BACKWARD) on all 3 nodes via CLI")
	for _, n := range c.nodes {
		out, err := runAdminSchema(
			"register",
			"--http-url", "http://"+n.httpAddr,
			"--topic", topic,
			"--type", "json",
			"--file", v1Path,
			"--compat", "BACKWARD",
		)
		if err != nil {
			t.Fatalf("register v1 on %s: %v\n%s", n.id, err, out)
		}
		// Verify GET /api/admin/schemas lists the topic on this node.
		listResp, err := httpClient.Get("http://" + n.httpAddr + "/api/admin/schemas")
		if err != nil {
			t.Fatalf("GET /api/admin/schemas on %s: %v", n.id, err)
		}
		listBody, _ := io.ReadAll(listResp.Body)
		_ = listResp.Body.Close()
		if listResp.StatusCode != http.StatusOK || !strings.Contains(string(listBody), topic) {
			t.Fatalf("GET /api/admin/schemas on %s did not list %s: HTTP %d body=%s", n.id, topic, listResp.StatusCode, listBody)
		}
	}

	// Step 4: offline `cronos-admin schema check-dir --strict` against every node's data-dir.
	step(t, "step 4: auditing stored schema files with check-dir --strict")
	for _, n := range c.nodes {
		out, err := runAdminSchema("check-dir", "--data-dir", n.dataDir, "--strict")
		if err != nil {
			t.Fatalf("check-dir --strict on %s (%s): %v\n%s", n.id, n.dataDir, err, out)
		}
		if !strings.Contains(out, "OK") || !strings.Contains(out, topic) {
			t.Fatalf("unexpected check-dir output on %s: %q", n.id, out)
		}
	}

	// Step 5: live SDK publishes against v1 schema.
	step(t, "step 5: verifying live SDK publish enforcement against v1 schema")
	prodClient := c.dial()
	producer, err := prodClient.NewProducer(client.DefaultProducerConfig())
	if err != nil {
		t.Fatalf("create producer: %v", err)
	}
	defer func() { _ = producer.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	if _, err := sendWhileLeadershipSettles(ctx, t, producer.Send, client.Message{
		MessageID:  "ord-v1-valid",
		Topic:      topic,
		Payload:    []byte(`{"order_id":"ord-1","amount":42.5}`),
		ScheduleAt: time.Now().Add(5 * time.Minute),
	}); err != nil {
		t.Fatalf("expected valid v1 payload to be accepted, got: %v", err)
	}

	_, err = producer.Send(ctx, client.Message{
		MessageID:  "ord-v1-invalid",
		Topic:      topic,
		Payload:    []byte(`{"order_id":"ord-2"}`),
		ScheduleAt: time.Now().Add(5 * time.Minute),
	})
	var cErr *client.Error
	if !errors.As(err, &cErr) || cErr.Kind != client.ErrorKindValidation {
		t.Fatalf("expected ErrorKindValidation for invalid v1 payload, got %v", err)
	}

	// Step 6: breaking v2 schema must be rejected under BACKWARD mode.
	step(t, "step 6: verifying breaking v2 schema is rejected under BACKWARD compatibility")
	if out, err := runAdminSchema(
		"register",
		"--http-url", "http://"+c.nodes[0].httpAddr,
		"--topic", topic,
		"--type", "json",
		"--file", v2BreakingPath,
	); err == nil {
		t.Fatalf("expected breaking v2 registration to fail under BACKWARD mode, got success: %s", out)
	}

	// Step 7: switch compatibility mode to NONE via HTTP Admin API on all 3 nodes,
	// register v2 via CLI, and verify live SDK publishes now enforce v2.
	step(t, "step 7: switching compatibility to NONE via HTTP PUT and registering v2 on all 3 nodes")
	compatBody, _ := json.Marshal(map[string]string{
		"topic":              topic,
		"compatibility_mode": "NONE",
	})
	for _, n := range c.nodes {
		req, err := http.NewRequestWithContext(ctx, http.MethodPut,
			"http://"+n.httpAddr+"/api/admin/schema/compatibility", bytes.NewReader(compatBody))
		if err != nil {
			t.Fatalf("build PUT compatibility request: %v", err)
		}
		req.Header.Set("Content-Type", "application/json")
		putResp, err := httpClient.Do(req)
		if err != nil {
			t.Fatalf("PUT /api/admin/schema/compatibility on %s: %v", n.id, err)
		}
		bodyBytes, _ := io.ReadAll(putResp.Body)
		_ = putResp.Body.Close()
		if putResp.StatusCode != http.StatusOK {
			t.Fatalf("PUT compatibility on %s returned HTTP %d: %s", n.id, putResp.StatusCode, bodyBytes)
		}

		out, err := runAdminSchema(
			"register",
			"--http-url", "http://"+n.httpAddr,
			"--topic", topic,
			"--type", "json",
			"--file", v2BreakingPath,
		)
		if err != nil {
			t.Fatalf("register v2 on %s after setting compat=NONE: %v\n%s", n.id, err, out)
		}
		// Re-audit disk after v2 persistence.
		if auditOut, err := runAdminSchema("check-dir", "--data-dir", n.dataDir, "--strict"); err != nil {
			t.Fatalf("check-dir --strict after v2 on %s: %v\n%s", n.id, err, auditOut)
		}
	}

	// Old v1-only payload (missing required "currency") must now fail validation.
	_, err = producer.Send(ctx, client.Message{
		MessageID:  "ord-v2-missing-currency",
		Topic:      topic,
		Payload:    []byte(`{"order_id":"ord-3","amount":19.0}`),
		ScheduleAt: time.Now().Add(5 * time.Minute),
	})
	cErr = nil
	if !errors.As(err, &cErr) || cErr.Kind != client.ErrorKindValidation {
		t.Fatalf("expected ErrorKindValidation for v1 payload after v2 registration, got %v", err)
	}

	// Valid v2 payload must succeed.
	if _, err := sendWhileLeadershipSettles(ctx, t, producer.Send, client.Message{
		MessageID:  "ord-v2-valid",
		Topic:      topic,
		Payload:    []byte(`{"order_id":"ord-4","amount":19.0,"currency":"USD"}`),
		ScheduleAt: time.Now().Add(5 * time.Minute),
	}); err != nil {
		t.Fatalf("expected valid v2 payload to be accepted, got: %v", err)
	}
}
