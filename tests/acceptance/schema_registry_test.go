//go:build acceptance

package acceptance

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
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

// schemaListing is what GET /api/admin/schemas says of one topic.
type schemaListing struct {
	Topic             string `json:"topic"`
	LatestVersion     int32  `json:"latest_version"`
	CompatibilityMode string `json:"compatibility_mode"`
}

func listedSchema(httpClient *http.Client, n *node, topic string) (schemaListing, error) {
	resp, err := httpClient.Get("http://" + n.httpAddr + "/api/admin/schemas")
	if err != nil {
		return schemaListing{}, err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return schemaListing{}, fmt.Errorf("HTTP %d: %s", resp.StatusCode, body)
	}
	var listed struct {
		Schemas []schemaListing `json:"schemas"`
	}
	if err := json.Unmarshal(body, &listed); err != nil {
		return schemaListing{}, fmt.Errorf("decode %s: %w", body, err)
	}
	for _, s := range listed.Schemas {
		if s.Topic == topic {
			return s, nil
		}
	}
	return schemaListing{}, fmt.Errorf("%s is not listed: %s", topic, body)
}

// waitSchemaEverywhere waits until every running node lists the topic at the
// given version under the given compatibility mode: a schema registered or
// changed on one node reaches the others through the cluster metadata log.
func waitSchemaEverywhere(t *testing.T, c *cluster, httpClient *http.Client, topic string, version int32, mode string) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for _, n := range c.running() {
		for {
			got, err := listedSchema(httpClient, n, topic)
			if err == nil && got.LatestVersion == version && got.CompatibilityMode == mode {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s does not list %s v%d under %s: %+v, %v", n.id, topic, version, mode, got, err)
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
}

// TestSchemaRegistryHTTPAdminAndCLIEndToEnd exercises the full schema workflow
// across cronos-admin CLI, the HTTP Admin API, on-disk schema persistence, and
// live Go SDK publishing on a 3-node cluster, whose nodes keep the same
// schemas through the cluster metadata log:
//  1. Offline `cronos-admin schema validate` (valid vs invalid sample payloads).
//  2. Online `cronos-admin schema register --dry-run` (validates without persisting).
//  3. Online `cronos-admin schema register --compat BACKWARD` on one node that
//     does not coordinate the cluster; every node then lists it.
//  4. Offline `cronos-admin schema check-dir --strict` on every node's data-dir,
//     where each node keeps a copy of what the cluster holds.
//  5. Live SDK publish: valid v1 payload accepted, invalid payload rejected with ErrorKindValidation.
//  6. Breaking v2 registration rejected under BACKWARD compatibility, on another node.
//  7. HTTP `PUT /api/admin/schema/compatibility` -> NONE on one node, then
//     registering v2 on another succeeds, every node lists both, and live SDK
//     validation enforces v2.
//  8. A node restarted keeps v2 and the NONE mode.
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

	// Step 3: register v1 with BACKWARD compatibility once, on a node that
	// passes it on to the coordinator; the node answers once it holds the
	// schema itself, and the others follow.
	coordinator := c.coordinator()
	if coordinator == nil {
		t.Fatal("no node coordinates the cluster")
	}
	members := c.others(coordinator)
	step(t, "step 3: registering v1 schema (BACKWARD) once, on %s (the coordinator is %s)", members[0].id, coordinator.id)
	out, err = runAdminSchema(
		"register",
		"--http-url", "http://"+members[0].httpAddr,
		"--topic", topic,
		"--type", "json",
		"--file", v1Path,
		"--compat", "BACKWARD",
	)
	if err != nil {
		t.Fatalf("register v1 on %s: %v\n%s", members[0].id, err, out)
	}
	if got, err := listedSchema(httpClient, members[0], topic); err != nil || got.LatestVersion != 1 || got.CompatibilityMode != "BACKWARD" {
		t.Fatalf("right after registering, %s lists %+v (%v); want v1 under BACKWARD", members[0].id, got, err)
	}
	waitSchemaEverywhere(t, c, httpClient, topic, 1, "BACKWARD")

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

	// Step 6: breaking v2 schema must be rejected under BACKWARD mode, by a
	// node other than the one that registered v1.
	step(t, "step 6: verifying breaking v2 schema is rejected under BACKWARD compatibility on %s", coordinator.id)
	if out, err := runAdminSchema(
		"register",
		"--http-url", "http://"+coordinator.httpAddr,
		"--topic", topic,
		"--type", "json",
		"--file", v2BreakingPath,
	); err == nil {
		t.Fatalf("expected breaking v2 registration to fail under BACKWARD mode, got success: %s", out)
	}

	// Step 7: switch compatibility mode to NONE via HTTP Admin API on one
	// node, register v2 via CLI on another, and verify every node holds both
	// and live SDK publishes now enforce v2.
	step(t, "step 7: switching compatibility to NONE via HTTP PUT on %s and registering v2 on %s", members[1].id, coordinator.id)
	compatBody, _ := json.Marshal(map[string]string{
		"topic":              topic,
		"compatibility_mode": "NONE",
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPut,
		"http://"+members[1].httpAddr+"/api/admin/schema/compatibility", bytes.NewReader(compatBody))
	if err != nil {
		t.Fatalf("build PUT compatibility request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	putResp, err := httpClient.Do(req)
	if err != nil {
		t.Fatalf("PUT /api/admin/schema/compatibility on %s: %v", members[1].id, err)
	}
	bodyBytes, _ := io.ReadAll(putResp.Body)
	_ = putResp.Body.Close()
	if putResp.StatusCode != http.StatusOK {
		t.Fatalf("PUT compatibility on %s returned HTTP %d: %s", members[1].id, putResp.StatusCode, bodyBytes)
	}
	waitSchemaEverywhere(t, c, httpClient, topic, 1, "NONE")

	out, err = runAdminSchema(
		"register",
		"--http-url", "http://"+coordinator.httpAddr,
		"--topic", topic,
		"--type", "json",
		"--file", v2BreakingPath,
	)
	if err != nil {
		t.Fatalf("register v2 on %s after setting compat=NONE: %v\n%s", coordinator.id, err, out)
	}
	waitSchemaEverywhere(t, c, httpClient, topic, 2, "NONE")
	// Re-audit disk after v2 persistence: every node keeps both versions.
	for _, n := range c.nodes {
		auditOut, err := runAdminSchema("check-dir", "--data-dir", n.dataDir, "--strict")
		if err != nil {
			t.Fatalf("check-dir --strict after v2 on %s: %v\n%s", n.id, err, auditOut)
		}
		for _, file := range []string{topic + "_v1.json", topic + "_v2.json"} {
			if !strings.Contains(auditOut, file) {
				t.Fatalf("check-dir on %s does not list %s: %q", n.id, file, auditOut)
			}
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

	// Step 8: a restarted node keeps the cluster's schemas and its mode.
	restarted := members[0]
	step(t, "step 8: restarting %s", restarted.id)
	c.kill(restarted)
	c.start(restarted)
	c.waitReady(c.nodes...)
	if got, err := listedSchema(httpClient, restarted, topic); err != nil || got.LatestVersion != 2 || got.CompatibilityMode != "NONE" {
		t.Fatalf("after a restart, %s lists %+v (%v); want v2 under NONE", restarted.id, got, err)
	}
	if out, err := runAdminSchema(
		"register",
		"--http-url", "http://"+restarted.httpAddr,
		"--topic", topic,
		"--type", "json",
		"--file", v2BreakingPath,
	); err != nil || !strings.Contains(out, `"version":2`) && !strings.Contains(out, `"version": 2`) {
		t.Fatalf("registering v2 again on %s after its restart: %v\n%s; want version 2, unchanged", restarted.id, err, out)
	}
	// The copies it kept of the cluster's schemas match what the cluster holds:
	// once settled, none was set aside as a conflict.
	deadline := time.Now().Add(30 * time.Second)
	for c.logged(restarted, "this node's own schemas are settled with the cluster's") < 1 {
		if time.Now().After(deadline) {
			t.Fatalf("%s did not settle the schema copies it kept with the cluster's", restarted.id)
		}
		time.Sleep(100 * time.Millisecond)
	}
	if conflicts, _ := filepath.Glob(filepath.Join(restarted.dataDir, "schemas", "*.conflict*")); len(conflicts) != 0 {
		t.Fatalf("%s set aside %v after its restart", restarted.id, conflicts)
	}
}
