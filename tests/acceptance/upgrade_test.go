//go:build acceptance

package acceptance

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/client"
)

// TestRollingUpgradeAndRollback is opt-in: only use an older binary whose
// storage format is compatible with the candidate. The test exercises a
// dedicated local cluster and never modifies an existing deployment.
func TestRollingUpgradeAndRollback(t *testing.T) {
	previous := os.Getenv("CRONOS_UPGRADE_FROM_BINARY")
	if previous == "" {
		t.Skip("set CRONOS_UPGRADE_FROM_BINARY to a compatible earlier release")
	}
	previous, err := filepath.Abs(previous)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(previous); err != nil {
		t.Fatal(err)
	}
	c := newCluster(t)
	candidate := c.binary
	c.binary = previous
	c.startAll()
	// A schema from before the upgrade. Releases up to v0.16.0 keep it on each
	// node; later ones copy it into the cluster's metadata by themselves, which
	// has to leave the way back open.
	const schemaTopic = "upgrade-schema"
	httpClient := &http.Client{Timeout: 10 * time.Second}
	for _, n := range c.nodes {
		registerSchema(t, httpClient, n, schemaTopic)
	}
	waitSchemaEverywhere(t, c, httpClient, schemaTopic, 1, "BACKWARD")
	for phaseIndex, phase := range []struct{ name, binary string }{
		{"upgrade", candidate}, {"rollback", previous}, {"upgrade again", candidate},
	} {
		topic := fmt.Sprintf("upgrade-%d", phaseIndex)
		w := startWorkload(t, c, topic, topic+"-workers", 3, 20, 2)
		var publishing, consuming sync.Once
		stopPublishers := func() { publishing.Do(w.stopPublishers) }
		stopConsumers := func() { consuming.Do(w.stopConsumers) }
		t.Cleanup(func() { stopPublishers(); stopConsumers() })
		accepted := func() int64 { return w.ledger.accepted.Load() }
		delivered := func() int64 { return w.ledger.delivered.Load() }
		w.waitProgress(accepted, 100, 60*time.Second, "publishes before replacement")
		w.waitProgress(delivered, 50, 60*time.Second, "deliveries before replacement")
		c.binary = phase.binary
		for _, n := range c.nodes {
			start := time.Now()
			step(t, "%s: replace %s", phase.name, n.id)
			c.kill(n)
			c.start(n)
			c.waitReady(c.nodes...)
			w.waitProgress(accepted, 30, 60*time.Second, "publishes after replacement")
			w.waitProgress(delivered, 30, 60*time.Second, "deliveries after replacement")
			t.Logf("%s: %s ready and traffic resumed in %s", phase.name, n.id, time.Since(start))
		}
		waitSchemaEverywhere(t, c, httpClient, schemaTopic, 1, "BACKWARD")
		checkSchemaEnforced(t, c, schemaTopic, phase.name)
		stopPublishers()
		checkDelivery(t, w)
		stopConsumers()
		checkLogs(t, c, w.topic, w.ledger, false)
	}
}

// registerSchema registers a schema for the topic on one node, over HTTP.
func registerSchema(t *testing.T, httpClient *http.Client, n *node, topic string) {
	t.Helper()
	body := fmt.Sprintf(`{"topic":%q,"type":"json","compatibility_mode":"BACKWARD","definition":"{\"type\":\"object\",\"required\":[\"id\"],\"properties\":{\"id\":{\"type\":\"string\"}}}"}`, topic)
	resp, err := httpClient.Post("http://"+n.httpAddr+"/api/admin/schemas", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatalf("register a schema on %s: %v", n.id, err)
	}
	defer resp.Body.Close()
	if out, _ := io.ReadAll(resp.Body); resp.StatusCode != http.StatusOK {
		t.Fatalf("register a schema on %s: HTTP %d: %s", n.id, resp.StatusCode, out)
	}
}

// checkSchemaEnforced publishes to every partition an event that the topic's
// schema allows, and one that it does not.
func checkSchemaEnforced(t *testing.T, c *cluster, topic, phase string) {
	t.Helper()
	producer, err := c.dial().NewProducer(client.DefaultProducerConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = producer.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	for partition := range int32(partitionCount) {
		message := func(kind, payload string) client.Message {
			return client.Message{
				MessageID: fmt.Sprintf("%s-%s-%d-%s", topic, phase, partition, kind), Topic: topic, PartitionID: &partition,
				Payload: []byte(payload), ScheduleAt: time.Now().Add(time.Hour),
			}
		}
		if _, err := sendWhileLeadershipSettles(ctx, t, producer.Send, message("valid", `{"id":"a"}`)); err != nil {
			t.Fatalf("%s: partition %d refused an event that the schema allows: %v", phase, partition, err)
		}
		_, err := producer.Send(ctx, message("invalid", `{"id":1}`))
		var refused *client.Error
		if !errors.As(err, &refused) || refused.Kind != client.ErrorKindValidation {
			t.Fatalf("%s: partition %d answered %v to an event that the schema does not allow, want %v", phase, partition, err, client.ErrorKindValidation)
		}
	}
}
