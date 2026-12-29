//go:build acceptance

package acceptance

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"
)

// TestClusterAddressedByHostName runs a cluster whose nodes find each other by
// host name, as the pods of the Helm chart and the services of
// docker-compose.yml do; the other tests use IP addresses.
//
// Raft reports where its leader is with the name resolved to an address, and
// the nodes looked for the member that announces that address. With names
// there was none, so a node that was not the Raft leader could not say which
// one was: it refused schema changes after ten seconds of trying, and node
// removals at once.
//
// A schema is registered through each node, whichever of them coordinates the
// cluster, and a lost node is removed through one that does not.
func TestClusterAddressedByHostName(t *testing.T) {
	const host = "localhost"
	c := newCluster(t)
	c.certHosts = append(c.certHosts, host)
	c.ca, c.caFile, c.certFile, c.keyFile = nodeCertificates(t, c.dir, c.certHosts...)
	for _, n := range c.nodes {
		for _, addr := range []*string{&n.gossipAddr, &n.clusterAddr, &n.raftAddr} {
			*addr = strings.Replace(*addr, "127.0.0.1", host, 1)
		}
	}
	tool := adminBinary(t)
	c.startAll()
	c.waitPlacement(c.running(), "of the healthy cluster", readyTimeout)

	httpClient := &http.Client{Timeout: 30 * time.Second}
	for _, n := range c.nodes {
		topic := "registered-through-" + n.id
		step(t, "registering a schema for %s", topic)
		body, err := json.Marshal(map[string]string{"topic": topic, "type": "json", "definition": `{"type":"object"}`})
		if err != nil {
			t.Fatal(err)
		}
		resp, err := httpClient.Post("http://"+n.httpAddr+"/api/admin/schemas", "application/json", bytes.NewReader(body))
		if err != nil {
			t.Fatalf("register a schema through %s: %v", n.id, err)
		}
		answer, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode/100 != 2 {
			t.Fatalf("%s did not register a schema: HTTP %d: %s", n.id, resp.StatusCode, answer)
		}
		// The node that took the request holds what it registered by the time
		// it answers; the others follow.
		if got, err := listedSchema(httpClient, n, topic); err != nil || got.LatestVersion != 1 {
			t.Fatalf("%s does not list the schema it has just registered: %+v, %v", n.id, got, err)
		}
		waitSchemaEverywhere(t, c, httpClient, topic, 1, "BACKWARD")
	}

	coordinator := c.coordinator()
	if coordinator == nil {
		t.Fatal("no node says that it coordinates the cluster")
	}
	rest := c.others(coordinator)
	lost, asked := rest[0], rest[1]
	step(t, "%s is lost; removing it through %s, which does not coordinate the cluster", lost.id, asked.id)
	c.kill(lost)
	deadline := time.Now().Add(60 * time.Second)
	for {
		out, err := c.admin(tool, asked, "cluster", "remove-node", lost.id)
		if err == nil {
			break
		}
		// Until the cluster has noticed that it is gone.
		if !strings.Contains(out, "is running") || time.Now().After(deadline) {
			t.Fatalf("%s did not remove %s: %v: %s", asked.id, lost.id, err, out)
		}
		time.Sleep(500 * time.Millisecond)
	}
	for {
		problem := ""
		for _, n := range c.running() {
			voters, err := c.voters(tool, n)
			gone := !slices.ContainsFunc(voters, func(v string) bool { return strings.Contains(v, lost.raftAddr) })
			if err != nil || len(voters) != 2 || !gone {
				problem = fmt.Sprintf("%s counts %v (%v)", n.id, voters, err)
			}
		}
		if problem == "" {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("two nodes should count towards a majority: %s", problem)
		}
		time.Sleep(250 * time.Millisecond)
	}
}
