package cluster

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"slices"
	"testing"
	"time"
)

// startManager starts a node of a real cluster in this process. Its Raft
// address is given as host and a port, so that it can be a name.
func startManager(t *testing.T, id, raftHost, gossipAddr string, seeds []string, bootstrap bool) *Manager {
	t.Helper()
	_, raftPort, err := net.SplitHostPort(freeAddr(t))
	if err != nil {
		t.Fatal(err)
	}
	m := NewManager(&Config{
		NodeID:            id,
		GossipAddr:        gossipAddr,
		GRPCAddr:          freeAddr(t),
		RaftAddr:          net.JoinHostPort(raftHost, raftPort),
		RaftDir:           t.TempDir(),
		SeedNodes:         seeds,
		Bootstrap:         bootstrap,
		PartitionCount:    4,
		ReplicationFactor: 3,
		MinInSyncReplicas: 2,
		VirtualNodes:      16,
		HeartbeatInterval: 500 * time.Millisecond,
		FailureTimeout:    2 * time.Second,
		SuspectTimeout:    time.Second,
	})
	if err := m.Start(); err != nil {
		t.Fatalf("start %s: %v", id, err)
	}
	t.Cleanup(func() { _ = m.Stop() })
	return m
}

// startManagers starts a cluster of three nodes and waits until each has the
// others as Raft voters and its copy of the metadata is current.
func startManagers(t *testing.T, raftHost string) (nodes []*Manager, seeds []string) {
	t.Helper()
	for range 3 {
		seeds = append(seeds, freeAddr(t))
	}
	// The first creates the cluster once the others have answered that they
	// belong to none, so they start first.
	nodes = make([]*Manager, 3)
	for i := 2; i >= 0; i-- {
		nodes[i] = startManager(t, fmt.Sprintf("node-%d", i+1), raftHost, seeds[i], seeds, i == 0)
	}
	within(t, 30*time.Second, "every node counts three voters and is current", func() bool {
		return !slices.ContainsFunc(nodes, func(m *Manager) bool {
			return len(voterIDs(m)) != 3 || !m.MetadataCurrent()
		})
	})
	return nodes, seeds
}

func within(t *testing.T, limit time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(limit)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting until %s", limit, what)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func voterIDs(m *Manager) []string {
	voters, err := m.GetRaft().Voters()
	if err != nil {
		return nil
	}
	ids := make([]string, 0, len(voters))
	for _, v := range voters {
		ids = append(ids, v.ID)
	}
	slices.Sort(ids)
	return ids
}

// coordinatorOf splits the nodes into the Raft leader and the rest.
func coordinatorOf(t *testing.T, nodes []*Manager) (leader *Manager, others []*Manager) {
	t.Helper()
	within(t, 15*time.Second, "one node is the Raft leader", func() bool {
		leader, others = nil, nil
		for _, m := range nodes {
			if m.IsLeader() {
				leader = m
			} else {
				others = append(others, m)
			}
		}
		return leader != nil && len(others) == len(nodes)-1
	})
	return leader, others
}

// Every node can say which node is the Raft leader, whether the nodes are
// configured with IP addresses or with host names. Raft reports the leader's
// address resolved, so a comparison with the configured one found nobody where
// names are used, which is how the Helm chart and docker-compose.yml do it:
// schema changes and node removals asked of any other node were refused.
func TestCoordinator_IsKnownWhereNodesAreAddressedByName(t *testing.T) {
	for _, host := range []string{"127.0.0.1", "localhost"} {
		t.Run(host, func(t *testing.T) {
			nodes, _ := startManagers(t, host)
			leader, others := coordinatorOf(t, nodes)
			want := leader.config.NodeID
			for _, m := range nodes {
				within(t, 10*time.Second, m.config.NodeID+" knows the coordinator", func() bool {
					id, addr, ok := m.SchemaCoordinator()
					return ok && id == want && addr == leader.config.GRPCAddr
				})
			}

			gone, asked := others[0], others[1]
			if err := gone.Stop(); err != nil {
				t.Fatal(err)
			}
			within(t, 15*time.Second, gone.config.NodeID+" counts as failed", func() bool {
				node, err := leader.GetMembership().GetNode(gone.config.NodeID)
				return err == nil && node.State != NodeStateAlive
			})
			askedAddr := ""
			err := asked.RemoveNodeAnywhere(context.Background(), gone.config.NodeID, false, func(_ context.Context, addr string, _ *tls.Config) error {
				askedAddr = addr
				return leader.RemoveNode(gone.config.NodeID)
			})
			if err != nil {
				t.Fatalf("%s, which does not coordinate the cluster, did not pass the removal on: %v", asked.config.NodeID, err)
			}
			if askedAddr != leader.config.GRPCAddr {
				t.Fatalf("the removal was passed on to %q, want the coordinator at %q", askedAddr, leader.config.GRPCAddr)
			}
			if ids := voterIDs(leader); slices.Contains(ids, gone.config.NodeID) {
				t.Fatalf("voters after the removal: %v", ids)
			}
		})
	}
}
