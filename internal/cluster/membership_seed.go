package cluster

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"
)

// seedRetryInterval is how long joinSeedNodes waits between rounds; after
// seedRetryFastRounds rounds it waits five times as long.
const (
	seedRetryInterval   = time.Second
	seedRetryFastRounds = 30
)

// joinSeedNodes introduces this node to every seed and keeps trying the ones
// that do not answer.
//
// The nodes of a new cluster start together, so a seed may not be listening
// yet, and a seed list usually names this node as well. Trying each seed once
// and stopping at the first answer left a node that started early on its own
// for good: its own listener answered, it counted that as having joined, and
// it never became part of the cluster or got a Raft leader. Stopping at the
// first other node is not enough either: two nodes that find each other
// before the bootstrap node is up would never reach it.
func (m *Membership) joinSeedNodes(ctx context.Context) {
	done := make(map[string]bool, len(m.config.SeedNodes))
	logged := make(map[string]bool, len(m.config.SeedNodes))
	for round := 0; ; round++ {
		pending := 0
		for _, seedAddr := range m.config.SeedNodes {
			if done[seedAddr] {
				continue
			}
			if seedAddr == m.localNode.GossipAddr || seedAddr == m.config.BindAddr {
				done[seedAddr] = true
				continue
			}
			others, err := m.joinViaNode(ctx, seedAddr)
			switch {
			case err != nil:
				pending++
				if !logged[seedAddr] {
					logged[seedAddr] = true
					log.Printf("[MEMBERSHIP] Seed %s is not reachable yet, will keep trying: %v", seedAddr, err)
				}
			case others == 0:
				// Only this node answered: the seed is this node under another name.
				done[seedAddr] = true
			default:
				done[seedAddr] = true
				log.Printf("[MEMBERSHIP] Successfully joined cluster via %s", seedAddr)
			}
		}
		if pending == 0 {
			return
		}
		wait := seedRetryInterval
		if round >= seedRetryFastRounds {
			wait *= 5
		}
		select {
		case <-ctx.Done():
			return
		case <-m.stopCh:
			return
		case <-time.After(wait):
		}
	}
}

// joinViaNode introduces this node to the node at addr and registers the
// members it reports. It returns how many of those are other nodes; none means
// the node at addr is this one.
func (m *Membership) joinViaNode(ctx context.Context, addr string) (int, error) {
	conn, err := m.dial(ctx, addr, 5*time.Second)
	if err != nil {
		return 0, fmt.Errorf("connect to %s: %w", addr, err)
	}
	defer conn.Close()

	// Send join request using GossipMessage format
	joinMsg := &GossipMessage{
		Type:         "join",
		NodeID:       m.localNode.ID,
		Address:      m.localNode.Address,
		ClientAddr:   m.localNode.ClientAddr,
		Capabilities: m.localNode.Capabilities,
		GossipAddr:   m.localNode.GossipAddr,
		RaftAddr:     m.localNode.RaftAddr,
		Rack:         m.localNode.Rack,
		Zone:         m.localNode.Zone,
		Region:       m.localNode.Region,
		Timestamp:    time.Now().UnixMilli(),
	}
	if err := json.NewEncoder(conn).Encode(joinMsg); err != nil {
		return 0, fmt.Errorf("send join request: %w", err)
	}

	// Read response
	conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	var response map[string]interface{}
	if err := json.NewDecoder(conn).Decode(&response); err != nil {
		return 0, fmt.Errorf("read join response: %w", err)
	}

	if success, ok := response["success"].(bool); !ok || !success {
		errMsg := "unknown error"
		if e, ok := response["error"].(string); ok {
			errMsg = e
		}
		return 0, fmt.Errorf("join rejected: %s", errMsg)
	}

	// Process nodes from response
	others := 0
	if nodes, ok := response["nodes"].([]interface{}); ok {
		for _, nodeData := range nodes {
			if nodeMap, ok := nodeData.(map[string]interface{}); ok {
				nodeID := getString(nodeMap, "id") // lowercase per JSON tag
				if nodeID != "" && nodeID != m.localNode.ID {
					// Respect peer state when present so dead/suspect nodes are not resurrected.
					if rawState, hasState := nodeMap["state"].(float64); hasState && NodeState(int(rawState)) != NodeStateAlive {
						continue
					}
					others++
					node := &Node{
						ID:           nodeID,
						Address:      getString(nodeMap, "address"),
						ClientAddr:   getString(nodeMap, "client_addr"),
						Capabilities: getStrings(nodeMap, "capabilities"),
						GossipAddr:   getString(nodeMap, "gossip_addr"),
						HTTPAddr:     getString(nodeMap, "http_addr"),
						RaftAddr:     getString(nodeMap, "raft_addr"),
						Rack:         getString(nodeMap, "rack"),
						Zone:         getString(nodeMap, "zone"),
						Region:       getString(nodeMap, "region"),
						State:        NodeStateAlive,
						JoinedAt:     time.Now(),
						UpdatedAt:    time.Now(),
					}
					if err := m.Join(node); err != nil {
						log.Printf("[MEMBERSHIP] Failed to register discovered node %s: %v", nodeID, err)
						continue
					}
					log.Printf("[MEMBERSHIP] Discovered node %s at gossip=%s", nodeID, node.GossipAddr)
				}
			}
		}
	}

	return others, nil
}

// getString safely extracts a string from a map
func getString(m map[string]interface{}, key string) string {
	if v, ok := m[key].(string); ok {
		return v
	}
	return ""
}

// getStrings extracts a list of strings from a decoded JSON map.
func getStrings(m map[string]interface{}, key string) []string {
	list, _ := m[key].([]interface{})
	out := make([]string, 0, len(list))
	for _, v := range list {
		if str, ok := v.(string); ok {
			out = append(out, str)
		}
	}
	return normalizeCapabilities(out)
}
