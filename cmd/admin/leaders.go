package main

import (
	"context"
	"fmt"
	"sort"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

// leaders says which node leads each partition and how to reach it. Consumer
// groups and dead letters are changed on the partition's leader only, and the
// command is given one node of the cluster.
type leaders struct {
	local     string
	of        map[int32]string
	addresses map[string]string
}

// dialAdmin reaches another node of the cluster. Tests replace it.
var dialAdmin = func(address string) (types.AdminServiceClient, error) {
	conn, err := connect(address)
	if err != nil {
		return nil, err
	}
	return types.NewAdminServiceClient(conn), nil
}

// findLeaders asks the node that the command was given.
func findLeaders(ctx context.Context) (*leaders, error) {
	topology, err := adminClient.GetClusterTopology(ctx, &types.GetClusterTopologyRequest{})
	if err != nil {
		return nil, err
	}
	partitions, err := partClient.ListPartitions(ctx, &types.ListPartitionsRequest{})
	if err != nil {
		return nil, err
	}
	l := &leaders{local: topology.GetLocalNodeId(), of: make(map[int32]string), addresses: partitions.GetNodeAddresses()}
	for _, p := range partitions.GetPartitions() {
		l.of[p.GetPartitionId()] = p.GetLeaderId()
		if !topology.GetIsClusterMode() {
			l.of[p.GetPartitionId()] = l.local
		}
	}
	return l, nil
}

// nodes returns the nodes that lead a partition, sorted, and the partitions
// that nobody leads.
func (l *leaders) nodes() (nodes []string, leaderless []int32) {
	seen := make(map[string]bool)
	for id, node := range l.of {
		if node == "" {
			leaderless = append(leaderless, id)
		} else if !seen[node] {
			seen[node] = true
			nodes = append(nodes, node)
		}
	}
	sort.Strings(nodes)
	sort.Slice(leaderless, func(i, j int) bool { return leaderless[i] < leaderless[j] })
	return nodes, leaderless
}

// admin returns a client of a node.
func (l *leaders) admin(node string) (types.AdminServiceClient, error) {
	if node == l.local {
		return adminClient, nil
	}
	address := l.addresses[node]
	if address == "" {
		return nil, fmt.Errorf("node %s has no address for clients (--advertise-grpc-addr); repeat the command with --server set to it", node)
	}
	return dialAdmin(address)
}

// adminOf returns a client of the node that leads a partition.
func (l *leaders) adminOf(partition int32) (types.AdminServiceClient, error) {
	node, exists := l.of[partition]
	if !exists {
		return nil, fmt.Errorf("there is no partition %d", partition)
	}
	if node == "" {
		return nil, fmt.Errorf("partition %d has no leader at the moment; try again", partition)
	}
	return l.admin(node)
}
