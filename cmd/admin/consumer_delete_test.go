package main

import (
	"context"
	"io"
	"strings"
	"testing"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// leadingNode is one node of a cluster, as the command sees it.
type leadingNode struct {
	types.AdminServiceClient
	id         string
	partitions []*types.PartitionInfo
	addresses  map[string]string
	reply      *types.DeleteConsumerGroupResponse
	err        error
	asked      int
}

func (n *leadingNode) GetClusterTopology(context.Context, *types.GetClusterTopologyRequest, ...grpc.CallOption) (*types.ClusterTopology, error) {
	return &types.ClusterTopology{LocalNodeId: n.id, IsClusterMode: true}, nil
}

// partitionList is the partition service of a node.
type partitionList struct {
	types.PartitionServiceClient
	*leadingNode
}

func (n partitionList) ListPartitions(context.Context, *types.ListPartitionsRequest, ...grpc.CallOption) (*types.ListPartitionsResponse, error) {
	return &types.ListPartitionsResponse{Partitions: n.partitions, NodeAddresses: n.addresses}, nil
}

func (n *leadingNode) DeleteConsumerGroup(context.Context, *types.DeleteConsumerGroupRequest, ...grpc.CallOption) (*types.DeleteConsumerGroupResponse, error) {
	n.asked++
	return n.reply, n.err
}

func deletedOn(partition int32, unconfirmed ...string) *types.DeleteConsumerGroupResponse {
	return &types.DeleteConsumerGroupResponse{Partitions: []*types.DeletedGroupPartition{{PartitionId: partition, UnconfirmedReplicas: unconfirmed}}}
}

func TestConsumerDeleteAsksEveryLeader(t *testing.T) {
	notFound := status.Error(codes.NotFound, "none here")
	for name, tc := range map[string]struct {
		first, second leadingNode
		addresses     map[string]string
		fails         string // part of the reason, or empty
	}{
		"both have it":        {first: leadingNode{reply: deletedOn(0)}, second: leadingNode{reply: deletedOn(1)}},
		"one has it":          {first: leadingNode{err: notFound}, second: leadingNode{reply: deletedOn(1)}},
		"none has it":         {first: leadingNode{err: notFound}, second: leadingNode{err: notFound}, fails: "no such consumer group"},
		"consumers connected": {first: leadingNode{reply: deletedOn(0)}, second: leadingNode{err: status.Error(codes.FailedPrecondition, "consumers connected")}, fails: "node b: consumers connected"},
		"not confirmed":       {first: leadingNode{reply: deletedOn(0, "c")}, second: leadingNode{reply: deletedOn(1)}, fails: "partition 0: not confirmed by c"},
		"unknown address":     {first: leadingNode{reply: deletedOn(0)}, second: leadingNode{}, addresses: map[string]string{}, fails: "node b has no address"},
	} {
		t.Run(name, func(t *testing.T) {
			first, second := tc.first, tc.second
			first.id, second.id = "a", "b"
			first.partitions = []*types.PartitionInfo{{PartitionId: 0, LeaderId: "a"}, {PartitionId: 1, LeaderId: "b"}, {PartitionId: 2, LeaderId: "a"}}
			first.addresses = map[string]string{"b": "b:9000"}
			if tc.addresses != nil {
				first.addresses = tc.addresses
			}
			oldAdmin, oldPart, oldDial := adminClient, partClient, dialAdmin
			t.Cleanup(func() { adminClient, partClient, dialAdmin = oldAdmin, oldPart, oldDial })
			adminClient, partClient = &first, partitionList{leadingNode: &first}
			dialAdmin = func(address string) (types.AdminServiceClient, error) {
				if address != "b:9000" {
					t.Errorf("dialled %s", address)
				}
				return &second, nil
			}

			cmd := consumerCmd()
			cmd.SetArgs([]string{"delete", "g"})
			cmd.SetOut(io.Discard)
			cmd.SetErr(io.Discard)
			err := cmd.Execute()
			if tc.fails == "" && err != nil {
				t.Fatal(err)
			}
			if tc.fails != "" && (err == nil || !strings.Contains(err.Error(), tc.fails)) {
				t.Fatalf("error %v, want one that says %q", err, tc.fails)
			}
			if first.asked != 1 || (tc.addresses == nil && second.asked != 1) {
				t.Fatalf("the nodes were asked %d and %d times, want once each", first.asked, second.asked)
			}
		})
	}
}
