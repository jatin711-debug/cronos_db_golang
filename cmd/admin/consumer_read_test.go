package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// groupNode is a node of a cluster and what it says about consumer groups.
type groupNode struct {
	types.AdminServiceClient
	groups []*types.AdminConsumerGroupSummary
	lags   map[int32][2]int64 // committed offset and lag
	err    error
}

func (n *groupNode) ListConsumerGroups(context.Context, *types.AdminListConsumerGroupsRequest, ...grpc.CallOption) (*types.AdminListConsumerGroupsResponse, error) {
	return &types.AdminListConsumerGroupsResponse{Groups: n.groups}, n.err
}

func (n *groupNode) GetConsumerGroupLag(_ context.Context, req *types.AdminConsumerGroupLag, _ ...grpc.CallOption) (*types.AdminConsumerGroupLagResponse, error) {
	lag, exists := n.lags[req.GetPartitionId()]
	if !exists {
		lag = [2]int64{-1, -1}
	}
	return &types.AdminConsumerGroupLagResponse{CommittedOffset: lag[0], Lag: lag[1]}, nil
}

// askedNode is the node that the command is given. It knows who leads what.
type askedNode struct {
	groupNode
	leaders []string
}

func (n *askedNode) GetClusterTopology(context.Context, *types.GetClusterTopologyRequest, ...grpc.CallOption) (*types.ClusterTopology, error) {
	return &types.ClusterTopology{LocalNodeId: "a", IsClusterMode: true}, nil
}

// itsPartitions is the partition service of that node.
type itsPartitions struct {
	types.PartitionServiceClient
	*askedNode
}

func (n itsPartitions) ListPartitions(context.Context, *types.ListPartitionsRequest, ...grpc.CallOption) (*types.ListPartitionsResponse, error) {
	resp := &types.ListPartitionsResponse{NodeAddresses: map[string]string{"b": "b:9000", "c": "c:9000"}}
	for id, leader := range n.leaders {
		resp.Partitions = append(resp.Partitions, &types.PartitionInfo{PartitionId: int32(id), LeaderId: leader})
	}
	return resp, nil
}

func onPartitions(group, topic string, partitions ...int32) *types.AdminConsumerGroupSummary {
	return &types.AdminConsumerGroupSummary{GroupId: group, Topic: topic, Partitions: partitions}
}

func TestConsumerListAndLagReadEveryPartitionFromItsLeader(t *testing.T) {
	// a leads partitions 0 and 2, b leads 1. Both have copies of all three; of
	// billing on 1, a's copy is behind.
	first := func() *askedNode {
		return &askedNode{leaders: []string{"a", "b", "a"}, groupNode: groupNode{
			groups: []*types.AdminConsumerGroupSummary{onPartitions("shipping", "orders", 2), onPartitions("billing", "orders", 0, 1, 2)},
			lags:   map[int32][2]int64{0: {5, 2}, 1: {0, 99}, 2: {-1, 7}},
		}}
	}
	second := func() *groupNode {
		return &groupNode{
			groups: []*types.AdminConsumerGroupSummary{onPartitions("billing", "orders", 0, 1, 2), onPartitions("audit", "orders", 1)},
			lags:   map[int32][2]int64{0: {0, 99}, 1: {8, 0}},
		}
	}
	for name, tc := range map[string]struct {
		args   []string
		change func(a *askedNode, b *groupNode)
		prints string
		fails  string // part of the reason, or empty
	}{
		"list": {args: []string{"list"},
			prints: "audit topic=orders partitions=[1]\nbilling topic=orders partitions=[0 1 2]\nshipping topic=orders partitions=[2]\n"},
		"lag": {args: []string{"lag", "billing"},
			prints: "Group: billing\nTopic: orders\nPartitions: [0 1 2]\n  Partition 0 -> Offset 5, lag 2\n  Partition 1 -> Offset 8, lag 0\n  Partition 2 -> Offset -1, lag 7\nLag: 9\n"},
		"a group that partition 0 does not have": {args: []string{"lag", "audit"},
			prints: "Group: audit\nTopic: orders\nPartitions: [1]\n  Partition 1 -> Offset 8, lag 0\nLag: 0\n"},
		"no such group": {args: []string{"lag", "nobody"}, fails: "there is no such consumer group"},
		"a node that does not answer": {args: []string{"list"},
			change: func(_ *askedNode, b *groupNode) { b.err = status.Error(codes.Unavailable, "gone") },
			prints: "billing topic=orders partitions=[0 2]\nshipping topic=orders partitions=[2]\n", fails: "node b: gone"},
		// Not "there is no such group": the node that does not answer may have it.
		"a group that may be on a node that does not answer": {args: []string{"lag", "audit"},
			change: func(_ *askedNode, b *groupNode) { b.err = status.Error(codes.Unavailable, "gone") },
			fails:  "node b: gone"},
		"a partition without a leader": {args: []string{"lag", "billing"},
			change: func(a *askedNode, _ *groupNode) { a.leaders[1] = "" },
			prints: "Group: billing\nTopic: orders\nPartitions: [0 2]\n  Partition 0 -> Offset 5, lag 2\n  Partition 2 -> Offset -1, lag 7\nLag: 9\n", fails: "partition 1 has no leader"},
		"a node that lost the partition meanwhile": {args: []string{"lag", "billing"},
			change: func(_ *askedNode, b *groupNode) { delete(b.lags, 1) },
			prints: "Group: billing\nTopic: orders\nPartitions: [0 1 2]\n  Partition 0 -> Offset 5, lag 2\n  Partition 2 -> Offset -1, lag 7\nLag: 9\n", fails: "node b, partition 1: it does not have the group any more"},
	} {
		t.Run(name, func(t *testing.T) {
			a, b := first(), second()
			if tc.change != nil {
				tc.change(a, b)
			}
			oldAdmin, oldPart, oldDial := adminClient, partClient, dialAdmin
			t.Cleanup(func() { adminClient, partClient, dialAdmin = oldAdmin, oldPart, oldDial })
			adminClient, partClient = a, itsPartitions{askedNode: a}
			dialAdmin = func(address string) (types.AdminServiceClient, error) {
				if address != "b:9000" {
					return nil, errors.New("dialled " + address)
				}
				return b, nil
			}
			var out bytes.Buffer
			cmd := consumerCmd()
			cmd.SetArgs(tc.args)
			cmd.SetOut(&out)
			cmd.SetErr(io.Discard)
			err := cmd.Execute()
			if tc.fails == "" && err != nil {
				t.Fatal(err)
			}
			if tc.fails != "" && (err == nil || !strings.Contains(err.Error(), tc.fails)) {
				t.Fatalf("error %v, want one that says %q", err, tc.fails)
			}
			if out.String() != tc.prints {
				t.Fatalf("printed:\n%swant:\n%s", out.String(), tc.prints)
			}
		})
	}
}
