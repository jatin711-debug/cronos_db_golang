package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"github.com/spf13/cobra"
	"google.golang.org/grpc/status"
)

// Every partition keeps its own record of a consumer group, and the partition's
// leader has the current one. So the groups are read as they are deleted: from
// each node that leads a partition.

// groupOnTopic is a consumer group with the partitions that have a record of
// it, and for each the node that leads the partition.
type groupOnTopic struct {
	id, topic  string
	partitions []int32
	leader     map[int32]string
}

// consumerGroups asks every leader for its groups. problems says what is
// missing from them.
func consumerGroups(ctx context.Context, l *leaders) (groups []*groupOnTopic, problems []string) {
	nodes, leaderless := l.nodes()
	for _, id := range leaderless {
		problems = append(problems, fmt.Sprintf("partition %d has no leader at the moment", id))
	}
	type key struct{ id, topic string }
	seen := make(map[key]*groupOnTopic)
	for _, node := range nodes {
		admin, err := l.admin(node)
		if err != nil {
			problems = append(problems, err.Error())
			continue
		}
		resp, err := admin.ListConsumerGroups(ctx, &types.AdminListConsumerGroupsRequest{})
		if err != nil {
			problems = append(problems, fmt.Sprintf("node %s: %s", node, status.Convert(err).Message()))
			continue
		}
		for _, g := range resp.GetGroups() {
			for _, id := range g.GetPartitions() {
				if l.of[id] != node {
					continue // a replica, which may be behind
				}
				k := key{g.GetGroupId(), g.GetTopic()}
				if seen[k] == nil {
					seen[k] = &groupOnTopic{id: k.id, topic: k.topic, leader: make(map[int32]string)}
					groups = append(groups, seen[k])
				}
				seen[k].partitions = append(seen[k].partitions, id)
				seen[k].leader[id] = node
			}
		}
	}
	for _, g := range groups {
		slices.Sort(g.partitions)
	}
	slices.SortFunc(groups, func(a, b *groupOnTopic) int {
		return cmp.Or(cmp.Compare(a.id, b.id), cmp.Compare(a.topic, b.topic))
	})
	return groups, problems
}

func incomplete(problems []string) error {
	if len(problems) == 0 {
		return nil
	}
	return fmt.Errorf("this is not everything:\n  %s", strings.Join(problems, "\n  "))
}

func consumerListCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "list",
		Short: "List the consumer groups of every partition",
		Long: `List the consumer groups of the cluster, with the partitions they have read from.

The command asks each node that leads a partition. If one of them cannot be
reached it prints what the others have, and fails.`,
		Args:         cobra.NoArgs,
		SilenceUsage: true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			l, err := findLeaders(ctx)
			if err != nil {
				return err
			}
			groups, problems := consumerGroups(ctx, l)
			for _, g := range groups {
				fmt.Fprintf(cmd.OutOrStdout(), "%s topic=%s partitions=%v\n", g.id, g.topic, g.partitions)
			}
			return incomplete(problems)
		},
	}
}

func consumerLagCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "lag [group-id]",
		Short: "Show how far a consumer group is behind, on every partition",
		Long: `Show how far a consumer group is behind, on every partition it has read from.

The offset is the first one the group has not finished with, and -1 if it has
finished nothing. The lag is how many entries of the partition's log are from
there on. That includes events that are not due yet, events of other topics on
the partition, and the entry that the cluster adds to a log when its leader
changes: a group that has finished everything can show a lag of 1 or 2 until a
consumer is connected again.

The command asks each node that leads a partition. If one of them cannot be
reached it prints what the others have, and fails.`,
		Args:         cobra.ExactArgs(1),
		SilenceUsage: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			l, err := findLeaders(ctx)
			if err != nil {
				return err
			}
			groups, problems := consumerGroups(ctx, l)
			out, found := cmd.OutOrStdout(), false
			for _, g := range groups {
				if g.id != args[0] {
					continue
				}
				found = true
				fmt.Fprintf(out, "Group: %s\nTopic: %s\nPartitions: %v\n", g.id, g.topic, g.partitions)
				total := int64(0)
				for _, id := range g.partitions {
					resp, err := lagOn(ctx, l, g, id)
					if err != nil {
						problems = append(problems, fmt.Sprintf("node %s, partition %d: %s", g.leader[id], id, status.Convert(err).Message()))
						continue
					}
					total += resp.GetLag()
					fmt.Fprintf(out, "  Partition %d -> Offset %d, lag %d\n", id, resp.GetCommittedOffset(), resp.GetLag())
				}
				fmt.Fprintf(out, "Lag: %d\n", total)
			}
			if err := incomplete(problems); err != nil {
				return err
			}
			if !found {
				return errors.New("there is no such consumer group")
			}
			return nil
		},
	}
}

func lagOn(ctx context.Context, l *leaders, g *groupOnTopic, partition int32) (*types.AdminConsumerGroupLagResponse, error) {
	admin, err := l.admin(g.leader[partition])
	if err != nil {
		return nil, err
	}
	resp, err := admin.GetConsumerGroupLag(ctx, &types.AdminConsumerGroupLag{GroupId: g.id, PartitionId: partition})
	if err == nil && resp.GetLag() < 0 {
		// What a node answers that does not have the partition or the group.
		return nil, errors.New("it does not have the group any more; repeat the command")
	}
	return resp, err
}
