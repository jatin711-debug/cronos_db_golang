package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"github.com/spf13/cobra"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// consumerDeleteCmd deletes a consumer group on every partition of the cluster.
func consumerDeleteCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "delete [group-id]",
		Short: "Delete a consumer group and its progress, on every partition",
		Long: `Delete a consumer group and its progress, on every partition of the cluster.

Stop the group's consumers first: the deletion is refused while one is
connected. Retention no longer waits for a group that is deleted, and a group
created later under the same name starts afresh.

The command asks each node that leads a partition. It fails, and can be
repeated, when one of them cannot be reached or a replica has not confirmed.`,
		Args:         cobra.ExactArgs(1),
		SilenceUsage: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			l, err := findLeaders(ctx)
			if err != nil {
				return err
			}
			nodes, leaderless := l.nodes()
			var problems []string
			for _, id := range leaderless {
				problems = append(problems, fmt.Sprintf("partition %d has no leader at the moment", id))
			}
			found := false
			for _, node := range nodes {
				admin, err := l.admin(node)
				if err != nil {
					problems = append(problems, err.Error())
					continue
				}
				resp, err := admin.DeleteConsumerGroup(ctx, &types.DeleteConsumerGroupRequest{GroupId: args[0]})
				if status.Code(err) == codes.NotFound {
					continue
				}
				if err != nil {
					problems = append(problems, fmt.Sprintf("node %s: %s", node, status.Convert(err).Message()))
					continue
				}
				found = true
				for _, p := range resp.GetPartitions() {
					fmt.Fprintf(cmd.OutOrStdout(), "partition %d: deleted\n", p.GetPartitionId())
					if missing := p.GetUnconfirmedReplicas(); len(missing) > 0 {
						problems = append(problems, fmt.Sprintf("partition %d: not confirmed by %s", p.GetPartitionId(), strings.Join(missing, ", ")))
					}
				}
			}
			if len(problems) > 0 {
				return fmt.Errorf("the group is not deleted everywhere; repeat the command once this is settled:\n  %s", strings.Join(problems, "\n  "))
			}
			if !found {
				return errors.New("there is no such consumer group")
			}
			return nil
		},
	}
}
