package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"text/tabwriter"
	"time"
	"unicode/utf8"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"github.com/spf13/cobra"
)

// deadLettersCmd groups the commands about deliveries that failed for good.
func deadLettersCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "dead-letters",
		Short: "Look at, retry and delete deliveries that failed for good",
		Long: `Look at, retry and delete deliveries that failed for good.

A delivery that a consumer group fails --max-retries times becomes a dead letter
of its partition. It stays until it is deleted, or retried and acknowledged.

The commands work on one partition at a time. They ask the node that leads it,
which the node given with --server names.`,
	}
	cmd.AddCommand(deadLettersListCmd(), deadLettersShowCmd(), deadLettersRetryCmd(), deadLettersDeleteCmd())
	for _, c := range cmd.Commands() {
		c.SilenceUsage = true
		c.Flags().Int32P("partition-id", "p", 0, "Partition")
		_ = c.MarkFlagRequired("partition-id")
	}
	return cmd
}

// deadLetterLeader returns the partition the command is about and a client of
// the node that leads it.
func deadLetterLeader(ctx context.Context, cmd *cobra.Command) (int32, types.AdminServiceClient, error) {
	partition, err := cmd.Flags().GetInt32("partition-id")
	if err != nil {
		return 0, nil, err
	}
	l, err := findLeaders(ctx)
	if err != nil {
		return 0, nil, err
	}
	admin, err := l.adminOf(partition)
	return partition, admin, err
}

func deadLettersListCmd() *cobra.Command {
	var group string
	var limit int
	cmd := &cobra.Command{
		Use:   "list",
		Short: "List dead letters, oldest first, without their payloads",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			partition, admin, err := deadLetterLeader(ctx, cmd)
			if err != nil {
				return err
			}
			out := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 0, 2, ' ', 0)
			defer out.Flush()
			listed, token := 0, ""
			for listed < limit {
				resp, err := admin.ListDeadLetters(ctx, &types.ListDeadLettersRequest{PartitionId: partition, ConsumerGroup: group, PageSize: int32(min(limit-listed, 1000)), PageToken: token})
				if err != nil {
					return err
				}
				for _, d := range resp.GetDeadLetters() {
					if listed == 0 {
						fmt.Fprintln(out, "ID\tFAILED AT\tGROUP\tTOPIC\tMESSAGE ID\tOFFSET\tATTEMPTS\tBYTES\tERROR")
					}
					listed++
					failure := d.GetLastError()
					if d.GetRetrying() {
						failure = "(retrying) " + failure
					}
					fmt.Fprintf(out, "%s\t%s\t%s\t%s\t%s\t%d\t%d\t%d\t%s\n", d.GetId(), time.UnixMilli(d.GetFailedAtUnixMs()).UTC().Format(time.RFC3339),
						orDash(d.GetConsumerGroup()), d.GetTopic(), d.GetMessageId(), d.GetOffset(), d.GetAttempts(), d.GetPayloadBytes(), failure)
				}
				if token = resp.GetNextPageToken(); token == "" {
					break
				}
			}
			if listed == 0 {
				fmt.Fprintln(cmd.ErrOrStderr(), "no dead letters")
			} else if listed == limit && token != "" {
				fmt.Fprintf(cmd.ErrOrStderr(), "%d listed, and there may be more; raise --limit\n", listed)
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&group, "group", "", "Only those of this consumer group")
	cmd.Flags().IntVar(&limit, "limit", 100, "List at most this many")
	return cmd
}

func orDash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}

func deadLettersShowCmd() *cobra.Command {
	var payloadOnly bool
	cmd := &cobra.Command{
		Use:   "show [id]",
		Short: "Show one dead letter with its payload, as JSON",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			partition, admin, err := deadLetterLeader(ctx, cmd)
			if err != nil {
				return err
			}
			resp, err := admin.GetDeadLetter(ctx, &types.GetDeadLetterRequest{PartitionId: partition, Id: args[0]})
			if err != nil {
				return err
			}
			if payloadOnly {
				_, err := cmd.OutOrStdout().Write(resp.GetPayload())
				return err
			}
			d := resp.GetDeadLetter()
			shown := struct {
				ID            string            `json:"id"`
				Partition     int32             `json:"partition"`
				Offset        int64             `json:"offset"`
				MessageID     string            `json:"message_id"`
				Topic         string            `json:"topic"`
				ConsumerGroup string            `json:"consumer_group"`
				Subscription  string            `json:"subscription"`
				Attempts      int32             `json:"attempts"`
				LastError     string            `json:"last_error"`
				FailedAt      time.Time         `json:"failed_at"`
				ScheduledFor  time.Time         `json:"scheduled_for"`
				Retrying      bool              `json:"retrying"`
				Meta          map[string]string `json:"meta,omitempty"`
				Payload       *string           `json:"payload,omitempty"`
				PayloadBase64 string            `json:"payload_base64,omitempty"`
			}{d.GetId(), d.GetPartitionId(), d.GetOffset(), d.GetMessageId(), d.GetTopic(), d.GetConsumerGroup(), d.GetSubscriber(), d.GetAttempts(), d.GetLastError(),
				time.UnixMilli(d.GetFailedAtUnixMs()).UTC(), time.UnixMilli(d.GetScheduleTs()).UTC(), d.GetRetrying(), resp.GetMeta(), nil, ""}
			if utf8.Valid(resp.GetPayload()) {
				text := string(resp.GetPayload())
				shown.Payload = &text
			} else {
				shown.PayloadBase64 = base64.StdEncoding.EncodeToString(resp.GetPayload())
			}
			enc := json.NewEncoder(cmd.OutOrStdout())
			enc.SetEscapeHTML(false)
			enc.SetIndent("", "  ")
			return enc.Encode(shown)
		},
	}
	cmd.Flags().BoolVar(&payloadOnly, "payload-only", false, "Write only the payload, byte for byte")
	return cmd
}

// selection adds the flags that name dead letters and returns a function that
// reads them.
func selection(cmd *cobra.Command) func(partition int32, ids []string) (*types.SelectDeadLetters, error) {
	var all bool
	var group string
	cmd.Flags().BoolVar(&all, "all", false, "All of the partition's, instead of IDs")
	cmd.Flags().StringVar(&group, "group", "", "With --all: only those of this consumer group")
	return func(partition int32, ids []string) (*types.SelectDeadLetters, error) {
		switch {
		case all && len(ids) > 0:
			return nil, errors.New("give either IDs or --all")
		case !all && len(ids) == 0:
			return nil, errors.New("give the IDs of the dead letters (see dead-letters list), or --all")
		case !all && group != "":
			return nil, errors.New("--group goes with --all")
		}
		return &types.SelectDeadLetters{PartitionId: partition, Ids: ids, All: all, ConsumerGroup: group}, nil
	}
}

func deadLettersRetryCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "retry [id...]",
		Short: "Deliver dead letters to their consumer groups again",
		Long: `Deliver dead letters to their consumer groups again: those with the given IDs, or
with --all those of the partition or of one consumer group.

The command returns when they are queued. The groups' connected consumers get
them as they have credits, each up to --max-retries times. A dead letter leaves
the queue once it is acknowledged. One that fails again stays, and so do all that
wait when another node becomes the partition's leader: retry them again then.
"dead-letters list" marks those that are being retried.`,
	}
	selected := selection(cmd)
	cmd.RunE = func(cmd *cobra.Command, args []string) error {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
		defer cancel()
		partition, admin, err := deadLetterLeader(ctx, cmd)
		if err != nil {
			return err
		}
		what, err := selected(partition, args)
		if err != nil {
			return err
		}
		resp, err := admin.RetryDeadLetters(ctx, &types.RetryDeadLettersRequest{Select: what})
		if err != nil {
			return err
		}
		fmt.Fprintf(cmd.OutOrStdout(), "retrying: %d\n", resp.GetRetrying())
		for _, group := range resp.GetGroupsWithoutConsumers() {
			fmt.Fprintf(cmd.ErrOrStderr(), "group %s has no consumer connected to partition %d; its dead letters wait for one\n", group, partition)
		}
		if resp.GetMore() {
			return errors.New("there are more than can be retried at a time; run the command again once these are through")
		}
		if missing := len(args) - int(resp.GetRetrying()); missing > 0 {
			return fmt.Errorf("%d of the IDs are not there (any more), or were given twice", missing)
		}
		return nil
	}
	return cmd
}

func deadLettersDeleteCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "delete [id...]",
		Short: "Delete dead letters for good",
		Long:  "Delete dead letters for good: those with the given IDs, or with --all those of the partition or of one consumer group.",
	}
	selected := selection(cmd)
	cmd.RunE = func(cmd *cobra.Command, args []string) error {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
		defer cancel()
		partition, admin, err := deadLetterLeader(ctx, cmd)
		if err != nil {
			return err
		}
		what, err := selected(partition, args)
		if err != nil {
			return err
		}
		resp, err := admin.DeleteDeadLetters(ctx, &types.DeleteDeadLettersRequest{Select: what})
		if err != nil {
			return err
		}
		fmt.Fprintf(cmd.OutOrStdout(), "deleted: %d\n", resp.GetDeleted())
		if missing := len(args) - int(resp.GetDeleted()); missing > 0 {
			return fmt.Errorf("%d of the IDs are not there (any more), or were given twice", missing)
		}
		return nil
	}
	return cmd
}
