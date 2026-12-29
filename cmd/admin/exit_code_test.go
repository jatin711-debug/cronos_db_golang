package main

import (
	"context"
	"io"
	"strings"
	"testing"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"google.golang.org/grpc"
)

// failingNode answers every request, and says that it did not do what it was
// asked to.
type failingNode struct {
	types.EventServiceClient
	types.AdminServiceClient
}

func (failingNode) Publish(context.Context, *types.PublishRequest, ...grpc.CallOption) (*types.PublishResponse, error) {
	return &types.PublishResponse{Error: "schema validation failed"}, nil
}

func (failingNode) RunRetention(context.Context, *types.RunRetentionRequest, ...grpc.CallOption) (*types.RunRetentionResponse, error) {
	return &types.RunRetentionResponse{Error: "partition 9 not found"}, nil
}

func (failingNode) RunCompaction(context.Context, *types.RunCompactionRequest, ...grpc.CallOption) (*types.RunCompactionResponse, error) {
	return &types.RunCompactionResponse{Error: "partition 9 not found"}, nil
}

// main exits with status 1 when the command returns an error, and cobra prints
// it. A script has no other way to tell that the node did nothing.
func TestCommandsFailWhenTheNodeRefuses(t *testing.T) {
	oldClient, oldAdmin := client, adminClient
	t.Cleanup(func() { client, adminClient = oldClient, oldAdmin })
	client, adminClient = failingNode{}, failingNode{}

	for command, reason := range map[string]string{
		"retention-run --partition-id 9 --max-age-hours 1": "partition 9 not found",
		"compaction-run --partition-id 9":                  "partition 9 not found",
		"publish orders {}":                                "schema validation failed",
	} {
		cmd := adminCmd()
		if strings.HasPrefix(command, "publish") {
			cmd = debugCmd()
		}
		var stderr strings.Builder
		cmd.SetArgs(strings.Fields(command))
		cmd.SetOut(io.Discard)
		cmd.SetErr(&stderr)
		if err := cmd.Execute(); err == nil {
			t.Errorf("%s succeeds although the node refused", command)
			continue
		}
		if !strings.Contains(stderr.String(), reason) {
			t.Errorf("%s does not say why it failed: %q", command, stderr.String())
		}
	}
}
