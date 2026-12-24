package main

import (
	"context"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"google.golang.org/grpc"
)

// queueNode leads a partition with n dead letters.
type queueNode struct {
	leadingNode
	n       int
	deleted *types.SelectDeadLetters
	retried *types.SelectDeadLetters
}

func (q *queueNode) ListDeadLetters(_ context.Context, req *types.ListDeadLettersRequest, _ ...grpc.CallOption) (*types.ListDeadLettersResponse, error) {
	from := 0
	if req.GetPageToken() != "" {
		fmt.Sscan(req.GetPageToken(), &from)
	}
	resp := &types.ListDeadLettersResponse{}
	// A page can be shorter than asked for.
	for ; from < q.n && len(resp.DeadLetters) < min(int(req.GetPageSize()), 3); from++ {
		resp.DeadLetters = append(resp.DeadLetters, &types.DeadLetter{Id: fmt.Sprintf("id%d", from), PartitionId: req.GetPartitionId(), Offset: int64(from), LastError: "failed", Topic: "orders"})
	}
	if from < q.n {
		resp.NextPageToken = fmt.Sprint(from)
	}
	return resp, nil
}

func (q *queueNode) GetDeadLetter(_ context.Context, req *types.GetDeadLetterRequest, _ ...grpc.CallOption) (*types.GetDeadLetterResponse, error) {
	return &types.GetDeadLetterResponse{DeadLetter: &types.DeadLetter{Id: req.GetId()}, Payload: []byte("\xffbinary")}, nil
}

func (q *queueNode) DeleteDeadLetters(_ context.Context, req *types.DeleteDeadLettersRequest, _ ...grpc.CallOption) (*types.DeleteDeadLettersResponse, error) {
	q.deleted = req.GetSelect()
	return &types.DeleteDeadLettersResponse{Deleted: 1}, nil
}

func (q *queueNode) RetryDeadLetters(_ context.Context, req *types.RetryDeadLettersRequest, _ ...grpc.CallOption) (*types.RetryDeadLettersResponse, error) {
	q.retried = req.GetSelect()
	return &types.RetryDeadLettersResponse{Retrying: 1, GroupsWithoutConsumers: []string{"billing"}, More: req.GetSelect().GetAll()}, nil
}

func TestDeadLetterCommands(t *testing.T) {
	asked := &leadingNode{id: "a", addresses: map[string]string{"b": "b:9000"}, partitions: []*types.PartitionInfo{{PartitionId: 0, LeaderId: "a"}, {PartitionId: 4, LeaderId: "b"}, {PartitionId: 5}}}
	leader := &queueNode{n: 8}
	oldAdmin, oldPart, oldDial := adminClient, partClient, dialAdmin
	t.Cleanup(func() { adminClient, partClient, dialAdmin = oldAdmin, oldPart, oldDial })
	adminClient, partClient = asked, partitionList{leadingNode: asked}
	dialAdmin = func(string) (types.AdminServiceClient, error) { return leader, nil }

	run := func(args string) (string, error) {
		var out strings.Builder
		cmd := deadLettersCmd()
		cmd.SetArgs(strings.Fields(args))
		cmd.SetOut(&out)
		cmd.SetErr(io.Discard)
		err := cmd.Execute()
		return out.String(), err
	}
	for args, want := range map[string]int{"list -p 4": 9, "list -p 4 --limit 5": 6} {
		out, err := run(args)
		if err != nil || strings.Count(out, "\n") != want {
			t.Errorf("%s: %v, printed\n%s\nwant %d lines", args, err, out, want)
		}
	}
	if out, err := run("show -p 4 x --payload-only"); err != nil || out != "\xffbinary" {
		t.Errorf("payload: %q, %v", out, err)
	}
	if out, err := run("show -p 4 x"); err != nil || !strings.Contains(out, `"payload_base64": "/2JpbmFyeQ=="`) {
		t.Errorf("show: %q, %v", out, err)
	}
	if out, err := run("delete -p 4 x"); err != nil || out != "deleted: 1\n" || leader.deleted.GetPartitionId() != 4 || leader.deleted.GetIds()[0] != "x" {
		t.Errorf("delete: %q, %v, asked for %v", out, err, leader.deleted)
	}
	if _, err := run("delete -p 4 --all --group g"); err != nil || !leader.deleted.GetAll() || leader.deleted.GetConsumerGroup() != "g" {
		t.Errorf("delete --all: %v, asked for %v", err, leader.deleted)
	}
	if out, err := run("retry -p 4 x"); err != nil || out != "retrying: 1\n" || leader.retried.GetPartitionId() != 4 || leader.retried.GetIds()[0] != "x" {
		t.Errorf("retry: %q, %v, asked for %v", out, err, leader.retried)
	}
	if _, err := run("retry -p 4 x y"); err == nil || !strings.Contains(err.Error(), "1 of the IDs") {
		t.Errorf("retry of two, one of which is not there: %v", err)
	}
	if out, err := run("retry -p 4 --all --group g"); err == nil || !strings.Contains(err.Error(), "more than can be retried") || out != "retrying: 1\n" || leader.retried.GetConsumerGroup() != "g" {
		t.Errorf("retry of more than there may be: %q, %v, asked for %v", out, err, leader.retried)
	}
	leader.deleted, leader.retried = nil, nil
	for args, reason := range map[string]string{
		"list":                    "partition-id",
		"list -p 5":               "no leader at the moment",
		"list -p 6":               "no partition 6",
		"delete -p 4":             "or --all",
		"delete -p 4 --all x":     "either IDs or --all",
		"retry -p 4":              "or --all",
		"delete -p 4 x --group g": "--group goes with --all",
	} {
		if _, err := run(args); err == nil || !strings.Contains(err.Error(), reason) {
			t.Errorf("%s: error %v, want one that says %q", args, err, reason)
		}
	}
	if leader.deleted != nil || leader.retried != nil {
		t.Errorf("a refused command deleted %v, or retried %v", leader.deleted, leader.retried)
	}
	if _, err := run("delete -p 4 x y"); err == nil || !strings.Contains(err.Error(), "1 of the IDs") {
		t.Errorf("one of two IDs is not there: %v", err)
	}
}
