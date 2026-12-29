package errs

import (
	"context"
	"fmt"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestIsRetryable_ContextDeadlineExceeded(t *testing.T) {
	if !IsRetryable(context.DeadlineExceeded) {
		t.Fatal("expected context.DeadlineExceeded to be retryable")
	}
	if !IsRetryable(fmt.Errorf("wrapped: %w", context.DeadlineExceeded)) {
		t.Fatal("expected wrapped context.DeadlineExceeded to be retryable")
	}
	if IsRetryable(context.Canceled) {
		t.Fatal("expected context.Canceled not to be retryable")
	}
}

// Running out of time is not an answer about who leads a partition.
func TestIsTimeout_IsNotLeaderRelated(t *testing.T) {
	for _, err := range []error{
		context.DeadlineExceeded,
		fmt.Errorf("wrapped: %w", context.DeadlineExceeded),
		status.Error(codes.DeadlineExceeded, "context deadline exceeded"),
	} {
		if !IsTimeout(err) || IsLeaderRelated(err) {
			t.Errorf("%v: timeout=%v leader-related=%v, want a timeout only", err, IsTimeout(err), IsLeaderRelated(err))
		}
	}
	for _, err := range []error{nil, context.Canceled, status.Error(codes.FailedPrecondition, "not the leader")} {
		if IsTimeout(err) {
			t.Errorf("%v counts as a timeout", err)
		}
	}
}
