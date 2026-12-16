package errs

import (
	"context"
	"fmt"
	"testing"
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
