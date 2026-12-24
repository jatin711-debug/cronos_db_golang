// Package errs classifies gRPC and message errors for client retry and routing decisions.
package errs

import (
	"context"
	"errors"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// IsRetryable reports whether an RPC error is transient/retryable.
// Non-gRPC errors are treated as non-retryable by default so that application-level
// failures (serialization, validation, etc.) fail fast instead of being retried.
func IsRetryable(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	st, ok := status.FromError(err)
	if !ok {
		return false
	}

	switch st.Code() {
	case codes.Unavailable, codes.DeadlineExceeded, codes.Aborted:
		return true
	case codes.ResourceExhausted:
		// ResourceExhausted typically indicates tenant quota exhaustion.
		// Retry amplifies the problem; callers should back off or shed load.
		return false
	default:
		return false
	}
}

// IsOverloaded reports whether a node refused a request because it is at
// capacity or a quota is used up. The node is healthy and has answered: the
// caller should send less, and sending the same request to another node gets
// it nowhere.
func IsOverloaded(err error) bool {
	st, ok := status.FromError(err)
	return ok && st.Code() == codes.ResourceExhausted
}

// IsTimeout reports whether a request ended because its time was up. The node
// may be frozen or cut off, and the partition may be led elsewhere by now, but
// no node has said so.
func IsTimeout(err error) bool {
	return errors.Is(err, context.DeadlineExceeded) || status.Code(err) == codes.DeadlineExceeded
}

// IsLeaderRelated reports whether an error likely indicates stale routing.
func IsLeaderRelated(err error) bool {
	if err == nil {
		return false
	}
	st, ok := status.FromError(err)
	if ok && (st.Code() == codes.FailedPrecondition || st.Code() == codes.Unavailable) {
		return IsLeaderRelatedMessage(st.Message())
	}
	if ok {
		return false
	}
	return IsLeaderRelatedMessage(err.Error())
}

// IsLeaderRelatedMessage reports whether a raw error message contains wording
// that suggests the request was sent to the wrong node (e.g. stale leader metadata).
func IsLeaderRelatedMessage(message string) bool {
	m := strings.ToLower(message)
	phrases := []string{
		"not leader",
		"not the leader",
		"wrong leader",
		"stale leader",
		"leader changed",
		"leader not found",
		"no leader",
		"leader mismatch",
		"not current leader",
		"leader id mismatch",
		"leader election",
		// What a node that does not serve the partition answers.
		"not owned by this node",
		"changing leader",
		"retry against the partition leader",
		"does not lead partition",
	}
	for _, p := range phrases {
		if strings.Contains(m, p) {
			return true
		}
	}
	return false
}
