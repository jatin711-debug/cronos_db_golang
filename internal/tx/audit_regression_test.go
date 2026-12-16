package tx

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

// T1 + T5: Completed transactions are pruned after retention TTL, Stop() is
// idempotent, and shift backoff never overflows even at >= 64 failed attempts.
func TestAudit_PruneCompletedStopIdempotentAndBackoffCap(t *testing.T) {
	c := NewCoordinator(20*time.Millisecond, t.TempDir())
	defer c.Stop()
	c.completedRetention = 10 * time.Millisecond

	if _, err := c.Begin("tx-prune", []Participant{&mockParticipant{}}); err != nil {
		t.Fatalf("Begin: %v", err)
	}
	if err := c.Commit(context.Background(), "tx-prune"); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	time.Sleep(25 * time.Millisecond)
	c.recover()

	if _, err := c.GetStatus("tx-prune"); err == nil {
		t.Fatal("expected completed transaction to be pruned after completedRetention")
	}

	// Simulate 65 failed recovery attempts to verify backoff shift does not overflow.
	c.attemptsMu.Lock()
	c.failedAttempts["tx-backoff"] = 65
	c.attemptsMu.Unlock()
	if _, err := c.Begin("tx-backoff", []Participant{&mockParticipant{
		onAbort: func() error { return errors.New("abort error") },
	}}); err != nil {
		t.Fatalf("Begin tx-backoff: %v", err)
	}
	time.Sleep(30 * time.Millisecond)
	c.recover()

	c.attemptsMu.Lock()
	nextRetry := c.nextRetryTime["tx-backoff"]
	c.attemptsMu.Unlock()
	if time.Until(nextRetry) < 200*time.Second {
		t.Fatalf("expected capped ~300s backoff after 66 attempts, got %v", time.Until(nextRetry))
	}

	// Double Stop must be safe.
	c.Stop()
	c.Stop()
}

// T2 + T3: Prepared transactions that exceed timeout are presumed-aborted by
// recover(), and a failed participant Abort keeps the txLog record for retry.
func TestAudit_PreparedTimeoutPresumesAbortAndRetainsFailedAbort(t *testing.T) {
	c := NewCoordinator(30*time.Millisecond, t.TempDir())
	defer c.Stop()

	failAbort := true
	var mu sync.Mutex
	var abortCalls int
	p := &mockParticipant{
		onAbort: func() error {
			mu.Lock()
			defer mu.Unlock()
			abortCalls++
			if failAbort {
				return errors.New("participant unreachable")
			}
			return nil
		},
	}

	if _, err := c.Begin("tx-prep-orphan", []Participant{p}); err != nil {
		t.Fatalf("Begin: %v", err)
	}
	if err := c.Prepare(context.Background(), "tx-prep-orphan"); err != nil {
		t.Fatalf("Prepare: %v", err)
	}

	// Wait past coordinator timeout, then run recover(): first abort fails so
	// transaction must NOT be marked aborted or deleted from txLog yet.
	time.Sleep(50 * time.Millisecond)
	c.recover()
	status, err := c.GetStatus("tx-prep-orphan")
	if err != nil {
		t.Fatalf("GetStatus: %v", err)
	}
	if status == StatusAborted {
		t.Fatal("transaction should not become StatusAborted while participant Abort failed")
	}

	// Allow abort to succeed and clear backoff; next recover() must abort and clean up txLog.
	mu.Lock()
	failAbort = false
	mu.Unlock()
	c.attemptsMu.Lock()
	delete(c.nextRetryTime, "tx-prep-orphan")
	c.attemptsMu.Unlock()

	c.recover()
	status, err = c.GetStatus("tx-prep-orphan")
	if err != nil {
		t.Fatalf("GetStatus after retry: %v", err)
	}
	if status != StatusAborted {
		t.Fatalf("expected StatusAborted after prepared timeout recovery, got %v", status)
	}
	c.txLog.mu.Lock()
	_, stillLogged := c.txLog.records["tx-prep-orphan"]
	c.txLog.mu.Unlock()
	if stillLogged {
		t.Fatal("expected aborted transaction to be removed from txLog")
	}
}
