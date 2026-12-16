package hedging

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

func TestDo_CancelsDelayedHedgesAfterFastPrimary(t *testing.T) {
	var calls atomic.Int32
	policy := Policy{
		Enabled:   true,
		Delay:     25 * time.Millisecond,
		MaxHedges: 2,
	}

	got, err := Do[string](context.Background(), policy, func(ctx context.Context) (string, error) {
		calls.Add(1)
		return "primary-ok", nil
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got != "primary-ok" {
		t.Fatalf("got %q, want %q", got, "primary-ok")
	}

	// Wait well past policy.Delay to ensure delayed hedges were canceled and never invoke fn.
	time.Sleep(70 * time.Millisecond)
	if n := calls.Load(); n != 1 {
		t.Fatalf("expected strictly 1 fn call after fast primary, got %d", n)
	}
}

func TestDo_NegativeMaxHedgesRunsOnce(t *testing.T) {
	var calls atomic.Int32
	got, err := Do[int](context.Background(), Policy{
		Enabled:   true,
		Delay:     10 * time.Millisecond,
		MaxHedges: -3,
	}, func(ctx context.Context) (int, error) {
		return int(calls.Add(1)), nil
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got != 1 || calls.Load() != 1 {
		t.Fatalf("expected 1 call returning 1, got (%d, calls=%d)", got, calls.Load())
	}
}
