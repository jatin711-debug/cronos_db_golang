package hedging

import (
	"context"
	"sync"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/utils"
)

// Policy controls request hedging behavior (parallel speculative retries).
type Policy struct {
	// Enabled turns hedging on; when false Do just runs fn once.
	Enabled bool
	// Delay is how long to wait before launching each hedge request.
	Delay time.Duration
	// MaxHedges is the max additional requests beyond the primary (1 = one hedge).
	MaxHedges int
}

// DefaultPolicy returns safe defaults (disabled).
func DefaultPolicy() Policy {
	return Policy{
		Enabled:   false,
		Delay:     15 * time.Millisecond, // Hedge if original takes > p50
		MaxHedges: 1,
	}
}

// Do executes fn with hedging. Returns the first successful result.
// Any remaining in-flight or delayed hedges are canceled as soon as a winner
// returns or ctx is canceled.
func Do[T any](ctx context.Context, policy Policy, fn func(context.Context) (T, error)) (T, error) {
	if !policy.Enabled || policy.MaxHedges <= 0 {
		return fn(ctx)
	}

	// Fast path: no hedging if context already has deadline <= delay.
	if deadline, ok := ctx.Deadline(); ok {
		if time.Until(deadline) <= policy.Delay {
			return fn(ctx)
		}
	}

	type result struct {
		val T
		err error
	}

	hedgeCtx, hedgeCancel := context.WithCancel(ctx)
	defer hedgeCancel()

	results := make(chan result, policy.MaxHedges+1)
	var wg sync.WaitGroup

	launch := func(delay time.Duration) {
		wg.Add(1)
		utils.GoSafe("hedge-request", func() {
			defer wg.Done()
			if delay > 0 {
				timer := time.NewTimer(delay)
				select {
				case <-timer.C:
				case <-hedgeCtx.Done():
					timer.Stop()
					return
				}
			}
			if hedgeCtx.Err() != nil {
				return
			}
			val, err := fn(hedgeCtx)
			select {
			case results <- result{val: val, err: err}:
			default:
			}
		})
	}

	launch(0)
	for i := 0; i < policy.MaxHedges; i++ {
		launch(policy.Delay)
	}

	// Close results once every attempt has finished so the range below terminates
	// even if some hedges returned early on hedgeCtx cancellation.
	utils.GoSafe("hedge-wait-group", func() {
		wg.Wait()
		close(results)
	})

	// Return the first SUCCESSFUL result; if none succeed, res holds the last error.
	var res result
	var got bool
	for r := range results {
		res = r
		got = true
		if r.err == nil {
			break // first success wins
		}
	}
	if !got {
		if err := ctx.Err(); err != nil {
			var zero T
			return zero, err
		}
		val, err := fn(ctx)
		res = result{val: val, err: err}
	}

	// Cancel all remaining in-flight and delayed hedges before returning.
	hedgeCancel()

	// Drain any buffered results so producing goroutines never block.
	utils.GoSafe("hedge-drain-results", func() {
		for range results {
		}
	})

	return res.val, res.err
}
