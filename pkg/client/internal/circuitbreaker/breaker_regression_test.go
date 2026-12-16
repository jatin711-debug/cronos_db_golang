package circuitbreaker

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestBreaker_HalfOpenLimitsConcurrentProbes(t *testing.T) {
	cb := New(Config{
		FailureThreshold: 1,
		SuccessThreshold: 1,
		Timeout:          20 * time.Millisecond,
	})
	cb.RecordFailure()
	if cb.Allow() {
		t.Fatal("expected Allow() == false immediately after threshold failures")
	}

	time.Sleep(35 * time.Millisecond)

	const goroutines = 24
	var allowed atomic.Int32
	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(goroutines)
	for i := 0; i < goroutines; i++ {
		go func() {
			defer wg.Done()
			<-start
			if cb.Allow() {
				allowed.Add(1)
			}
		}()
	}
	close(start)
	wg.Wait()

	if n := allowed.Load(); n != 1 {
		t.Fatalf("expected strictly 1 concurrent half-open probe with SuccessThreshold=1, got %d", n)
	}

	cb.RecordSuccess()
	cb.mu.Lock()
	st := cb.state
	cb.mu.Unlock()
	if st != StateClosed {
		t.Fatalf("expected StateClosed after probe success, got %v", st)
	}
	if !cb.Allow() {
		t.Fatal("expected Allow() == true after closing")
	}
}

func TestBreaker_ReleaseProbePreventsHalfOpenWedge(t *testing.T) {
	cb := New(Config{
		FailureThreshold: 1,
		SuccessThreshold: 1,
		Timeout:          20 * time.Millisecond,
	})
	cb.RecordFailure()
	time.Sleep(35 * time.Millisecond)

	if !cb.Allow() {
		t.Fatal("expected first half-open probe to be allowed")
	}
	if cb.Allow() {
		t.Fatal("expected second concurrent half-open probe to be rejected while first is in flight")
	}

	// Releasing a canceled/neutral probe must free the half-open slot so
	// future requests are not permanently locked out.
	cb.ReleaseProbe()
	if !cb.Allow() {
		t.Fatal("expected half-open probe to be allowed after ReleaseProbe()")
	}
	cb.RecordSuccess()
	if cb.CurrentState() != StateClosed {
		t.Fatalf("expected StateClosed after probe success, got %v", cb.CurrentState())
	}
}
