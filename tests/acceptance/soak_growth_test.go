//go:build acceptance

package acceptance

import (
	"testing"
	"time"
)

// The five-hour soak of 2026-12-30 failed on a node whose memory rose for two
// hours, while its caches filled, and did not change for the next three.
func TestSoakGrowth_TellsALeakFromCachesThatFill(t *testing.T) {
	start := time.Now()
	run := func(length time.Duration, mib func(hours float64) float64) (slope float64, span time.Duration) {
		var samples []nodeSample
		for at := time.Duration(0); at <= length; at += time.Minute {
			samples = append(samples, nodeSample{at: start.Add(at), processStart: float64(start.Unix()), rss: mib(at.Hours()), resident: true})
		}
		return growth(samples, func(sm nodeSample) float64 { return sm.rss })
	}
	filling := func(hours float64) float64 { return 150 + 75*min(hours, 2) }
	if slope, span := run(290*time.Minute, filling); slope > 1 || slope < -1 || span < 2*time.Hour {
		t.Errorf("caches that fill for two hours: %.1f MiB an hour over %s, want none over 2h25m", slope, span)
	}
	leaking := func(hours float64) float64 { return filling(hours) + 20*hours }
	if slope, _ := run(290*time.Minute, leaking); slope < 19 || slope > 21 {
		t.Errorf("a leak of 20 MiB an hour is seen as %.1f", slope)
	}
	if _, span := run(100*time.Minute, leaking); span != 0 {
		t.Errorf("a lifetime of 100 minutes is judged by %s", span)
	}
}
