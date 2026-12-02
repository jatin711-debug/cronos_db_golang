//go:build acceptance

package acceptance

import (
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

// A soak against nodes on other hosts judges early deliveries against how far
// the nodes' clocks were ahead of the driver's. Deliveries early by no more
// than that pass; earlier ones fail, and so does every delivery under another
// time than the event was published with, which no clock explains.
//
// The first multi-host soak (2026-12-01, four RunPod hosts) failed on 162
// deliveries 1 to 3 ms early by the driver's clock, each under its right time:
// the nodes delivered on time by their own clocks.
func TestSoakLedger_EarlyDeliveriesAllowForTheNodesClocks(t *testing.T) {
	l := newSoakLedger(func(time.Time) string { return "steady" })
	st := l.stream("w01", false)
	deliver := func(earlyBy int64, wrongTime bool) {
		t.Helper()
		due := l.epoch + 60_000
		seq := l.sent(st, due)
		l.acked(st, seq, 0, int64(seq))
		scheduled := due
		if wrongTime {
			scheduled = due - 1000
		}
		l.delivered(groupMain, &types.Event{MessageId: l.id(st, seq), ScheduleTs: scheduled}, due-earlyBy)
	}
	deliver(0, false)  // on time
	deliver(-5, false) // late
	deliver(1, false)
	deliver(3, false)
	deliver(3, false)
	deliver(7, false)
	deliver(0, true) // on time by the clock, under a wrong time

	if got := l.earlyCount(); got != 5 {
		t.Fatalf("%d deliveries counted early by this machine's clock, want 5", got)
	}
	if got := l.mostEarly(); got != 7 {
		t.Fatalf("the most early is %d ms, want 7", got)
	}
	for _, tc := range []struct {
		allowed int64
		want    int
	}{
		{allowed: 0, want: 5}, // nodes on this machine: every early delivery fails
		{allowed: 3, want: 2}, // the 7 ms one and the wrong time
		{allowed: 4, want: 2},
		{allowed: 10, want: 1}, // only the wrong time
	} {
		n, shown := l.tooEarly(tc.allowed)
		if n != tc.want || len(shown) != tc.want {
			t.Errorf("allowing %d ms: %d too early, %d shown; want %d: %v", tc.allowed, n, len(shown), tc.want, shown)
		}
	}
}
