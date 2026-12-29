package config

import (
	"flag"
	"os"
	"testing"
	"time"
)

// The variable used to be read by the reload only, which nothing acts on.
func TestStatsIntervalIsReadAtTheStart(t *testing.T) {
	load := func(t *testing.T, value string) (time.Duration, error) {
		oldArgs, oldFlags := os.Args, flag.CommandLine
		t.Cleanup(func() { os.Args, flag.CommandLine = oldArgs, oldFlags })
		os.Args = []string{"test", "-dev", "-node-id=test-node"}
		flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ContinueOnError)
		t.Setenv("CRONOS_STATS_PRINT_INTERVAL_MS", value)
		cfg, err := LoadConfig()
		if err != nil {
			return 0, err
		}
		return cfg.StatsPrintInterval, nil
	}
	for value, want := range map[string]time.Duration{"": DefaultStatsPrintInterval, "1500": 1500 * time.Millisecond} {
		if got, err := load(t, value); err != nil || got != want {
			t.Errorf("interval for %q = %v (%v), want %v", value, got, err, want)
		}
	}
	for _, value := range []string{"30s", "0", "-5"} {
		if _, err := load(t, value); err == nil {
			t.Errorf("%q was accepted as a number of milliseconds", value)
		}
	}
}

// A reload reads the variable a second time, and has to read it the same way.
func TestReloadReadsTheAckTimeoutAsTheStartDoes(t *testing.T) {
	os.Args = []string{"test", "-dev", "-node-id=test-node"}
	flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ContinueOnError)
	cfg, err := LoadConfig()
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("CRONOS_ACK_TIMEOUT", "45s")
	if !NewReloadableConfig(cfg).Reload() || cfg.DefaultAckTimeout != 45*time.Second {
		t.Errorf("ack timeout after a reload = %v, want 45s", cfg.DefaultAckTimeout)
	}
}
