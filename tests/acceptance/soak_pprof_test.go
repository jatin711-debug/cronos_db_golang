//go:build acceptance

package acceptance

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

const pprofSpikeCooldown = 10 * time.Minute

// soakProfiler saves heap, allocs, and goroutine profiles from nodes serving
// /debug/pprof on a fixed interval and whenever a node's RSS crosses rssAlert.
type soakProfiler struct {
	t        *testing.T
	dir      string
	addrs    map[string]string
	every    time.Duration
	rssAlert float64
	client   *http.Client

	mu           sync.Mutex
	lastPeriodic map[string]time.Time
	lastSpike    map[string]time.Time
}

func newSoakProfiler(t *testing.T, dir string, addrs map[string]string, every time.Duration, rssAlert float64) *soakProfiler {
	t.Helper()
	_ = os.MkdirAll(dir, 0o755)
	return &soakProfiler{
		t:            t,
		dir:          dir,
		addrs:        addrs,
		every:        every,
		rssAlert:     rssAlert,
		client:       &http.Client{Timeout: 15 * time.Second},
		lastPeriodic: make(map[string]time.Time, len(addrs)),
		lastSpike:    make(map[string]time.Time, len(addrs)),
	}
}

func (p *soakProfiler) maybeCapture(nodeID string, now time.Time, elapsedSec float64, rssBytes float64) {
	addr := p.addrs[nodeID]
	if addr == "" {
		return
	}
	reason := ""
	p.mu.Lock()
	if p.rssAlert > 0 && rssBytes >= p.rssAlert && now.Sub(p.lastSpike[nodeID]) >= pprofSpikeCooldown {
		reason = "rss-high"
		p.lastSpike[nodeID] = now
	} else if p.every > 0 && now.Sub(p.lastPeriodic[nodeID]) >= p.every {
		reason = "periodic"
		p.lastPeriodic[nodeID] = now
	}
	p.mu.Unlock()
	if reason == "" {
		return
	}
	p.capture(nodeID, addr, reason, elapsedSec)
}

func (p *soakProfiler) capture(nodeID, addr, reason string, elapsedSec float64) {
	base := addr
	if !strings.HasPrefix(base, "http://") && !strings.HasPrefix(base, "https://") {
		base = "http://" + base
	}
	base = strings.TrimRight(base, "/")
	prefix := fmt.Sprintf("%06ds-%s-%s", int64(elapsedSec), nodeID, reason)
	for _, spec := range []struct {
		endpoint string
		suffix   string
	}{
		{"/debug/pprof/heap", "heap.pb.gz"},
		{"/debug/pprof/allocs", "allocs.pb.gz"},
		{"/debug/pprof/goroutine?debug=1", "goroutine.txt"},
	} {
		resp, err := p.client.Get(base + spec.endpoint)
		if err != nil {
			continue
		}
		body, readErr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if readErr != nil || resp.StatusCode != http.StatusOK {
			continue
		}
		_ = os.WriteFile(filepath.Join(p.dir, prefix+"-"+spec.suffix), body, 0o644)
	}
}

func TestSoakProfiler_CapturesPeriodicAndRSSSpikeProfiles(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = fmt.Fprintf(w, "profile:%s", r.URL.RequestURI())
	}))
	defer srv.Close()

	dir := t.TempDir()
	p := newSoakProfiler(t, dir, map[string]string{"node1": srv.URL}, 30*time.Minute, 100<<20)
	t0 := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)

	// First call triggers periodic capture.
	p.maybeCapture("node1", t0, 60, 50<<20)
	for _, suffix := range []string{"heap.pb.gz", "allocs.pb.gz", "goroutine.txt"} {
		path := filepath.Join(dir, "000060s-node1-periodic-"+suffix)
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("missing periodic profile %s: %v", path, err)
		}
	}

	// Second call 5m later below threshold captures nothing.
	p.maybeCapture("node1", t0.Add(5*time.Minute), 360, 80<<20)
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 3 {
		t.Fatalf("expected 3 files before threshold, got %d (err=%v)", len(entries), err)
	}

	// Crossing RSS alert triggers immediate rss-high capture.
	p.maybeCapture("node1", t0.Add(6*time.Minute), 420, 120<<20)
	for _, suffix := range []string{"heap.pb.gz", "allocs.pb.gz", "goroutine.txt"} {
		path := filepath.Join(dir, "000420s-node1-rss-high-"+suffix)
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("missing rss-high profile %s: %v", path, err)
		}
	}

	// Cooldown prevents spamming on consecutive samples above threshold.
	p.maybeCapture("node1", t0.Add(7*time.Minute), 480, 130<<20)
	entries, err = os.ReadDir(dir)
	if err != nil || len(entries) != 6 {
		t.Fatalf("expected 6 files during spike cooldown, got %d (err=%v)", len(entries), err)
	}
}
