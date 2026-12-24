package client

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"
)

// silentAddress returns an address that takes connections and never says
// anything, as a frozen process does.
func silentAddress(t *testing.T) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = lis.Close() })
	return lis.Addr().String()
}

// refusingAddress returns an address at which nothing listens.
func refusingAddress(t *testing.T) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := lis.Addr().String()
	_ = lis.Close()
	return addr
}

// within fails the test when fn has not returned after a time that is far
// longer than it needs and shorter than the timeout it must not wait for.
func within(t *testing.T, limit time.Duration, what string, fn func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()
	select {
	case <-done:
	case <-time.After(limit):
		t.Fatalf("%s did not return within %v", what, limit)
	}
}

// One bootstrap node that answers is enough to dial the cluster, wherever it
// is in the list and in whichever way the others are down. Closing the client
// ends the attempts to reach them.
func TestDial_OneLiveBootstrapNodeIsEnough(t *testing.T) {
	live := startTestEventServer(t, &auditFuncEventServer{}, &testPartitionServer{})
	silent, refusing := silentAddress(t), refusingAddress(t)
	for _, test := range []struct {
		name  string
		nodes []string
	}{
		{"silent node first", []string{silent, live}},
		{"silent node last", []string{live, silent}},
		{"refusing node first", []string{refusing, live}},
		{"refusing node last", []string{live, refusing}},
	} {
		t.Run(test.name, func(t *testing.T) {
			cfg := DefaultConfig(test.nodes...)
			cfg.DialTimeout = time.Minute
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			cl, err := Dial(ctx, cfg)
			if err != nil {
				t.Fatalf("dial with one live node: %v", err)
			}
			within(t, 10*time.Second, "Close", func() { _ = cl.Close() })
		})
	}
}

func TestDial_FailsWhenNoNodeAnswers(t *testing.T) {
	cfg := DefaultConfig(silentAddress(t), refusingAddress(t))
	cfg.DialTimeout = 100 * time.Millisecond
	_, err := Dial(context.Background(), cfg)
	var typed *Error
	if !errors.As(err, &typed) || typed.Kind != ErrorKindTransport || typed.Op != "client.pool_init" {
		t.Fatalf("got %v, want a transport error from connecting", err)
	}
}
