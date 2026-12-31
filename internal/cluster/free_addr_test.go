package cluster

import (
	"fmt"
	"math/rand/v2"
	"net"
	"sync/atomic"
	"testing"
)

// The ports of freeAddr. They are below those that Linux, macOS and Windows give
// to whoever asks for any port, so that no other process gets one of them between
// freeAddr and the start of the node it is for.
const (
	firstTestPort = 20000
	testPortCount = 12000
)

// nextTestPort starts at a random port, for test processes that run at once.
var nextTestPort atomic.Uint32

func init() { nextTestPort.Store(rand.Uint32N(testPortCount)) }

// freeAddr returns a loopback address that nobody listens at, and returns it only
// once. A port of the system's choice can be the one it gave a moment ago: one in
// two hundred clusters of three nodes then had a node with the same address for
// Raft and for gossip, which did not start.
func freeAddr(t *testing.T) string {
	t.Helper()
	var err error
	for range testPortCount {
		addr := fmt.Sprintf("127.0.0.1:%d", firstTestPort+nextTestPort.Add(1)%testPortCount)
		var l net.Listener
		if l, err = net.Listen("tcp", addr); err == nil {
			l.Close()
			return addr
		}
	}
	t.Fatalf("no free port from %d on: %v", firstTestPort, err)
	return ""
}

func TestFreeAddr_IsGivenOutOnce(t *testing.T) {
	seen := make(map[string]bool)
	for range 3000 {
		addr := freeAddr(t)
		if seen[addr] {
			t.Fatalf("%s was given out twice within %d addresses", addr, len(seen)+1)
		}
		seen[addr] = true
	}

	// One that is in use is passed over.
	taken := fmt.Sprintf("127.0.0.1:%d", firstTestPort+(nextTestPort.Load()+1)%testPortCount)
	if l, err := net.Listen("tcp", taken); err == nil { // otherwise another process has it
		defer l.Close()
	}
	if addr := freeAddr(t); addr == taken {
		t.Fatalf("%s was given out, and somebody listens there", addr)
	}
}
