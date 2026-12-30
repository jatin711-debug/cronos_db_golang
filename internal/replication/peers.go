package replication

import (
	"context"
	"sync"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"

	"google.golang.org/grpc"
)

const (
	// peerConnUnused is how long a connection is kept that nothing is asked
	// over: the node is gone, or found at another address.
	peerConnUnused = time.Minute
	// peerConnMaxAge is how long one is used at most, so that certificates
	// that were replaced come into use here as well.
	peerConnMaxAge = 10 * time.Minute
)

// Peers asks other nodes where their replicas stand, over one connection to
// each node that is kept between questions.
//
// The Raft leader asks for the position of every replica of every partition,
// every few seconds. Each question used to have a connection of its own, with
// the TLS handshake that goes with it: hundreds at once in a cluster with a
// few hundred partitions, on both ends.
type Peers struct {
	mu     sync.Mutex
	conns  map[string]*peerConn
	closed bool
}

type peerConn struct {
	conn   *grpc.ClientConn
	opened time.Time
	used   time.Time // when it was last taken; guarded by Peers.mu, as the rest
	users  int
	last   bool // close it once nobody uses it
}

// NewPeers returns a Peers without connections.
func NewPeers() *Peers {
	return &Peers{conns: make(map[string]*peerConn)}
}

// Position asks the replica at addr where its log for a partition ends.
//
// With fenceEpoch above zero the replica first stops accepting leaders of an
// older epoch (see partition.PartitionManager.FenceLocalReplica).
func (p *Peers) Position(ctx context.Context, addr string, partitionID int32, fenceEpoch int64, tlsConfig *MTLSConfig) (*types.ReplicationPositionResponse, error) {
	return askPeer(p, addr, tlsConfig, func(client types.ReplicationServiceClient) (*types.ReplicationPositionResponse, error) {
		return client.Position(ctx, &types.ReplicationPositionRequest{PartitionId: partitionID, FenceEpoch: fenceEpoch})
	})
}

// LeaderReport asks the node at addr for the in-sync replicas and the offsets
// of every partition it leads.
func (p *Peers) LeaderReport(ctx context.Context, addr string, tlsConfig *MTLSConfig) (*types.ReplicationLeaderReportResponse, error) {
	return askPeer(p, addr, tlsConfig, func(client types.ReplicationServiceClient) (*types.ReplicationLeaderReportResponse, error) {
		return client.LeaderReport(ctx, &types.ReplicationLeaderReportRequest{})
	})
}

// MessageIDs asks the node at addr for the message IDs that it has recorded for
// entries of a partition which are not in the log any more, and calls take with
// each part of the answer. It returns nil once all have been taken.
func (p *Peers) MessageIDs(ctx context.Context, addr string, req *types.ReplicationMessageIDsRequest, tlsConfig *MTLSConfig, take func(*types.ReplicationMessageIDs) error) error {
	_, err := askPeer(p, addr, tlsConfig, func(client types.ReplicationServiceClient) (struct{}, error) {
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		stream, err := client.MessageIDs(ctx, req)
		for err == nil {
			var part *types.ReplicationMessageIDs
			if part, err = stream.Recv(); err != nil {
				break
			}
			if err = take(part); err == nil && part.GetDone() {
				return struct{}{}, nil
			}
		}
		return struct{}{}, err
	})
	return err
}

func askPeer[T any](p *Peers, addr string, tlsConfig *MTLSConfig, ask func(types.ReplicationServiceClient) (T, error)) (T, error) {
	pc, err := p.take(addr, tlsConfig)
	if err != nil {
		var none T
		return none, err
	}
	resp, err := ask(types.NewReplicationServiceClient(pc.conn))
	// After any failure the next question gets a new connection. One that has
	// gone silent takes writes long after the network has returned, and gRPC
	// waits longer and longer before it connects again by itself, which would
	// hold up an election that asks a node that has just come back.
	p.release(addr, pc, err != nil)
	return resp, err
}

// take returns the connection to addr for one question, opening it if there is
// none. Give it back with release.
func (p *Peers) take(addr string, tlsConfig *MTLSConfig) (*peerConn, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	for other, pc := range p.conns {
		if now.Sub(pc.opened) > peerConnMaxAge || (pc.users == 0 && now.Sub(pc.used) > peerConnUnused) {
			p.dropLocked(other, pc)
		}
	}
	pc := p.conns[addr]
	if pc == nil {
		conn, err := dialReplica(addr, tlsConfig) // does not wait for the node
		if err != nil {
			return nil, err
		}
		pc = &peerConn{conn: conn, opened: now, last: p.closed}
		if !p.closed {
			p.conns[addr] = pc
		}
	}
	pc.users++
	pc.used = now
	return pc, nil
}

func (p *Peers) release(addr string, pc *peerConn, failed bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	pc.users--
	if failed && !pc.last {
		p.dropLocked(addr, pc)
	} else if pc.last && pc.users == 0 {
		_ = pc.conn.Close()
	}
}

// dropLocked stops using a connection for new questions and closes it once
// those that are under way are answered.
func (p *Peers) dropLocked(addr string, pc *peerConn) {
	if p.conns[addr] == pc {
		delete(p.conns, addr)
	}
	pc.last = true
	if pc.users == 0 {
		_ = pc.conn.Close()
	}
}

// Close closes the connections. A question asked after it has a connection of
// its own.
func (p *Peers) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.closed = true
	for addr, pc := range p.conns {
		p.dropLocked(addr, pc)
	}
}
