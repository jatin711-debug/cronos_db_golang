package metadata

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/client/internal/connpool"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"github.com/jatin711-debug/cronos_db_golang/pkg/utils"
)

// nextSourceDelay is how long a refresh waits for the node it asked before it
// asks the next one as well. The first good answer is taken, so a node that
// does not answer costs a refresh this much, and only once: the node that did
// answer is asked first the next time.
const nextSourceDelay = 200 * time.Millisecond

var errClosed = errors.New("metadata manager is closed")

// Config controls metadata cache TTL, refresh cadence, and address resolution.
type Config struct {
	// TTL is how long cached metadata is considered fresh.
	TTL time.Duration
	// RefreshInterval is the background refresh period (should be <= TTL).
	RefreshInterval time.Duration
	// RequestTimeout bounds each ListPartitions metadata RPC.
	RequestTimeout time.Duration
	// NodeIDToAddress maps cluster node IDs to gRPC addresses when metadata omits them.
	NodeIDToAddress map[string]string
	// StaticPartitionCount is a fallback partition count when metadata is empty (0 = none).
	StaticPartitionCount int
	// OnRefresh is an optional callback after each refresh attempt.
	OnRefresh func(duration time.Duration, err error)
	// OnTopologyChange is an optional callback invoked after a successful refresh
	// whenever partitions changed leader or discovered addresses were removed.
	OnTopologyChange func(removedAddresses []string, changedPartitions []int32)
}

// refresh is one round of asking the cluster for its metadata. Callers that
// need one at the same time share it.
type refresh struct {
	ctx   context.Context // values of the caller it began for; no deadline
	marks uint64          // MarkStale calls made before it began
	done  chan struct{}   // closed when it is over
	err   error           // set before done is closed
}

// Manager caches partition/leader metadata and refreshes it periodically.
type Manager struct {
	pool *connpool.Pool // connection pool used to fetch metadata
	cfg  Config         // TTL, refresh, and mapping settings

	ctx    context.Context    // ends with Close; every refresh runs under it
	cancel context.CancelFunc // ends ctx
	wg     sync.WaitGroup     // waits for the refresh loop and running refreshes

	refreshMu sync.Mutex // guards running, queued and closed
	running   *refresh   // the refresh in progress, if any
	queued    *refresh   // begins when running ends, for callers that need a later one
	closed    bool       // true after Close; no refresh starts any more

	mu             sync.RWMutex                   // guards partitions, leaderAddrByID, lastUpdated, source
	partitions     map[int32]*types.PartitionInfo // partition ID → last known info
	leaderAddrByID map[string]string              // node ID → dial address
	lastUpdated    time.Time                      // wall time of last successful refresh
	source         string                         // address that answered the last refresh

	// marked counts the calls of MarkStale, and covered is how many of them the
	// metadata answers: those made before the refresh it came from began.
	marked     atomic.Uint64
	covered    atomic.Uint64
	refreshNow chan struct{} // coalesced wake-up signal for MarkStale
}

// NewManager creates a metadata manager.
func NewManager(pool *connpool.Pool, cfg Config) *Manager {
	if cfg.NodeIDToAddress == nil {
		cfg.NodeIDToAddress = map[string]string{}
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Manager{
		pool:           pool,
		cfg:            cfg,
		ctx:            ctx,
		cancel:         cancel,
		partitions:     map[int32]*types.PartitionInfo{},
		leaderAddrByID: cloneStringMap(cfg.NodeIDToAddress),
		refreshNow:     make(chan struct{}, 1),
	}
}

// Start starts background metadata refresh loop.
func (m *Manager) Start(ctx context.Context) {
	m.wg.Add(1)
	utils.GoSafe("metadata-refresh", func() {
		defer m.wg.Done()
		ticker := time.NewTicker(m.cfg.RefreshInterval)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-m.ctx.Done():
				return
			case <-m.refreshNow:
				// Whoever marked the metadata stale has often refreshed it
				// already, and then there is nothing left to do.
				_ = m.EnsureFresh(ctx)
			case <-ticker.C:
				_ = m.await(ctx, m.join(ctx, 0))
			}
		}
	})
}

// Close stops background workers and the refresh in progress.
func (m *Manager) Close() {
	m.refreshMu.Lock()
	m.closed = true
	m.refreshMu.Unlock()
	m.cancel()
	m.wg.Wait()
}

// MarkStale forces next EnsureFresh call to refresh metadata and wakes the
// background refresh loop immediately.
func (m *Manager) MarkStale() {
	m.marked.Add(1)
	select {
	case m.refreshNow <- struct{}{}:
	default:
	}
}

// IsStaleOrExpired reports whether cached metadata has been marked stale or
// exceeded its configured TTL.
func (m *Manager) IsStaleOrExpired() bool {
	if m.covered.Load() < m.marked.Load() {
		return true
	}
	m.mu.RLock()
	expired := m.lastUpdated.IsZero() || time.Since(m.lastUpdated) > m.cfg.TTL
	m.mu.RUnlock()
	return expired
}

// Refresh fetches metadata from the cluster nodes, in a refresh that begins
// after the call: one already in progress may have asked before whatever the
// caller wants to see happened. Callers that wait at the same time share the
// next one. ctx bounds only the wait.
func (m *Manager) Refresh(ctx context.Context) error {
	return m.await(ctx, m.join(ctx, math.MaxUint64))
}

// EnsureFresh refreshes metadata if stale or TTL-expired. A refresh in progress
// that began after the metadata was last marked stale will do.
func (m *Manager) EnsureFresh(ctx context.Context) error {
	if !m.IsStaleOrExpired() {
		return nil
	}
	return m.await(ctx, m.join(ctx, m.marked.Load()))
}

// join returns the refresh to wait for: the one in progress when it answers
// the first marks calls of MarkStale, and otherwise the one after it.
func (m *Manager) join(ctx context.Context, marks uint64) *refresh {
	m.refreshMu.Lock()
	defer m.refreshMu.Unlock()
	if m.running != nil && m.running.marks >= marks {
		return m.running
	}
	if m.queued != nil {
		return m.queued
	}
	r := &refresh{ctx: context.WithoutCancel(ctx), done: make(chan struct{})}
	if m.closed {
		r.err = errClosed
		close(r.done)
		return r
	}
	if m.running != nil {
		m.queued = r
		return r
	}
	r.marks = m.marked.Load()
	m.running = r
	m.wg.Add(1)
	utils.GoSafe("metadata-refresh-round", func() {
		defer m.wg.Done()
		for r := r; r != nil; {
			r = m.run(r)
		}
	})
	return r
}

func (m *Manager) await(ctx context.Context, r *refresh) error {
	select {
	case <-r.done:
		return r.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// run carries out a refresh, lets those who wait for it go on, and returns the
// one to carry out next, if any.
func (m *Manager) run(r *refresh) (next *refresh) {
	defer func() {
		if v := recover(); v != nil {
			// A hook of the application panicked. Nobody may be left waiting.
			r.err = fmt.Errorf("metadata refresh panic: %v", v)
		}
		m.refreshMu.Lock()
		next = m.queued
		if next != nil {
			next.marks = m.marked.Load()
		}
		m.running, m.queued = next, nil
		m.refreshMu.Unlock()
		close(r.done)
	}()

	ctx, cancel := context.WithCancel(r.ctx)
	defer cancel()
	defer context.AfterFunc(m.ctx, cancel)()

	start := time.Now()
	r.err = m.fetch(ctx, r.marks)
	if m.cfg.OnRefresh != nil {
		m.cfg.OnRefresh(time.Since(start), r.err)
	}
	return nil
}

// fetch asks the nodes for the metadata, one after the other but without
// waiting long for any of them, and applies the first answer.
func (m *Manager) fetch(ctx context.Context, marks uint64) error {
	addresses := m.sources()
	if len(addresses) == 0 {
		return fmt.Errorf("no cluster addresses available")
	}

	type answer struct {
		addr string
		resp *types.ListPartitionsResponse
		err  error
	}
	// The answers that come after the first are not waited for.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	answers := make(chan answer, len(addresses))
	asked, answered := 0, 0
	askNext := func() {
		addr := addresses[asked]
		asked++
		m.wg.Add(1)
		utils.GoSafe("metadata-request", func() {
			defer m.wg.Done()
			resp, err := m.ask(ctx, addr)
			answers <- answer{addr: addr, resp: resp, err: err}
		})
	}

	askNext()
	timer := time.NewTimer(nextSourceDelay)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
		case a := <-answers:
			if a.err == nil {
				m.apply(a.addr, a.resp, marks)
				return nil
			}
			answered++
			if answered == len(addresses) {
				return a.err
			}
		}
		if asked < len(addresses) {
			askNext()
			timer.Reset(nextSourceDelay)
		}
	}
}

// sources lists the nodes to ask for metadata: the one that answered last
// first, then the others.
func (m *Manager) sources() []string {
	addresses := m.CandidateAddresses(-1)
	m.mu.RLock()
	source := m.source
	m.mu.RUnlock()
	for i, addr := range addresses {
		if addr == source {
			copy(addresses[1:i+1], addresses[:i])
			addresses[0] = source
			break
		}
	}
	return addresses
}

// ask fetches the metadata from one node, which it connects to if need be.
func (m *Manager) ask(ctx context.Context, addr string) (*types.ListPartitionsResponse, error) {
	client, err := m.pool.PartitionClient(addr)
	if errors.Is(err, connpool.ErrNodeNotFound) {
		if err := m.pool.AddNode(ctx, addr); err != nil {
			return nil, err
		}
		client, err = m.pool.PartitionClient(addr)
	}
	if err != nil {
		return nil, err
	}
	reqCtx, cancel := context.WithTimeout(ctx, m.cfg.RequestTimeout)
	defer cancel()
	return client.ListPartitions(reqCtx, &types.ListPartitionsRequest{})
}

// apply makes a node's answer the current metadata. marks is how many calls of
// MarkStale came before the refresh that asked for it.
func (m *Manager) apply(source string, resp *types.ListPartitionsResponse, marks uint64) {
	partitions := make(map[int32]*types.PartitionInfo, len(resp.GetPartitions()))
	leaderAddrByID := cloneStringMap(m.cfg.NodeIDToAddress)
	// Keep discovered endpoints when refreshing through an older server
	// during a rolling upgrade. Explicit client mappings take precedence
	// (for example, when clients connect through a proxy).
	m.mu.RLock()
	if resp.GetDiscoveryVersion() == 0 {
		for id, address := range m.leaderAddrByID {
			if _, configured := leaderAddrByID[id]; !configured {
				leaderAddrByID[id] = address
			}
		}
	}
	m.mu.RUnlock()
	for id, address := range resp.GetNodeAddresses() {
		if _, configured := m.cfg.NodeIDToAddress[id]; !configured && id != "" && validPublicAddress(address) {
			leaderAddrByID[id] = address
		}
	}
	for _, info := range resp.GetPartitions() {
		cloned := clonePartitionInfo(info)
		partitions[cloned.GetPartitionId()] = cloned
		leaderID := strings.TrimSpace(cloned.GetLeaderId())
		if leaderID == "" {
			continue
		}
		if _, ok := leaderAddrByID[leaderID]; ok {
			continue
		}
		if strings.ContainsRune(leaderID, ':') {
			leaderAddrByID[leaderID] = leaderID
		}
	}

	m.mu.Lock()
	oldAddresses := m.leaderAddrByID
	oldPartitions := m.partitions
	m.partitions = partitions
	m.leaderAddrByID = leaderAddrByID
	m.lastUpdated = time.Now()
	m.source = source
	m.mu.Unlock()

	var changedPartitions []int32
	for pid, info := range partitions {
		prev := oldPartitions[pid]
		if prev == nil || prev.GetLeaderId() != info.GetLeaderId() {
			changedPartitions = append(changedPartitions, pid)
		}
	}
	var removedAddresses []string
	if resp.GetDiscoveryVersion() > 0 {
		keep := make(map[string]bool, len(leaderAddrByID))
		for _, address := range leaderAddrByID {
			keep[address] = true
		}
		for _, address := range oldAddresses {
			if !keep[address] && !m.pool.IsBootstrap(address) {
				m.pool.RemoveNode(address)
				removedAddresses = append(removedAddresses, address)
			}
		}
	}
	if m.cfg.OnTopologyChange != nil && (len(removedAddresses) > 0 || len(changedPartitions) > 0) {
		m.cfg.OnTopologyChange(removedAddresses, changedPartitions)
	}
	m.covered.Store(marks)
}

// Partitions returns a sorted snapshot of known partition metadata.
func (m *Manager) Partitions() []*types.PartitionInfo {
	m.mu.RLock()
	defer m.mu.RUnlock()

	out := make([]*types.PartitionInfo, 0, len(m.partitions))
	for _, info := range m.partitions {
		out = append(out, clonePartitionInfo(info))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].GetPartitionId() < out[j].GetPartitionId() })
	return out
}

// GetPartitionInfo returns partition metadata.
func (m *Manager) GetPartitionInfo(partitionID int32) (*types.PartitionInfo, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	info, exists := m.partitions[partitionID]
	if !exists {
		return nil, false
	}
	return clonePartitionInfo(info), true
}

// PartitionCount returns metadata partition count (or static fallback).
func (m *Manager) PartitionCount() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if len(m.partitions) > 0 {
		return len(m.partitions)
	}
	return m.cfg.StaticPartitionCount
}

// ResolveLeaderAddress resolves leader_id -> node address if known.
func (m *Manager) ResolveLeaderAddress(partitionID int32) (string, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	info, exists := m.partitions[partitionID]
	if !exists {
		return "", false
	}
	addr, ok := m.leaderAddrByID[info.GetLeaderId()]
	return addr, ok
}

// CandidateAddresses returns a leader-first candidate list for a partition:
// the leader, the connected nodes, the bootstrap nodes still being connected
// to, and the nodes the cluster named that have not been needed yet.
func (m *Manager) CandidateAddresses(partitionID int32) []string {
	seen := map[string]struct{}{}
	out := make([]string, 0)

	if addr, ok := m.ResolveLeaderAddress(partitionID); ok && addr != "" {
		out = append(out, addr)
		seen[addr] = struct{}{}
	}

	for _, addr := range append(m.pool.Addresses(), m.pool.Connecting()...) {
		if _, exists := seen[addr]; exists {
			continue
		}
		seen[addr] = struct{}{}
		out = append(out, addr)
	}
	// Also retain metadata sources which have not served traffic yet. This
	// lets a client refresh after every original bootstrap node has left.
	m.mu.RLock()
	discovered := make([]string, 0, len(m.leaderAddrByID))
	for _, addr := range m.leaderAddrByID {
		discovered = append(discovered, addr)
	}
	m.mu.RUnlock()
	sort.Strings(discovered)
	for _, addr := range discovered {
		if _, exists := seen[addr]; !exists && addr != "" {
			seen[addr] = struct{}{}
			out = append(out, addr)
		}
	}

	return out
}

func validPublicAddress(address string) bool {
	host, port, err := net.SplitHostPort(address)
	if err != nil || host == "" {
		return false
	}
	n, err := strconv.Atoi(port)
	if err != nil || n < 1 || n > 65535 {
		return false
	}
	ip := net.ParseIP(host)
	return ip == nil || !ip.IsUnspecified()
}

func cloneStringMap(in map[string]string) map[string]string {
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func clonePartitionInfo(info *types.PartitionInfo) *types.PartitionInfo {
	if info == nil {
		return &types.PartitionInfo{}
	}
	return &types.PartitionInfo{
		PartitionId:    info.GetPartitionId(),
		Topic:          info.GetTopic(),
		LeaderId:       info.GetLeaderId(),
		ReplicaIds:     append([]string(nil), info.GetReplicaIds()...),
		HighWatermark:  info.GetHighWatermark(),
		LastOffset:     info.GetLastOffset(),
		SegmentCount:   info.GetSegmentCount(),
		DiskUsageBytes: info.GetDiskUsageBytes(),
	}
}
