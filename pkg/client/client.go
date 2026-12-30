package client

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/client/internal/circuitbreaker"
	"github.com/jatin711-debug/cronos_db_golang/pkg/client/internal/connpool"
	"github.com/jatin711-debug/cronos_db_golang/pkg/client/internal/metadata"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"github.com/jatin711-debug/cronos_db_golang/pkg/utils"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
)

// bootstrapSettleTime is how long Dial goes on waiting for the other bootstrap
// nodes once the client can be used.
const bootstrapSettleTime = 250 * time.Millisecond

// Client is the CronosDB SDK entry point for metadata-aware routing and transport.
// Create one with Dial, then derive Producer/Consumer instances or call Replay.
type Client struct {
	cfg        Config                  // resolved runtime settings
	pool       *connpool.Pool          // per-node gRPC connection pool
	metadata   *metadata.Manager       // partition/leader metadata cache
	breakerMgr *circuitbreaker.Manager // optional per-address circuit breakers

	// served holds, per partition, the address that last served a request for
	// it. Partition metadata names the leader by node ID, which the client can
	// turn into an address only with Config.NodeIDToAddress; without that, the
	// address that just worked is the best lead to where the leader is.
	servedMu sync.RWMutex
	served   map[int32]string
	// declined holds when a node last said that it does not lead a partition.
	// Hedged publishes do not ask it again for declineMemory.
	declined      map[partitionNode]time.Time
	declineMemory time.Duration

	bgCancel  context.CancelFunc // stops background metadata refresh
	closeOnce sync.Once          // ensures Close is idempotent
}

// partitionNode is a partition together with the address of a node.
type partitionNode struct {
	partitionID int32
	addr        string
}

// declineMemory is for how long a node that said it does not lead a partition
// is taken at its word. If it is elected in the meantime, a hedged publish
// reaches it at most this much later.
const declineMemory = time.Second

// Dial creates a client: it connects to all bootstrap addresses at once and
// loads the partition metadata from the first node that answers. One node that
// answers is enough. The client goes on connecting to the others in the
// background, so a node that is down when Dial is called is used once it is
// back; Close stops that. Dial fails when no node could be connected to within
// DialTimeout, when none of those connected gave the metadata, or when ctx ends
// first.
func Dial(ctx context.Context, cfg Config) (*Client, error) {
	cfg = cfg.withDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, wrapError("client.dial", ErrorKindValidation, err)
	}

	dialOpts, err := buildDialOptions(cfg)
	if err != nil {
		return nil, wrapError("client.dial_options", ErrorKindValidation, err)
	}

	pool, err := connpool.New(ctx, cfg.BootstrapAddresses, connpool.Config{
		ConnectionsPerNode: cfg.ConnectionsPerNode,
		DialTimeout:        cfg.DialTimeout,
		// Expanding a DNS hostname to raw IP addresses breaks TLS SAN
		// verification unless the caller explicitly pinned ServerName.
		ResolveDNS:  cfg.ResolveDNS && (cfg.Security.Insecure || cfg.Security.ServerName != ""),
		DialOptions: dialOpts,
	})
	if err != nil {
		return nil, wrapError("client.pool_init", ErrorKindTransport, err)
	}

	c := &Client{
		cfg:        cfg,
		pool:       pool,
		breakerMgr: circuitbreaker.NewManager(cfg.CircuitBreaker),
		served:     make(map[int32]string),

		declined:      make(map[partitionNode]time.Time),
		declineMemory: declineMemory,
	}

	metaManager := metadata.NewManager(pool, metadata.Config{
		TTL:                  cfg.Metadata.TTL,
		RefreshInterval:      cfg.Metadata.RefreshInterval,
		RequestTimeout:       cfg.RequestTimeout,
		NodeIDToAddress:      cfg.NodeIDToAddress,
		StaticPartitionCount: cfg.PartitionCount,
		OnRefresh:            cfg.Hooks.OnMetadataRefresh,
		OnTopologyChange:     c.handleTopologyChange,
	})

	if err := metaManager.Refresh(ctx); err != nil {
		metaManager.Close()
		_ = pool.Close()
		return nil, wrapError("client.metadata_init", ErrorKindMetadataStale, err)
	}
	// The first requests may need any of the nodes, and those that are up
	// connect as fast as the first one did. One that is not up is not waited
	// for.
	pool.AwaitBootstrap(ctx, bootstrapSettleTime)

	bgCtx, cancel := context.WithCancel(context.Background())
	metaManager.Start(bgCtx)

	c.metadata = metaManager
	c.bgCancel = cancel
	return c, nil
}

// Close shuts down background workers and all pooled connections.
func (c *Client) Close() error {
	var closeErr error
	c.closeOnce.Do(func() {
		if c.bgCancel != nil {
			c.bgCancel()
		}
		if c.metadata != nil {
			c.metadata.Close()
		}
		if c.pool != nil {
			closeErr = c.pool.Close()
		}
	})
	return closeErr
}

// ForceMetadataRefresh triggers an immediate metadata refresh.
func (c *Client) ForceMetadataRefresh(ctx context.Context) error {
	return c.metadata.Refresh(ctx)
}

// MarkMetadataStale marks metadata stale so background refresh prioritizes reload.
func (c *Client) MarkMetadataStale() {
	c.metadata.MarkStale()
}

// PartitionForKey returns the partition ID using server-compatible hashing.
func (c *Client) PartitionForKey(key string) (int32, error) {
	partitions := c.metadata.PartitionCount()
	if partitions <= 0 {
		partitions = c.cfg.PartitionCount
	}
	if partitions <= 0 {
		return 0, wrapError("client.partition_for_key", ErrorKindMetadataStale, fmt.Errorf("partition count unavailable"))
	}
	return utils.HashToPartitionID(key, partitions), nil
}

// RouteForPartition returns routing candidates for a partition. When the cached
// metadata is out of date it refreshes it first, for at most RequestTimeout.
// Use RouteForPartitionContext to bound the call yourself.
func (c *Client) RouteForPartition(partitionID int32) (*Route, error) {
	return c.RouteForPartitionContext(context.Background(), partitionID)
}

// RouteForPartitionContext returns routing candidates for a partition. When the
// cached metadata is out of date it refreshes it first, until ctx ends or, when
// ctx has no deadline, for at most RequestTimeout. It returns ErrorKindTimeout
// when ctx ends first.
func (c *Client) RouteForPartitionContext(ctx context.Context, partitionID int32) (*Route, error) {
	info, ok := c.metadata.GetPartitionInfo(partitionID)
	if !ok || c.metadata.IsStaleOrExpired() {
		refreshCtx, cancel := c.requestContext(ctx)
		_ = c.metadata.EnsureFresh(refreshCtx)
		cancel()
		if ctx.Err() != nil {
			return nil, wrapError("client.route_for_partition", ErrorKindTimeout, ctx.Err())
		}
		info, ok = c.metadata.GetPartitionInfo(partitionID)
		if !ok {
			return nil, wrapError("client.route_for_partition", ErrorKindMetadataStale, fmt.Errorf("partition %d not in metadata", partitionID))
		}
	}

	preferred, _ := c.metadata.ResolveLeaderAddress(partitionID)
	candidates := c.metadata.CandidateAddresses(partitionID)
	if served := c.servedBy(partitionID); served != "" {
		// What worked last goes first: it is newer than the metadata, which
		// is refreshed on a timer and names a leader that may since have
		// been replaced.
		ordered := make([]string, 0, len(candidates)+1)
		ordered = append(ordered, served)
		for _, addr := range candidates {
			if addr != served {
				ordered = append(ordered, addr)
			}
		}
		candidates, preferred = ordered, served
	}
	return &Route{
		PartitionID:        partitionID,
		LeaderID:           info.GetLeaderId(),
		PreferredAddress:   preferred,
		CandidateAddresses: candidates,
	}, nil
}

func (c *Client) handleTopologyChange(removedAddresses []string, changedPartitions []int32) {
	if len(removedAddresses) == 0 && len(changedPartitions) == 0 {
		return
	}
	var removed map[string]struct{}
	if len(removedAddresses) > 0 {
		removed = make(map[string]struct{}, len(removedAddresses))
		for _, addr := range removedAddresses {
			removed[addr] = struct{}{}
		}
	}
	c.servedMu.Lock()
	for _, pid := range changedPartitions {
		delete(c.served, pid)
		for node := range c.declined {
			if node.partitionID == pid {
				delete(c.declined, node)
			}
		}
	}
	if len(removed) > 0 {
		for pid, addr := range c.served {
			if _, gone := removed[addr]; gone {
				delete(c.served, pid)
			}
		}
	}
	c.servedMu.Unlock()
}

func (c *Client) servedBy(partitionID int32) string {
	c.servedMu.RLock()
	defer c.servedMu.RUnlock()
	return c.served[partitionID]
}

// noteServed records that the node at addr served a request for the
// partition, so that the next one goes there first.
func (c *Client) noteServed(partitionID int32, addr string) {
	if addr == "" || c.servedBy(partitionID) == addr {
		return
	}
	c.servedMu.Lock()
	c.served[partitionID] = addr
	c.servedMu.Unlock()
}

// noteRefused forgets addr as the place to go for the partition, after it
// failed or refused a request for it.
func (c *Client) noteRefused(partitionID int32, addr string) {
	if c.servedBy(partitionID) != addr {
		return
	}
	c.servedMu.Lock()
	if c.served[partitionID] == addr {
		delete(c.served, partitionID)
	}
	c.servedMu.Unlock()
}

// noteDeclined records that the node at addr said that it does not lead the
// partition.
func (c *Client) noteDeclined(partitionID int32, addr string) {
	c.servedMu.Lock()
	defer c.servedMu.Unlock()
	c.declined[partitionNode{partitionID, addr}] = time.Now()
}

// declineLeft returns for how much longer the node at addr counts as one that
// does not lead the partition; zero or less when it does not.
func (c *Client) declineLeft(partitionID int32, addr string) time.Duration {
	c.servedMu.RLock()
	defer c.servedMu.RUnlock()
	at, ok := c.declined[partitionNode{partitionID, addr}]
	if !ok {
		return 0
	}
	return c.declineMemory - time.Since(at)
}

// RouteForKey resolves partition and route using a partition key.
func (c *Client) RouteForKey(key string) (*Route, error) {
	return c.RouteForKeyContext(context.Background(), key)
}

// RouteForKeyContext resolves partition and route using a partition key. ctx
// bounds it as it does RouteForPartitionContext.
func (c *Client) RouteForKeyContext(ctx context.Context, key string) (*Route, error) {
	partitionID, err := c.PartitionForKey(key)
	if err != nil {
		return nil, err
	}
	return c.RouteForPartitionContext(ctx, partitionID)
}

// PartitionMetadata returns a snapshot of current partition metadata.
func (c *Client) PartitionMetadata() []PartitionMetadata {
	infos := c.metadata.Partitions()
	out := make([]PartitionMetadata, 0, len(infos))
	for _, info := range infos {
		out = append(out, partitionMetadataFromProto(info))
	}
	return out
}

// eventClientForAddress returns the event service of the node at addr. It
// connects to the node first if the pool does not have it, which ctx bounds.
func (c *Client) eventClientForAddress(ctx context.Context, addr string) (types.EventServiceClient, error) {
	client, err := c.pool.EventClient(addr)
	if !errors.Is(err, connpool.ErrNodeNotFound) {
		return client, err
	}
	if err := c.pool.AddNode(ctx, addr); err != nil {
		return nil, err
	}
	return c.pool.EventClient(addr)
}

// partitionClientForAddress returns the partition service of the node at addr,
// connecting to it as eventClientForAddress does.
func (c *Client) partitionClientForAddress(ctx context.Context, addr string) (types.PartitionServiceClient, error) {
	client, err := c.pool.PartitionClient(addr)
	if !errors.Is(err, connpool.ErrNodeNotFound) {
		return client, err
	}
	if err := c.pool.AddNode(ctx, addr); err != nil {
		return nil, err
	}
	return c.pool.PartitionClient(addr)
}

func (c *Client) observeRequest(op string, nodeAddr string, start time.Time, err error) {
	if c == nil || c.cfg.Hooks == nil {
		return
	}
	c.cfg.Hooks.OnRequest(op, nodeAddr, time.Since(start), err)
}

func (c *Client) observeError(op string, kind ErrorKind, err error) {
	if c == nil || c.cfg.Hooks == nil || err == nil {
		return
	}
	if hook, ok := c.cfg.Hooks.(ErrorHook); ok {
		hook.OnError(op, kind, err)
	}
}

func (c *Client) requestContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if _, hasDeadline := ctx.Deadline(); hasDeadline {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(ctx, c.cfg.RequestTimeout)
}

// maxReconnectDelay is the longest wait between two attempts to connect again
// to a node that was reached before.
const maxReconnectDelay = time.Second

func buildDialOptions(cfg Config) ([]grpc.DialOption, error) {
	transportCreds, err := buildTransportCredentials(cfg.Security)
	if err != nil {
		return nil, err
	}

	opts := []grpc.DialOption{
		grpc.WithTransportCredentials(transportCreds),
		// By itself gRPC waits longer and longer between its attempts to reach
		// a node that is gone, up to two minutes, and as long goes by after the
		// node is back.
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff:           backoff.Config{BaseDelay: 100 * time.Millisecond, Multiplier: 1.6, Jitter: 0.2, MaxDelay: maxReconnectDelay},
			MinConnectTimeout: cfg.DialTimeout,
		}),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{
			Time:                cfg.KeepaliveTime,
			Timeout:             cfg.KeepaliveTimeout,
			PermitWithoutStream: true,
		}),
		grpc.WithReadBufferSize(cfg.ReadBufferSize),
		grpc.WithWriteBufferSize(cfg.WriteBufferSize),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallRecvMsgSize(cfg.MaxRecvMsgSize),
			grpc.MaxCallSendMsgSize(cfg.MaxSendMsgSize),
		),
	}

	if cfg.Security.PerRPCCredentials != nil {
		opts = append(opts, grpc.WithPerRPCCredentials(cfg.Security.PerRPCCredentials))
	} else if cfg.Security.BearerToken != "" {
		opts = append(opts, grpc.WithPerRPCCredentials(&staticTokenCredentials{
			scheme:     cfg.Security.BearerScheme,
			token:      cfg.Security.BearerToken,
			insecureOK: cfg.Security.Insecure,
		}))
	}

	return opts, nil
}

func buildTransportCredentials(sec SecurityConfig) (credentials.TransportCredentials, error) {
	if sec.Insecure {
		return insecure.NewCredentials(), nil
	}

	tlsCfg := &tls.Config{
		ServerName:         sec.ServerName,
		InsecureSkipVerify: sec.InsecureSkipVerify,
		MinVersion:         tls.VersionTLS12,
	}

	if sec.CACertFile != "" {
		caPEM, err := os.ReadFile(sec.CACertFile)
		if err != nil {
			return nil, fmt.Errorf("read ca cert file: %w", err)
		}
		roots := x509.NewCertPool()
		if !roots.AppendCertsFromPEM(caPEM) {
			return nil, fmt.Errorf("parse ca cert file: no certs loaded")
		}
		tlsCfg.RootCAs = roots
	}

	if sec.ClientCertFile != "" && sec.ClientKeyFile != "" {
		cert, err := tls.LoadX509KeyPair(sec.ClientCertFile, sec.ClientKeyFile)
		if err != nil {
			return nil, fmt.Errorf("load client cert/key: %w", err)
		}
		tlsCfg.Certificates = []tls.Certificate{cert}
	}

	return credentials.NewTLS(tlsCfg), nil
}

// staticTokenCredentials implements credentials.PerRPCCredentials for a fixed bearer token.
type staticTokenCredentials struct {
	scheme     string // authorization scheme (e.g. "Bearer")
	token      string // raw token value
	insecureOK bool   // when true, allows the credential on non-TLS transports
}

// GetRequestMetadata attaches the static Authorization header to each RPC.
func (c *staticTokenCredentials) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	return map[string]string{
		"authorization": fmt.Sprintf("%s %s", c.scheme, c.token),
	}, nil
}

// RequireTransportSecurity reports whether TLS is required for this credential.
func (c *staticTokenCredentials) RequireTransportSecurity() bool {
	return !c.insecureOK
}
