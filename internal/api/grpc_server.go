package api

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"runtime"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/internal/audit"
	"github.com/jatin711-debug/cronos_db_golang/internal/auth"
	"github.com/jatin711-debug/cronos_db_golang/internal/tracing"
	"github.com/jatin711-debug/cronos_db_golang/internal/tx"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/reflection"
)

// GRPCServer is the public client-facing gRPC server (EventService, admin,
// consumer groups, partitions, transactions, optional cross-region).
type GRPCServer struct {
	server    *grpc.Server
	listener  net.Listener
	config    *Config
	txHandler *tx.Handler
	serveErr  chan error

	// draining is done once the open streams are told to end; see EndStreams.
	draining   context.Context
	endStreams context.CancelFunc
}

// Config configures the public gRPC server, interceptors, TLS, and auth.
type Config struct {
	// Address is the listen address (host:port) for the public gRPC server.
	Address string
	// MaxRecvMsgSize is the maximum receive message size in bytes.
	MaxRecvMsgSize int
	// MaxSendMsgSize is the maximum send message size in bytes.
	MaxSendMsgSize int
	// KeepaliveMinTime is the server keepalive ping interval.
	KeepaliveMinTime time.Duration
	// KeepaliveTimeout is how long the server waits for keepalive pings.
	KeepaliveTimeout time.Duration
	// MaxConnectionIdle is the max idle time before a connection is closed.
	MaxConnectionIdle time.Duration
	// MaxConnectionAge is the max connection lifetime before graceful close.
	MaxConnectionAge time.Duration
	// MaxConnectionAgeGrace is the grace period after MaxConnectionAge.
	MaxConnectionAgeGrace time.Duration
	// TLS is optional TLS/mTLS configuration for the public listener.
	TLS *TLSConfig
	// Auth is optional JWT/RBAC configuration; nil or disabled enables --dev mode shortcuts.
	Auth *auth.Config
	// TopicRateLimiter optionally enforces per-subject/topic publish rate limits.
	TopicRateLimiter *TopicRateLimiter
	// AuditLogger optionally records audited RPC outcomes.
	AuditLogger *audit.Logger
	// VersionGate optionally enforces client wire-protocol version compatibility.
	VersionGate *VersionGate
	// SLORecorder optionally records per-RPC latency and error samples.
	SLORecorder SLORecorder
	// IP Rate Limiting (optional overrides; default 0 uses built-in defaults)
	// RateLimitPerIP sets the per-IP request rate limit (requests/sec) when auth is enabled.
	RateLimitPerIP float64
	// RateLimitBurstPerIP sets the per-IP burst capacity when auth is enabled.
	RateLimitBurstPerIP float64
	// ExperimentalFeatures allows registration of the unverified transaction API.
	ExperimentalFeatures bool
}

// SLORecorder is the minimal interface for SLO latency tracking.
type SLORecorder interface {
	// Record records one RPC sample with its latency and whether it failed.
	Record(latency time.Duration, err bool)
}

// DefaultConfig returns a production-oriented public gRPC server configuration.
func DefaultConfig() *Config {
	return &Config{
		Address:               ":9000",
		MaxRecvMsgSize:        16 * 1024 * 1024, // 16MB - supports large batches (4000 events × 256B+)
		MaxSendMsgSize:        16 * 1024 * 1024, // 16MB
		KeepaliveMinTime:      10 * time.Second,
		KeepaliveTimeout:      20 * time.Second,
		MaxConnectionIdle:     120 * time.Second,
		MaxConnectionAge:      0, // 0 = unlimited so long-lived Subscribe/Ack streams are not torn down
		MaxConnectionAgeGrace: 5 * time.Second,
		RateLimitPerIP:        50000.0,
		RateLimitBurstPerIP:   100000.0,
	}
}

// connBufferSize is the size of the read buffer and of the write buffer that
// the gRPC servers keep for each connection.
//
// The library allocates both when a connection is made and keeps them for as
// long as it lasts, whether or not anything is sent. They were 4 MiB each,
// sized for throughput tests over a handful of connections: forty idle client
// connections held 161 MiB of heap, against a node's memory limit of a few
// hundred. At 64 KiB the same forty hold under 4 MiB. What a buffer saves is
// system calls, one for each 64 KiB of a large request or reply, which costs
// microseconds per megabyte; and behind TLS a read returns one record of at
// most 16 KiB however large the buffer is. Flow control is not affected: the
// windows below are counters, not memory.
const connBufferSize = 64 << 10

// NewGRPCServer creates a new gRPC server.
// Returns an error if TLS is requested but cannot be configured.
func NewGRPCServer(config *Config) (*GRPCServer, error) {
	// In --dev mode (auth disabled) skip heavy observability and IP-rate-limit
	// interceptors to maximize throughput. Tracing, version gating, auth and
	// topic-level rate limiting remain active because they are either cheap or
	// required for request routing.
	devMode := config.Auth == nil || !config.Auth.Enabled

	unary := []grpc.UnaryServerInterceptor{
		tracing.GRPCServerInterceptor(),
	}
	if !devMode {
		unary = append(unary,
			SLOUnaryInterceptor(config.SLORecorder),
		)
	}
	unary = append(unary,
		VersionInterceptor(config.VersionGate),
		auth.Interceptor(config.Auth),
		TopicRateLimitInterceptor(config.TopicRateLimiter),
		// Audit only when authentication is active; in --dev mode every
		// subject is "anonymous", so audit records carry no security value.
		AuditUnaryInterceptor(config.AuditLogger, config.Auth != nil && config.Auth.Enabled),
	)
	ipRate := config.RateLimitPerIP
	ipBurst := config.RateLimitBurstPerIP
	if ipRate <= 0 {
		ipRate = 50000.0
	}
	if ipBurst <= 0 {
		ipBurst = max(ipRate*2, 100000.0)
	}

	if !devMode {
		unary = append(unary,
			MetricsInterceptor(),
			RateLimitInterceptor(ipRate, ipBurst),
		)
	}

	stream := []grpc.StreamServerInterceptor{
		tracing.GRPCStreamServerInterceptor(),
	}
	if !devMode {
		stream = append(stream,
			SLOStreamInterceptor(config.SLORecorder),
		)
	}
	stream = append(stream,
		VersionStreamInterceptor(config.VersionGate),
		auth.StreamInterceptor(config.Auth),
		AuditStreamInterceptor(config.AuditLogger, config.Auth != nil && config.Auth.Enabled),
	)
	if !devMode {
		stream = append(stream,
			MetricsStreamInterceptor(),
			RateLimitStreamInterceptor(ipRate, ipBurst),
		)
	}
	draining, endStreams := context.WithCancel(context.Background())
	stream = append(stream, DrainStreamInterceptor(draining))

	// NumStreamWorkers bounds the pool of goroutines that process incoming
	// streams instead of spawning one per stream, reducing goroutine churn and
	// scheduler pressure under many concurrent Subscribe/Ack streams.
	streamWorkers := runtime.NumCPU()
	if streamWorkers < 1 {
		streamWorkers = 1
	}

	opts := []grpc.ServerOption{
		grpc.MaxRecvMsgSize(config.MaxRecvMsgSize),
		grpc.MaxSendMsgSize(config.MaxSendMsgSize),
		grpc.MaxConcurrentStreams(10000),
		grpc.NumStreamWorkers(uint32(streamWorkers)),
		grpc.InitialWindowSize(16 * 1024 * 1024),
		grpc.InitialConnWindowSize(32 * 1024 * 1024),
		grpc.WriteBufferSize(connBufferSize),
		grpc.ReadBufferSize(connBufferSize),
		grpc.ConnectionTimeout(30 * time.Second),
		grpc.KeepaliveParams(keepalive.ServerParameters{
			MaxConnectionIdle:     config.MaxConnectionIdle,
			MaxConnectionAge:      config.MaxConnectionAge,
			MaxConnectionAgeGrace: config.MaxConnectionAgeGrace,
			Time:                  config.KeepaliveMinTime,
			Timeout:               config.KeepaliveTimeout,
		}),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
			MinTime:             5 * time.Second,
			PermitWithoutStream: true,
		}),
		grpc.ChainUnaryInterceptor(unary...),
		grpc.ChainStreamInterceptor(stream...),
	}

	if config.TLS != nil && config.TLS.Enabled {
		tlsCfg, err := BuildServerTLSConfig(config.TLS)
		if err != nil {
			endStreams()
			return nil, fmt.Errorf("TLS requested but config failed: %w", err)
		}
		opts = append(opts, grpc.Creds(credentials.NewTLS(tlsCfg)))
	}

	server := grpc.NewServer(opts...)

	return &GRPCServer{
		server:     server,
		config:     config,
		draining:   draining,
		endStreams: endStreams,
	}, nil
}

// SLOUnaryInterceptor records request latency and error status for SLO tracking.
func SLOUnaryInterceptor(recorder SLORecorder) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp interface{}, err error) {
		if recorder == nil {
			return handler(ctx, req)
		}
		start := time.Now()
		resp, err = handler(ctx, req)
		failed := err != nil
		if result, ok := resp.(interface{ GetSuccess() bool }); ok && !result.GetSuccess() {
			failed = true
		}
		recorder.Record(time.Since(start), failed)
		return resp, err
	}
}

// SetTransactionHandler sets the transaction service handler.
func (g *GRPCServer) SetTransactionHandler(h *tx.Handler) {
	g.txHandler = h
}

// RegisterServices registers all gRPC services on the public listener.
//
// adminHandler is optional (nil-safe). When non-nil, the operator-facing
// AdminService is registered. AdminService is served on the same public
// listener as EventService / PartitionService / ConsumerGroupService /
// TransactionService and reuses the existing TLS / mTLS configuration.
func (g *GRPCServer) RegisterServices(
	eventHandler *EventServiceHandler,
	consumerHandler *ConsumerGroupServiceHandler,
	partitionHandler *PartitionServiceHandler,
	adminHandler *AdminServiceHandler,
) {
	types.RegisterEventServiceServer(g.server, eventHandler)
	if consumerHandler != nil {
		types.RegisterConsumerGroupServiceServer(g.server, consumerHandler)
	}
	if partitionHandler != nil {
		types.RegisterPartitionServiceServer(g.server, partitionHandler)
	}
	if g.txHandler != nil && g.config.ExperimentalFeatures {
		types.RegisterTransactionServiceServer(g.server, g.txHandler)
	}
	if adminHandler != nil {
		types.RegisterAdminServiceServer(g.server, adminHandler)
	}
}

// Start starts the gRPC server.
// The returned error is only from net.Listen; server-serve errors can be read
// from ServeError().
func (g *GRPCServer) Start() error {
	lis, err := net.Listen("tcp", g.config.Address)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}

	g.listener = lis
	g.serveErr = make(chan error, 1)

	reflection.Register(g.server)

	go func() {
		err := g.server.Serve(lis)
		if err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			g.serveErr <- err
		}
		close(g.serveErr)
	}()

	return nil
}

// ServeError returns a channel that receives a non-nil error if the gRPC
// server exits unexpectedly. It is closed when the server stops.
func (g *GRPCServer) ServeError() <-chan error {
	return g.serveErr
}

// Address returns the address the server is listening on, or an empty string
// if the server has not been started.
func (g *GRPCServer) Address() string {
	if g.listener != nil {
		return g.listener.Addr().String()
	}
	return ""
}

// Stop stops the gRPC server immediately.
func (g *GRPCServer) Stop() {
	if g.server != nil {
		g.server.Stop()
	}
	if g.listener != nil {
		_ = g.listener.Close()
	}
}

// EndStreams ends the open streams, and any opened from now on, with a status
// that sends the client to another node. Subscriptions last until the consumer
// ends them, so a graceful stop that waits for them never finishes.
func (g *GRPCServer) EndStreams() {
	g.endStreams()
}

// GracefulStopWithTimeout performs a graceful shutdown and falls back to a
// forced Stop if the supplied context expires before the server drains. It
// ends the open streams first.
func (g *GRPCServer) GracefulStopWithTimeout(ctx context.Context) {
	if g.server == nil {
		return
	}
	g.EndStreams()
	done := make(chan struct{})
	go func() {
		g.server.GracefulStop()
		close(done)
	}()

	select {
	case <-done:
	case <-ctx.Done():
		slog.Warn("gRPC graceful stop timed out, forcing stop")
		g.server.Stop()
		<-done
	}
}
