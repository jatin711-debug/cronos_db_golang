// Package config loads, validates, and hot-reloads CronosDB node configuration
// from command-line flags and environment variables (CRONOS_*).
//
// LoadConfig applies defaults, environment values, then explicit flags.
// Production mode enforces TLS, auth, encryption, and replication safety unless
// --dev is set. ReloadableConfig re-reads selected values on SIGHUP, but the
// composition root does not reconfigure most running components; restart to
// apply changes consistently. See docs/CONFIGURATION.md.
package config

import (
	"flag"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
)

// LoadConfig loads node configuration from command-line flags and environment
// variables. Defaults are applied first, then CRONOS_* env overrides, then flags.
// It returns an error if validation fails (see ValidateConfig).
func LoadConfig() (*types.Config, error) {
	var config types.Config

	// Set defaults
	config.DataDir = DefaultDataDir
	config.GPRCAddress = DefaultGRPCAddress
	config.HTTPAddress = DefaultHTTPAddress
	config.PartitionCount = DefaultPartitionCount
	config.ReplicationFactor = DefaultReplicationFactor
	config.SegmentSizeBytes = DefaultSegmentSizeBytes
	config.IndexInterval = DefaultIndexInterval
	config.FsyncMode = DefaultFsyncMode
	config.FlushIntervalMS = DefaultFlushIntervalMS
	config.CompactionInterval = DefaultCompactionInterval
	config.BackupInterval = DefaultBackupInterval
	config.BackupRetention = DefaultBackupRetention
	config.RetentionMaxAgeHours = DefaultRetentionMaxAgeHours
	config.RetentionMaxSizeGB = DefaultRetentionMaxSizeGB
	config.TickMS = DefaultTickMS
	config.WheelSize = DefaultWheelSize
	config.DefaultAckTimeout = 30 * time.Second
	config.MaxRetries = DefaultMaxRetries
	config.RetryBackoff = 1 * time.Second
	config.MaxDeliveryCredits = DefaultMaxDeliveryCredits
	config.MaxConsumerGroups = DefaultMaxConsumerGroups
	config.DeliveryPollMS = DefaultDeliveryPollMS
	config.DedupTTLHours = DefaultDedupTTLHours
	config.BloomCapacity = DefaultBloomCapacity
	config.ReplicationBatchSize = DefaultReplicationBatchSize
	config.ReplicationTimeout = 10 * time.Second
	config.MinInSyncReplicas = DefaultMinInSyncReplicas
	config.SnapshotCatchupThreshold = DefaultSnapshotCatchupThreshold
	config.RaftDir = DefaultRaftDir
	config.StatsPrintInterval = DefaultStatsPrintInterval
	config.CheckpointInterval = DefaultCheckpointInterval
	config.TracingEnabled = DefaultTracingEnabled
	config.TracingExporter = DefaultTracingExporter
	config.TracingOTLPEndpoint = DefaultTracingOTLPEndpoint
	config.TracingSampleRatio = DefaultTracingSampleRatio
	config.TracingInsecure = DefaultTracingInsecure

	// Scheduler cold store defaults
	config.HotWindowMinutes = DefaultHotWindowMinutes

	// Admission control defaults
	config.MaxReadyQueueSize = DefaultMaxReadyQueueSize
	config.MaxTimingWheelSize = DefaultMaxTimingWheelSize
	config.MaxInFlightPerPartition = DefaultMaxInFlightPerPartition

	// Circuit breaker defaults
	config.CircuitBreakerFailureThreshold = DefaultCircuitBreakerFailureThreshold
	config.CircuitBreakerOpenDurationMs = DefaultCircuitBreakerOpenDurationMs
	config.CircuitBreakerMinAttempts = DefaultCircuitBreakerMinAttempts

	// Clock skew defaults
	config.ClockSkewThresholdMs = DefaultClockSkewThresholdMs

	// Gossip backend defaults
	config.UseMemberlist = DefaultUseMemberlist

	// TLS defaults (all disabled by default)
	config.TLSEnabled = false
	config.TLSClientAuth = false

	// Auth defaults (all disabled by default)
	config.AuthEnabled = false

	// Node topology defaults
	config.NodeRack = ""
	config.NodeZone = ""
	config.NodeRegion = ""

	// Exactly-once commits default
	config.ExactlyOnceCommits = false

	// Load shedding default (disabled)
	config.LoadSheddingThreshold = 0.0
	config.MaxDiskUsage = DefaultMaxDiskUsage

	// Follower reads default
	config.FollowerReadsEnabled = false

	// Encryption defaults
	config.EncryptionEnabled = DefaultEncryptionEnabled
	config.EncryptionKeyFile = DefaultEncryptionKeyFile

	// Topic rate limit defaults
	config.TopicRateLimitPerSecond = DefaultTopicRateLimitPerSecond
	config.TopicRateLimitBurst = DefaultTopicRateLimitBurst

	// Cluster defaults
	config.ClusterEnabled = DefaultClusterEnabled
	config.ClusterGossipAddr = DefaultClusterGossipAddr
	config.ClusterGRPCAddr = DefaultClusterGRPCAddr
	config.ClusterRaftAddr = DefaultClusterRaftAddr
	config.VirtualNodes = DefaultVirtualNodes
	config.HeartbeatInterval = DefaultHeartbeatInterval
	config.FailureTimeout = DefaultFailureTimeout
	config.SuspectTimeout = DefaultSuspectTimeout
	config.ClusterFormationWait = DefaultClusterFormationWait

	// Node configuration
	flag.StringVar(&config.NodeID, "node-id", DefaultNodeID, "Unique node ID")
	flag.StringVar(&config.DataDir, "data-dir", DefaultDataDir, "Data directory")
	flag.StringVar(&config.GPRCAddress, "grpc-addr", DefaultGRPCAddress, "gRPC address")
	flag.StringVar(&config.HTTPAddress, "http-addr", DefaultHTTPAddress, "HTTP address for health checks")
	flag.IntVar(&config.PartitionCount, "partition-count", DefaultPartitionCount, "Number of partitions")
	flag.IntVar(&config.ReplicationFactor, "replication-factor", DefaultReplicationFactor, "Replication factor")

	// WAL configuration
	flag.Int64Var(&config.SegmentSizeBytes, "segment-size", DefaultSegmentSizeBytes, "Segment size in bytes (512MB)")
	flag.BoolVar(&config.EventLifecycle, "event-lifecycle", false, "Enable future-event cancellation and rescheduling (cluster activation waits for replica capabilities)")
	flag.Int64Var(&config.WALRelocationBytes, "wal-relocation-bytes", 0, "Maximum future-event bytes copied per retention pass (requires event-lifecycle; 0 disables)")
	flag.Int64Var(&config.IndexInterval, "index-interval", DefaultIndexInterval, "Index interval (events)")
	flag.StringVar(&config.FsyncMode, "fsync-mode", DefaultFsyncMode, "fsync mode: every_event, batch, periodic")
	var flushInterval int
	flag.IntVar(&flushInterval, "flush-interval", DefaultFlushIntervalMS, "Flush interval in milliseconds")
	flag.DurationVar(&config.BackupInterval, "backup-interval", DefaultBackupInterval, "How often the node backs up its partitions, at wall-clock multiples of the interval so that the nodes of a cluster back up at the same moment (0 = no scheduled backups)")
	flag.DurationVar(&config.BackupRetention, "backup-retention", DefaultBackupRetention, "How long a backup is kept (0 = for good)")
	flag.StringVar(&config.BackupDir, "backup-dir", "", "Where backups are written (default: backups under --data-dir). A backup on the volume of the data it copies does not survive the loss of that volume")
	flag.DurationVar(&config.CompactionInterval, "compaction-interval", DefaultCompactionInterval, "How often a partition looks for log segments whose events are all finished and removes them")
	flag.IntVar(&config.RetentionMaxAgeHours, "retention-max-age-hours", DefaultRetentionMaxAgeHours, "Delete WAL segments older than this many hours (0 = disable)")
	flag.Int64Var(&config.RetentionMaxSizeGB, "retention-max-size-gb", DefaultRetentionMaxSizeGB, "Keep WAL segments within this many GB by deleting oldest (0 = disable)")

	// Security / dev mode
	flag.BoolVar(&config.DevMode, "dev", false, "Developer mode: disables production security requirements")
	flag.BoolVar(&config.ExperimentalFeatures, "experimental-features", false, "Enable unverified transactions, online splitting and cross-region replication (requires --dev)")

	// Scheduler configuration
	flag.IntVar(&config.TickMS, "tick-ms", DefaultTickMS, "Scheduler tick duration in milliseconds")
	flag.IntVar(&config.WheelSize, "wheel-size", DefaultWheelSize, "Timing wheel size")
	flag.IntVar(&config.HotWindowMinutes, "hot-window-minutes", DefaultHotWindowMinutes, "Hot window in minutes for cold store (0 = disable)")
	flag.IntVar(&config.HydratorMinIntervalMs, "hydrator-min-interval", DefaultHydratorMinIntervalMs, "Minimum hydrator scan interval in ms")
	flag.IntVar(&config.HydratorMaxIntervalMs, "hydrator-max-interval", DefaultHydratorMaxIntervalMs, "Maximum hydrator scan interval in ms")

	// Admission control configuration
	flag.Int64Var(&config.MaxReadyQueueSize, "max-ready-queue", DefaultMaxReadyQueueSize, "Max ready queue depth per partition")
	flag.Int64Var(&config.MaxTimingWheelSize, "max-timing-wheel-size", DefaultMaxTimingWheelSize, "Max active timers in hot timing wheel")
	flag.Int64Var(&config.MaxInFlightPerPartition, "max-in-flight", DefaultMaxInFlightPerPartition, "Max in-flight deliveries per partition")

	// Delivery configuration
	flag.DurationVar(&config.DefaultAckTimeout, "ack-timeout", 30*time.Second, "How long a delivery may stay unacknowledged before it is retried")
	flag.IntVar(&config.MaxRetries, "max-retries", DefaultMaxRetries, "Delivery retries before an event goes to the dead-letter queue")
	flag.DurationVar(&config.RetryBackoff, "retry-backoff", 1*time.Second, "Delay before a retry, multiplied by the attempt number")
	flag.IntVar(&config.MaxDeliveryCredits, "max-credits", DefaultMaxDeliveryCredits, "Credit ceiling for a subscription that does not set its own")
	flag.IntVar(&config.MaxConsumerGroups, "max-consumer-groups", DefaultMaxConsumerGroups, "Consumer groups a partition holds at most; Subscribe refuses a new group beyond it (negative: no limit)")
	flag.Float64Var(&config.CircuitBreakerFailureThreshold, "cb-failure-threshold", DefaultCircuitBreakerFailureThreshold, "Circuit breaker failure rate to trip (0.0-1.0)")
	flag.Int64Var(&config.CircuitBreakerMinAttempts, "cb-min-attempts", DefaultCircuitBreakerMinAttempts, "Min attempts before circuit breaker evaluates")
	flag.Int64Var(&config.CircuitBreakerOpenDurationMs, "cb-open-duration-ms", DefaultCircuitBreakerOpenDurationMs, "Circuit breaker open duration in milliseconds")

	// Dedup configuration
	flag.IntVar(&config.DedupTTLHours, "dedup-ttl", DefaultDedupTTLHours, "Deduplication TTL in hours (7 days)")
	flag.Uint64Var(&config.BloomCapacity, "bloom-capacity", DefaultBloomCapacity, "Bloom filter capacity per partition")

	// Replication configuration
	flag.IntVar(&config.ReplicationBatchSize, "replication-batch", DefaultReplicationBatchSize, "Replication batch size")
	flag.DurationVar(&config.ReplicationTimeout, "replication-timeout", 10*time.Second, "Replication timeout")
	flag.IntVar(&config.MinInSyncReplicas, "min-insync-replicas", DefaultMinInSyncReplicas, "Minimum in-sync replicas (incl. leader) required to ack a write; 0 = 1")
	flag.Int64Var(&config.SnapshotCatchupThreshold, "snapshot-catchup-threshold", DefaultSnapshotCatchupThreshold, "Replication lag, in events, from which a follower copies its leader's log as a snapshot instead of replaying it entry by entry, when the lag is also at least half of what the leader's log holds (0 = never)")

	// Raft configuration
	flag.StringVar(&config.RaftDir, "raft-dir", DefaultRaftDir, "Raft data directory")
	flag.StringVar(&config.RaftJoinAddr, "raft-join", DefaultRaftJoinAddr, "Reserved; currently unused (join through cluster-seeds)")

	// Cluster configuration
	flag.BoolVar(&config.ClusterEnabled, "cluster", DefaultClusterEnabled, "Enable cluster mode")
	flag.StringVar(&config.ClusterGossipAddr, "cluster-gossip-addr", DefaultClusterGossipAddr, "Cluster membership (gossip) TCP address")
	flag.StringVar(&config.ClusterGRPCAddr, "cluster-grpc-addr", DefaultClusterGRPCAddr, "Cluster gRPC address")
	flag.StringVar(&config.AdvertiseGRPCAddr, "advertise-grpc-addr", "", "Address (host:port) clients reach this node's gRPC port at; partition metadata gives it to clients so they find this node (empty = not given)")
	flag.StringVar(&config.ClusterRaftAddr, "cluster-raft-addr", DefaultClusterRaftAddr, "Cluster Raft address")
	flag.IntVar(&config.VirtualNodes, "virtual-nodes", DefaultVirtualNodes, "Virtual nodes per physical node")
	flag.DurationVar(&config.HeartbeatInterval, "heartbeat-interval", DefaultHeartbeatInterval, "Cluster heartbeat interval")
	flag.DurationVar(&config.FailureTimeout, "failure-timeout", DefaultFailureTimeout, "Node failure detection timeout")
	flag.DurationVar(&config.SuspectTimeout, "suspect-timeout", DefaultSuspectTimeout, "Node suspect timeout")
	flag.BoolVar(&config.ClusterBootstrap, "cluster-bootstrap", false, "This node creates the cluster, if it has no state and no other node in --cluster-seeds belongs to one. Give it to exactly one node")
	flag.IntVar(&config.ClusterExpectedNodes, "cluster-expected-nodes", 0, "Nodes a new cluster starts with; first partition leaders are assigned as soon as that many are up (0 = unknown, use --cluster-formation-wait)")
	flag.DurationVar(&config.ClusterFormationWait, "cluster-formation-wait", DefaultClusterFormationWait, "How long membership must be unchanged before a new cluster assigns first partition leaders when --cluster-expected-nodes is unset or not reached (0 = assign at once)")
	flag.BoolVar(&config.UseMemberlist, "use-memberlist", DefaultUseMemberlist, "Not supported; the server refuses to start with it")
	flag.Int64Var(&config.ClockSkewThresholdMs, "clock-skew-threshold-ms", DefaultClockSkewThresholdMs, "Reserved; currently unused (no clock-skew limit is enforced)")

	// TLS flags
	flag.BoolVar(&config.TLSEnabled, "tls-enabled", false, "Enable TLS for gRPC")
	flag.StringVar(&config.TLSCAFile, "tls-ca-file", "", "Path to CA certificate file")
	flag.StringVar(&config.TLSCertFile, "tls-cert-file", "", "Path to TLS certificate file")
	flag.StringVar(&config.TLSKeyFile, "tls-key-file", "", "Path to TLS private key file")
	flag.BoolVar(&config.TLSClientAuth, "tls-client-auth", false, "Require client certificates (mTLS)")
	flag.BoolVar(&config.HTTPTLSEnabled, "http-tls-enabled", false, "Serve the HTTP port (health, metrics, admin API, dashboard) over TLS, with the certificate of --tls-cert-file and --tls-key-file")

	// Internal replication mTLS flags
	flag.BoolVar(&config.ReplicationTLSEnabled, "replication-tls-enabled", false, "Enable mutual TLS for all traffic between nodes: replication, membership and Raft")
	flag.StringVar(&config.ReplicationTLSCAFile, "replication-tls-ca-file", "", "Path to the CA certificate that signed the certificates of the cluster's nodes")
	flag.StringVar(&config.ReplicationTLSCertFile, "replication-tls-cert-file", "", "Path to this node's certificate for traffic between nodes")
	flag.StringVar(&config.ReplicationTLSKeyFile, "replication-tls-key-file", "", "Path to the private key of that certificate")

	// Auth flags
	flag.BoolVar(&config.AuthEnabled, "auth-enabled", false, "Enable JWT authentication")
	flag.StringVar(&config.AuthJWTSecret, "auth-jwt-secret", "", "HMAC secret for JWT verification")
	flag.StringVar(&config.AuthJWTPublicKey, "auth-jwt-public-key", "", "Path to Ed25519/RSA public key file for JWT verification")
	flag.StringVar(&config.AuthPolicyFile, "auth-policy-file", "", "Path to RBAC policy JSON file")

	// Node topology flags
	flag.StringVar(&config.NodeRack, "node-rack", "", "Rack / AZ label for topology-aware placement")
	flag.StringVar(&config.NodeZone, "node-zone", "", "Zone label for topology-aware placement")
	flag.StringVar(&config.NodeRegion, "node-region", "", "Region label for topology-aware placement")

	// Exactly-once commits
	flag.BoolVar(&config.ExactlyOnceCommits, "exactly-once-commits", false, "Enable exactly-once consumer offset commits")

	// Load shedding
	flag.Float64Var(&config.LoadSheddingThreshold, "load-shedding-threshold", 0.0, "Load shedding threshold (0.0-1.0, 0 = disabled)")
	flag.DurationVar(&config.MaxScheduleAhead, "max-schedule-ahead", 0, "Refuse publishes and reschedules due further ahead than this (0 = no limit). An event due far ahead keeps every later log segment on disk until it is delivered, unless --wal-relocation-bytes moves it")
	flag.Int64Var(&config.MinFreeDiskBytes, "min-free-disk-bytes", 0, "Refuse publishes while the filesystem holding data-dir has less free space than this many bytes, whatever --max-disk-usage says (0 = no floor)")
	flag.Int64Var(&config.DiskBallastBytes, "disk-ballast-bytes", 0, "Keep a file of this many bytes in data-dir to reserve space; delete it to recover a full disk, and the node creates it again at its next start when there is room (0 = none, and one left from before is removed)")
	flag.Float64Var(&config.MaxDiskUsage, "max-disk-usage", DefaultMaxDiskUsage, "Refuse publishes once the filesystem holding data-dir is this full (0.0-1.0, 0 = never); they are taken again two points below")

	// Follower reads
	flag.BoolVar(&config.FollowerReadsEnabled, "follower-reads", false, "Allow follower nodes to serve replay reads")

	// Encryption flags
	flag.BoolVar(&config.EncryptionEnabled, "encryption-enabled", DefaultEncryptionEnabled, "Enable AES-256-GCM encryption at rest for WAL segments")
	flag.StringVar(&config.EncryptionKeyFile, "encryption-key-file", DefaultEncryptionKeyFile, "Path to 32-byte encryption key file")

	flag.StringVar(&config.TenantLimitsFile, "tenant-limits-file", "", "JSON file of per-subject per-node publish rate limits (restart to reload)")

	// Topic rate limit flags
	flag.Float64Var(&config.TopicRateLimitPerSecond, "topic-rate-limit", DefaultTopicRateLimitPerSecond, "Per-subject per-topic rate limit (events/sec, 0 = disabled)")
	flag.Float64Var(&config.TopicRateLimitBurst, "topic-rate-burst", DefaultTopicRateLimitBurst, "Per-subject per-topic rate limit burst (0 = disabled)")

	// Memory-based backpressure flags
	flag.Float64Var(&config.MaxMemoryUsagePercent, "max-memory-percent", DefaultMaxMemoryUsagePercent, "Publishes are refused while this process holds this share of its memory limit or more (0 = never)")
	flag.Int64Var(&config.MemoryCheckIntervalMs, "memory-check-interval", DefaultMemoryCheckIntervalMs, "Memory check interval in milliseconds")
	flag.Int64Var(&config.MemoryLimitBytes, "memory-limit", 0, "Memory this process may use, in bytes (0 = the container's limit, or the machine's memory)")
	flag.Int64Var(&config.SchedulerMemoryBytes, "scheduler-memory", 64<<20, "Node-wide scheduler payload budget in bytes (minimum 32 MiB)")

	// Ingest rate limiting per partition
	flag.Int64Var(&config.MaxIngestRatePerPartition, "max-ingest-rate", DefaultMaxIngestRatePerPartition, "Max events/sec per partition (0 = unlimited)")
	flag.Int64Var(&config.IngestRateBurstSize, "ingest-burst-size", DefaultIngestRateBurstSize, "Token bucket burst size for ingest rate limit")

	var clusterSeeds string
	flag.StringVar(&clusterSeeds, "cluster-seeds", "", "Comma-separated list of seed node addresses")

	// Tracing configuration
	flag.BoolVar(&config.TracingEnabled, "tracing-enabled", DefaultTracingEnabled, "Enable OpenTelemetry tracing")
	flag.StringVar(&config.TracingExporter, "tracing-exporter", DefaultTracingExporter, "Tracing exporter: none, stdout, otlp")
	flag.StringVar(&config.TracingOTLPEndpoint, "tracing-otlp-endpoint", DefaultTracingOTLPEndpoint, "OTLP gRPC endpoint (host:port)")
	flag.Float64Var(&config.TracingSampleRatio, "tracing-sample-ratio", DefaultTracingSampleRatio, "Tracing sample ratio from 0.0 to 1.0")
	flag.BoolVar(&config.TracingInsecure, "tracing-insecure", DefaultTracingInsecure, "Use insecure OTLP connection (no TLS)")
	flag.StringVar(&config.PprofAddr, "pprof-addr", "", "Serve runtime profiles (net/http/pprof) on this address; empty disables")

	// All registered flags accept the matching CRONOS_* environment variable.
	// Parse explicit flags afterward so command-line arguments take precedence.
	aliases := map[string]string{"dedup-ttl": "CRONOS_DEDUP_TTL_HOURS", "min-insync-replicas": "CRONOS_MIN_IN_SYNC_REPLICAS"}
	var envErr error
	flag.VisitAll(func(f *flag.Flag) {
		key := "CRONOS_" + strings.ToUpper(strings.ReplaceAll(f.Name, "-", "_"))
		if alias, ok := aliases[f.Name]; ok {
			key = alias
		}
		if value, ok := os.LookupEnv(key); ok && value != "" {
			if err := flag.Set(f.Name, value); err != nil {
				envErr = fmt.Errorf("invalid %s: %w", key, err)
			}
		}
	})
	if envErr != nil {
		return nil, envErr
	}
	flag.Parse()
	config.FlushIntervalMS = int32(flushInterval)
	if value := os.Getenv("CRONOS_STATS_PRINT_INTERVAL_MS"); value != "" {
		ms, err := strconv.Atoi(value)
		if err != nil || ms <= 0 {
			return nil, fmt.Errorf("invalid CRONOS_STATS_PRINT_INTERVAL_MS: %q is not a positive number of milliseconds", value)
		}
		config.StatsPrintInterval = time.Duration(ms) * time.Millisecond
	}

	// Parse cluster seeds
	if clusterSeeds != "" {
		config.ClusterSeeds = strings.Split(clusterSeeds, ",")
		for i, seed := range config.ClusterSeeds {
			config.ClusterSeeds[i] = strings.TrimSpace(seed)
		}
	}

	// Validate required configuration
	if err := ValidateConfig(&config); err != nil {
		return nil, err
	}

	// Validate TLS config if enabled
	if config.TLSEnabled {
		if config.TLSCertFile == "" || config.TLSKeyFile == "" {
			return nil, fmt.Errorf("tls-enabled requires tls-cert-file and tls-key-file")
		}
	}
	if config.HTTPTLSEnabled && (config.TLSCertFile == "" || config.TLSKeyFile == "") {
		return nil, fmt.Errorf("http-tls-enabled requires tls-cert-file and tls-key-file")
	}

	// Validate auth config if enabled
	if config.AuthEnabled {
		if config.AuthJWTSecret == "" && config.AuthJWTPublicKey == "" {
			return nil, fmt.Errorf("auth-enabled requires auth-jwt-secret or auth-jwt-public-key")
		}
	}

	return &config, nil
}

// ValidateConfig checks that required fields are set and that production
// hardening rules hold when DevMode is false (replication factor, min ISR,
// TLS, auth policy, encryption at rest, and replication mTLS).
func ValidateConfig(c *types.Config) error {
	if c.EventLifecycle && ((!c.ClusterEnabled && c.ReplicationFactor != 1) || (c.ClusterEnabled && c.ReplicationFactor < 2)) {
		return fmt.Errorf("event-lifecycle requires standalone RF=1 or a replicated cluster")
	}
	if c.EventLifecycle && c.ClusterEnabled && c.MinInSyncReplicas < c.ReplicationFactor/2+1 {
		return fmt.Errorf("replicated event-lifecycle requires min-insync-replicas to include a majority")
	}
	if c.EventLifecycle && c.ExperimentalFeatures {
		return fmt.Errorf("event-lifecycle cannot be combined with experimental transactions or cross-region replication")
	}
	if c.WALRelocationBytes < 0 || (c.WALRelocationBytes > 0 && !c.EventLifecycle) {
		return fmt.Errorf("wal-relocation-bytes must be nonnegative and requires event-lifecycle")
	}
	if c.NodeID == "" {
		return fmt.Errorf("node-id is required")
	}
	if c.PartitionCount <= 0 {
		return fmt.Errorf("partition-count must be > 0")
	}
	if c.ReplicationFactor <= 0 {
		return fmt.Errorf("replication-factor must be > 0")
	}
	if c.MinInSyncReplicas < 0 {
		return fmt.Errorf("min-insync-replicas must be >= 0")
	}
	if c.ClusterExpectedNodes < 0 {
		return fmt.Errorf("cluster-expected-nodes must be >= 0")
	}
	if c.ClusterFormationWait < 0 {
		return fmt.Errorf("cluster-formation-wait must be >= 0")
	}
	if c.MinInSyncReplicas > c.ReplicationFactor {
		return fmt.Errorf("min-insync-replicas (%d) cannot exceed replication-factor (%d)", c.MinInSyncReplicas, c.ReplicationFactor)
	}
	if c.DataDir == "" {
		return fmt.Errorf("data-dir is required")
	}
	if c.GPRCAddress == "" {
		return fmt.Errorf("grpc-addr is required")
	}
	if c.TracingSampleRatio < 0 || c.TracingSampleRatio > 1 {
		return fmt.Errorf("tracing-sample-ratio must be between 0.0 and 1.0")
	}
	if c.FlushIntervalMS <= 0 {
		return fmt.Errorf("flush-interval must be > 0")
	}
	if c.CompactionInterval < 0 {
		return fmt.Errorf("compaction-interval must be >= 0")
	}
	if c.MemoryLimitBytes < 0 || c.MaxMemoryUsagePercent < 0 || c.MaxMemoryUsagePercent > 100 {
		return fmt.Errorf("memory-limit must be >= 0 and max-memory-percent between 0 and 100")
	}
	if c.SchedulerMemoryBytes != 0 && c.SchedulerMemoryBytes < 32<<20 {
		return fmt.Errorf("scheduler-memory must be zero (default) or at least 32 MiB")
	}
	if c.MinFreeDiskBytes < 0 || c.DiskBallastBytes < 0 {
		return fmt.Errorf("min-free-disk-bytes and disk-ballast-bytes must not be negative")
	}
	if c.MaxScheduleAhead < 0 || (c.MaxScheduleAhead > 0 && c.MaxScheduleAhead < time.Second) {
		return fmt.Errorf("max-schedule-ahead must be 0 (no limit) or at least 1s")
	}
	if c.MaxDiskUsage != 0 && (c.MaxDiskUsage < 0.05 || c.MaxDiskUsage > 1) {
		// Publishes are taken again two points below the limit, so a limit
		// that low would never let them through again.
		return fmt.Errorf("max-disk-usage must be 0 (never refuse) or between 0.05 and 1.0")
	}
	if c.AdvertiseGRPCAddr != "" && !reachableAddr(c.AdvertiseGRPCAddr) {
		// Clients dial it as it is given; a wildcard host or a missing port
		// sends them nowhere.
		return fmt.Errorf("advertise-grpc-addr must be a host:port that clients can reach, such as node1.example.com:9000; got %q", c.AdvertiseGRPCAddr)
	}
	if c.BackupInterval < 0 || c.BackupRetention < 0 {
		return fmt.Errorf("backup-interval and backup-retention must be >= 0")
	}
	if c.UseMemberlist {
		// The flag was accepted and did nothing: the server never used the
		// memberlist adapter. Saying so is better than a cluster whose
		// operator believes it runs a protocol it does not run.
		return fmt.Errorf("use-memberlist is not supported: the server uses its own membership protocol; remove the flag")
	}
	if c.ReplicationTLSEnabled {
		// Mutual TLS between nodes needs all three: without the CA a node
		// could not tell a member of the cluster from anyone else.
		if c.ReplicationTLSCAFile == "" || c.ReplicationTLSCertFile == "" || c.ReplicationTLSKeyFile == "" {
			return fmt.Errorf("replication-tls-enabled requires replication-tls-ca-file, replication-tls-cert-file and replication-tls-key-file")
		}
	}

	// Production hardening: require TLS, auth, encryption, and replication safety
	// unless the operator explicitly opts into developer mode.
	if !c.DevMode {
		if c.ExperimentalFeatures {
			return fmt.Errorf("experimental-features requires --dev; transactions, online splitting and cross-region replication are not supported in production")
		}
		if c.ExactlyOnceCommits {
			return fmt.Errorf("exactly-once-commits is not supported in production; use per-event at-least-once completion")
		}
		if c.PprofAddr != "" && !isLoopbackAddr(c.PprofAddr) {
			return fmt.Errorf("pprof-addr must be a loopback address in production (use --dev to bypass)")
		}
		if c.ReplicationFactor < 3 {
			return fmt.Errorf("production mode requires replication-factor >= 3 (use --dev to bypass)")
		}
		if c.MinInSyncReplicas < 2 {
			return fmt.Errorf("production mode requires min-insync-replicas >= 2 (use --dev to bypass)")
		}
		if !c.TLSEnabled {
			return fmt.Errorf("production mode requires TLS to be enabled (use --dev to bypass)")
		}
		if c.TLSCertFile == "" || c.TLSKeyFile == "" {
			return fmt.Errorf("production mode requires tls-cert-file and tls-key-file")
		}
		if !c.AuthEnabled {
			return fmt.Errorf("production mode requires auth to be enabled (use --dev to bypass)")
		}
		if c.AuthJWTSecret == "" && c.AuthJWTPublicKey == "" {
			return fmt.Errorf("production mode requires auth-jwt-secret or auth-jwt-public-key")
		}
		if c.AuthPolicyFile == "" {
			// Without a policy file the server falls back to AllowAllPolicy(), which
			// makes every authenticated subject an admin on every topic — i.e. "auth
			// enabled" would silently mean "no authorization". Require an explicit
			// policy in production.
			return fmt.Errorf("production mode requires auth-policy-file (use --dev to bypass); without it every authenticated subject is admin")
		}
		if !c.EncryptionEnabled {
			return fmt.Errorf("production mode requires encryption at rest to be enabled (use --dev to bypass)")
		}
		if c.FsyncMode != "batch" && c.FsyncMode != "every_event" {
			// A replica acknowledges after syncing in these two modes, so an
			// acknowledged publish is on disk on min-insync replicas. In
			// periodic mode it is only in memory there until the next flush.
			return fmt.Errorf("production mode requires fsync-mode batch or every_event; with %q a power loss can lose acknowledged events (use --dev to bypass)", c.FsyncMode)
		}
		if c.EncryptionKeyFile == "" {
			return fmt.Errorf("production mode requires encryption-key-file")
		}
		if !c.ReplicationTLSEnabled {
			return fmt.Errorf("production mode requires replication TLS to be enabled (use --dev to bypass)")
		}
		if !c.ClusterEnabled {
			return fmt.Errorf("production mode requires cluster mode; standalone cannot satisfy replication requirements")
		}
		if c.ClusterEnabled && len(c.ClusterSeeds) == 0 {
			// A node without seeds creates a cluster whenever it has no
			// state, which is right once and wrong after its disk was lost.
			return fmt.Errorf("production mode requires cluster-seeds on every node; give exactly one node cluster-bootstrap (use --dev to bypass)")
		}
	}

	return nil
}

// isLoopbackAddr reports whether a host:port listen address binds only the
// local machine. An empty host (":6060") binds every interface.
func isLoopbackAddr(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil || host == "" {
		return false
	}
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// reachableAddr reports whether addr is a host:port another machine can
// dial: a host that is not a wildcard, and a port from 1 to 65535.
func reachableAddr(addr string) bool {
	host, port, err := net.SplitHostPort(addr)
	if err != nil || host == "" {
		return false
	}
	if n, err := strconv.Atoi(port); err != nil || n < 1 || n > 65535 {
		return false
	}
	ip := net.ParseIP(host)
	return ip == nil || !ip.IsUnspecified()
}
