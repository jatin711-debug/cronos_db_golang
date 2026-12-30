// Command cronos-api (package main) is the CronosDB node entrypoint.
//
// It loads configuration, wires partitions, cluster membership, public and
// internal gRPC servers, HTTP health/metrics/dashboard, CDC sinks, retention,
// backups, tracing, and SLO recording, then runs until SIGINT/SIGTERM.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/internal/api"
	"github.com/jatin711-debug/cronos_db_golang/internal/audit"
	"github.com/jatin711-debug/cronos_db_golang/internal/auth"
	"github.com/jatin711-debug/cronos_db_golang/internal/cdc"
	"github.com/jatin711-debug/cronos_db_golang/internal/cluster"
	"github.com/jatin711-debug/cronos_db_golang/internal/compliance"
	"github.com/jatin711-debug/cronos_db_golang/internal/config"
	"github.com/jatin711-debug/cronos_db_golang/internal/metrics"
	"github.com/jatin711-debug/cronos_db_golang/internal/partition"
	"github.com/jatin711-debug/cronos_db_golang/internal/pebblemem"
	"github.com/jatin711-debug/cronos_db_golang/internal/replication"
	"github.com/jatin711-debug/cronos_db_golang/internal/schema"
	"github.com/jatin711-debug/cronos_db_golang/internal/slo"
	"github.com/jatin711-debug/cronos_db_golang/internal/storage"
	"github.com/jatin711-debug/cronos_db_golang/internal/sysmem"
	"github.com/jatin711-debug/cronos_db_golang/internal/tenant"
	"github.com/jatin711-debug/cronos_db_golang/internal/tracing"
	"github.com/jatin711-debug/cronos_db_golang/internal/tx"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"github.com/jatin711-debug/cronos_db_golang/pkg/utils"

	"github.com/cockroachdb/pebble"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

func main() {
	os.Exit(run())
}

// run starts the server, serves until it is told to stop or a partition's log
// fails, shuts down, and returns the exit status. It returns rather than
// exiting so that its deferred closes run, among them the audit log's flush.
func run() int {
	// Setup structured logging
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(logger)

	// Load configuration
	cfg, err := config.LoadConfig()
	if err != nil {
		slog.Error("Failed to load config", "error", err)
		os.Exit(1)
	}

	memoryLimit, memorySource := sysmem.Limit(uint64(max(cfg.MemoryLimitBytes, 0)))
	metrics.SetMemoryLimit(memoryLimit)
	slog.Info("Memory", "limit_bytes", memoryLimit, "limit_from", memorySource, "refuse_publishes_at_percent", cfg.MaxMemoryUsagePercent)

	slog.Info("Configuration loaded",
		"auth_enabled", cfg.AuthEnabled,
		"auth_jwt_secret_set", cfg.AuthJWTSecret != "",
		"auth_policy_file", cfg.AuthPolicyFile,
		"auth_explicitly_disabled_by_flag", !cfg.AuthEnabled,
		"dev", cfg.DevMode,
		"experimental_features", cfg.ExperimentalFeatures,
		"partition_count", cfg.PartitionCount,
		"replication_factor", cfg.ReplicationFactor,
		"min_in_sync_replicas", cfg.MinInSyncReplicas,
		"fsync_mode", cfg.FsyncMode,
		"cluster_enabled", cfg.ClusterEnabled,
		"cluster_gossip_addr", cfg.ClusterGossipAddr,
		"cluster_grpc_addr", cfg.ClusterGRPCAddr,
		"cluster_raft_addr", cfg.ClusterRaftAddr,
	)

	// Validate authorization before opening data stores or network listeners.
	var authConfig *auth.Config
	if cfg.AuthEnabled {
		authConfig = &auth.Config{
			Enabled: cfg.AuthEnabled,
		}
		if cfg.AuthJWTSecret != "" {
			authConfig.JWTSecret = []byte(cfg.AuthJWTSecret)
		}
		if cfg.AuthJWTPublicKey != "" {
			pubKey, err := auth.LoadPublicKey(cfg.AuthJWTPublicKey)
			if err != nil {
				slog.Error("Failed to load JWT public key", "error", err)
				os.Exit(1)
			} else {
				authConfig.JWTPublicKey = pubKey
			}
		}
		if cfg.AuthPolicyFile != "" {
			policy, err := auth.NewPolicyFromFile(cfg.AuthPolicyFile)
			if err != nil {
				slog.Error("Failed to load auth policy", "error", err)
				os.Exit(1)
			} else {
				authConfig.Policy = policy
			}
		} else {
			slog.Error("Authentication requires an explicit authorization policy")
			os.Exit(1)
		}
	}

	if cfg.PprofAddr != "" {
		pprofServer := startPprofServer(cfg.PprofAddr)
		defer pprofServer.Close()
	}

	// Wrap config for hot reload
	reloadableCfg := config.NewReloadableConfig(cfg)
	reloadableCfg.StartSIGHUPListener(context.Background())

	// Initialize audit logging
	auditLogger, err := audit.NewLogger(cfg.DataDir)
	if err != nil {
		slog.Warn("Failed to initialize audit logger", "error", err)
	}
	defer func() {
		if auditLogger != nil {
			_ = auditLogger.Close()
		}
	}()

	// Initialize schema registry
	schemaRegistry, err := schema.NewRegistry(cfg.DataDir)
	if err != nil {
		slog.Error("Failed to initialize schema registry", "error", err)
		os.Exit(1)
	}

	// Initialize tenant accountant
	tenantAccountant := tenant.NewAccountant()
	if cfg.TenantLimitsFile != "" {
		if !cfg.AuthEnabled {
			slog.Error("tenant-limits-file requires authentication so limits identify the caller")
			return 1
		}
		if err := tenantAccountant.LoadRateLimits(cfg.TenantLimitsFile); err != nil {
			slog.Error("Failed to load tenant rate limits", "error", err)
			return 1
		}
	}

	// Initialize CDC manager
	cdcManager := cdc.NewManager()
	defer func() { _ = cdcManager.Close() }()

	// Register CDC sinks from environment
	if kafkaBrokers := os.Getenv("CRONOS_CDC_KAFKA_BROKERS"); kafkaBrokers != "" {
		kafkaTopic := os.Getenv("CRONOS_CDC_KAFKA_TOPIC")
		if kafkaTopic == "" {
			kafkaTopic = "cronos-cdc"
		}
		brokers := strings.Split(kafkaBrokers, ",")
		for i := range brokers {
			brokers[i] = strings.TrimSpace(brokers[i])
		}
		cdcManager.RegisterSink(cdc.NewKafkaSink(brokers, kafkaTopic))
		slog.Info("CDC Kafka sink registered", "brokers", brokers, "topic", kafkaTopic)
	}
	if webhookURL := os.Getenv("CRONOS_CDC_WEBHOOK_URL"); webhookURL != "" {
		cdcManager.RegisterSink(cdc.NewWebhookSink(webhookURL))
		slog.Info("CDC webhook sink registered", "url", webhookURL)
	}

	// Initialize cross-region replicator
	crossRegionReplicator := replication.NewCrossRegionReplicator(replication.RegionID(cfg.NodeRegion))
	defer func() { _ = crossRegionReplicator.Close() }()

	// Initialize SLO recorder
	sloRecorder := slo.NewRecorder(slo.Window{
		Duration:     time.Minute,
		TargetP99:    500 * time.Millisecond,
		MaxErrorRate: 0.001,
	})
	sloRecorder.Start()
	defer sloRecorder.Stop()

	// Register SLO collector with Prometheus
	prometheus.MustRegister(sloRecorder.PrometheusCollector())

	if err := tracing.InitTracing(&tracing.Config{
		ServiceName:  "cronos-api-" + cfg.NodeID,
		Enabled:      cfg.TracingEnabled,
		ExporterType: cfg.TracingExporter,
		OTLPEndpoint: cfg.TracingOTLPEndpoint,
		SampleRatio:  cfg.TracingSampleRatio,
		OTLPInsecure: cfg.TracingInsecure,
	}); err != nil {
		slog.Warn("Failed to initialize tracing; continuing without tracing", "error", err)
	}
	defer func() {
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer shutdownCancel()
		if err := tracing.Shutdown(shutdownCtx); err != nil {
			slog.Warn("Tracing shutdown error", "error", err)
		}
	}()

	// Size Pebble to the memory limit: one block cache shared by every
	// partition's databases, and memtables that together take no more than
	// the cache does. Fixed sizes outgrew a small node's limit.
	pebbleMem := pebblemem.Plan(memoryLimit, cfg.PartitionCount)
	pebbleMem.Cache = pebble.NewCache(pebbleMem.CacheBytes)
	defer pebbleMem.Cache.Unref()
	pebbleMem.TableCache = pebble.NewTableCache(pebbleMem.Cache, max(runtime.GOMAXPROCS(0), 1), pebbleMem.TableCacheSize)
	defer pebbleMem.TableCache.Unref()
	slog.Info("Pebble memory", "cache_bytes", pebbleMem.CacheBytes,
		"table_cache_size", pebbleMem.TableCacheSize,
		"dedup_memtable_bytes", pebbleMem.MemTableSize(pebblemem.Dedup),
		"cold_memtable_bytes", pebbleMem.MemTableSize(pebblemem.Cold))

	// Without this a node built with cgo holds more after every scan of its
	// duplicate stores (see ReleaseFree).
	releaseCtx, stopReleasing := context.WithCancel(context.Background())
	defer stopReleasing()
	utils.GoSafe("release-free-memory", func() {
		ticker := time.NewTicker(time.Minute)
		defer ticker.Stop()
		for {
			select {
			case <-releaseCtx.Done():
				return
			case <-ticker.C:
				sysmem.ReleaseFree()
			}
		}
	})

	pm := partition.NewPartitionManagerWithCache(cfg.NodeID, cfg, pebbleMem)

	// Change data capture and replication to other regions read the change
	// feed of every partition: accepted events only, in log order, from the
	// partition's leader. Set before any partition exists, so that partitions
	// created later, which in a cluster is nearly all of them, have one too.
	//
	// Replication to other regions is experimental: it is asynchronous, drops
	// events when a region stays unreachable, and settles conflicts by last
	// write. It is refused outside --dev --experimental-features, not silently
	// left off, so that nobody believes a second region is being fed.
	remoteRegions := os.Getenv("CRONOS_REGIONS")
	if remoteRegions != "" && !cfg.ExperimentalFeatures {
		slog.Error("CRONOS_REGIONS is set, but replication to other regions is experimental; start with --dev --experimental-features or unset it")
		os.Exit(1)
	}
	crossRegion := remoteRegions != ""
	if cdcManager.HasSinks() || crossRegion {
		if cfg.EventLifecycle {
			slog.Error("event-lifecycle version 1 cannot be combined with CDC or cross-region change feeds")
			return 1
		}
		pm.SetChangeFeed(func(ctx context.Context, partitionID int32, events []*types.Event) error {
			if err := cdcManager.Deliver(ctx, partitionID, events); err != nil {
				return err
			}
			if crossRegion {
				for _, event := range events {
					// Not what arrived from another region: CrossRegionServer tags
					// those with source_region, and sending them back out would
					// bounce them between regions for ever.
					if event.GetMeta()["source_region"] == "" {
						crossRegionReplicator.ReplicateAsync(event)
					}
				}
			}
			return nil
		})
	}

	// Start disk pressure monitor
	diskMonitor := partition.NewDiskMonitor(cfg.DataDir, 0.85, func() {
		slog.Info("Disk pressure detected: triggering emergency compaction")
		for i := int32(0); i < int32(cfg.PartitionCount); i++ {
			if p, err := pm.GetInternalPartition(i); err == nil && p != nil {
				p.RunCompaction()
			}
		}
	})
	diskMonitor.Start()
	defer diskMonitor.Stop()
	// The ballast first: the guard then judges the disk with it in place.
	partition.EnsureBallast(cfg.DataDir, cfg.DiskBallastBytes)
	if err := partition.CheckStartSpace(cfg.DataDir, cfg.PartitionCount); err != nil {
		slog.Error("Not starting", "error", err)
		return 1
	}
	if cfg.MaxDiskUsage > 0 || cfg.MinFreeDiskBytes > 0 {
		diskGuard := partition.NewDiskGuard(cfg.DataDir, cfg.MaxDiskUsage)
		diskGuard.SetMinFree(cfg.MinFreeDiskBytes)
		diskGuard.Start()
		defer diskGuard.Stop()
		pm.SetDiskGuard(diskGuard)
	}

	// Start the backup scheduler: every partition's log, consumer state, dedup
	// store, dead-letter queue and epoch. Restore with `cronos-admin restore`.
	backupDir := cfg.BackupDir
	if backupDir == "" {
		backupDir = cfg.DataDir + "/backups"
	}
	backupScheduler := storage.NewCheckpointBackupScheduler(
		backupDir,
		cfg.BackupInterval,
		cfg.BackupRetention,
		pm.Backup,
	)
	if cfg.BackupInterval > 0 {
		backupScheduler.Start()
	} else {
		slog.Warn("Scheduled backups are off (--backup-interval=0)")
	}
	defer backupScheduler.Stop()

	// Start compliance retention enforcer
	retentionEnforcer := compliance.NewManagedEnforcer(cfg.DataDir, compliance.RetentionPolicy{
		MaxAge:       time.Duration(cfg.RetentionMaxAgeHours) * time.Hour,
		MaxSizeBytes: cfg.RetentionMaxSizeGB << 30,
	}, pm.RemoveRetainedSegment)
	retentionCtx, stopRetention := context.WithCancel(context.Background())
	retentionDone := make(chan struct{})
	defer stopRetention()
	utils.GoSafe("retention-enforcer", func() {
		defer close(retentionDone)
		ticker := time.NewTicker(1 * time.Hour)
		defer ticker.Stop()
		for {
			select {
			case <-retentionCtx.Done():
				return
			case <-ticker.C:
				if err := retentionEnforcer.Run(retentionCtx); err != nil {
					slog.Warn("Retention enforcement failed", "error", err)
				}
			}
		}
	})

	// Create cluster manager (if enabled)
	var clusterMgr *cluster.Manager
	if cfg.ClusterEnabled {
		// Use node-specific raft directory
		raftDir := cfg.RaftDir
		if raftDir == "./raft" || raftDir == "raft" {
			// Default raft dir - make it node-specific
			raftDir = cfg.DataDir + "/raft"
		}

		clusterConfig := &cluster.Config{
			EventLifecycle: cfg.EventLifecycle,
			NodeID:         cfg.NodeID,
			DataDir:        cfg.DataDir,
			GossipAddr:     cfg.ClusterGossipAddr,
			// Advertise the dedicated cluster gRPC address. This is where the
			// internal ReplicationService / RaftService are served, separate from
			// the public client-facing gRPC port. Clients are given ClientAddr
			// in partition metadata instead, when the node has one.
			GRPCAddr:                 cfg.ClusterGRPCAddr,
			ClientAddr:               cfg.AdvertiseGRPCAddr,
			RaftAddr:                 cfg.ClusterRaftAddr,
			RaftDir:                  raftDir,
			SeedNodes:                cfg.ClusterSeeds,
			Bootstrap:                cfg.ClusterBootstrap,
			VirtualNodes:             cfg.VirtualNodes,
			HeartbeatInterval:        cfg.HeartbeatInterval,
			FailureTimeout:           cfg.FailureTimeout,
			SuspectTimeout:           cfg.SuspectTimeout,
			PartitionCount:           cfg.PartitionCount,
			ReplicationFactor:        cfg.ReplicationFactor,
			MinInSyncReplicas:        cfg.MinInSyncReplicas,
			SnapshotCatchupThreshold: cfg.SnapshotCatchupThreshold,
			ExpectedNodes:            cfg.ClusterExpectedNodes,
			FormationWait:            cfg.ClusterFormationWait,
			Rack:                     cfg.NodeRack,
			Zone:                     cfg.NodeZone,
			Region:                   cfg.NodeRegion,
		}
		if cdcManager.HasSinks() || cfg.ExperimentalFeatures || cfg.ReplicationFactor < 2 || cfg.MinInSyncReplicas < cfg.ReplicationFactor/2+1 {
			// These nodes cannot host version 1 lifecycle data. Placement and
			// activation must see that restriction through membership too.
			clusterConfig.Capabilities = []string{cluster.CapabilityLifecycleRecords, cluster.CapabilityTermStart, cluster.CapabilitySchemaRegistry}
		}

		if cfg.ReplicationTLSEnabled {
			// Membership and Raft decide who belongs to the cluster and who
			// leads. They use the certificates of the replication channel, so
			// that all traffic between nodes is one trust domain.
			peerTLS := &replication.MTLSConfig{
				Enabled:  true,
				CAFile:   cfg.ReplicationTLSCAFile,
				CertFile: cfg.ReplicationTLSCertFile,
				KeyFile:  cfg.ReplicationTLSKeyFile,
			}
			serverTLS, tlsErr := replication.BuildServerTLSConfig(peerTLS)
			if tlsErr != nil {
				slog.Error("Failed to load the TLS certificates for membership and Raft", "error", tlsErr)
				os.Exit(1)
			}
			clientTLS, tlsErr := replication.BuildClientTLS(peerTLS)
			if tlsErr != nil {
				slog.Error("Failed to load the TLS certificates for membership and Raft", "error", tlsErr)
				os.Exit(1)
			}
			clusterConfig.ServerTLS, clusterConfig.ClientTLS = serverTLS, clientTLS.Config()
			clusterConfig.ClientTLSNow = clientTLS.Config
		}

		clusterMgr = cluster.NewManager(clusterConfig)
		// Wire partition state transfer hooks before starting cluster services.
		clusterMgr.SetPartitionAccessor(pm)
		// Position replies tell the cluster whether this node still takes
		// publishes for a partition, which a leadership handoff waits on.
		pm.SetWritableCheck(clusterMgr.IsPartitionWritable)
		// They also say how far this node has applied the cluster metadata:
		// it is not given a partition to lead before it would hear of it.
		pm.SetMetadataIndex(clusterMgr.MetadataIndex)
		// A replica that has missed message IDs asks the others for them.
		pm.SetOtherReplicas(clusterMgr.OtherReplicas)
		// Lifecycle and term-start records, in appends and in snapshots, are
		// taken only for partitions the cluster has committed to require the
		// format. This is set before the node joins: a copy made while it
		// joins is checked against it too, and was refused when the check
		// was put in place only afterwards.
		pm.SetLifecycleRequirement(clusterMgr.PartitionRequiresLifecycle)
		pm.SetTermStartRequirement(clusterMgr.PartitionRequiresTermStart)
		// The schema registry is a copy of the schemas the cluster metadata
		// log holds. Set before the start, so that it holds those the node
		// restores from its last snapshot before it serves any publish.
		clusterMgr.SetOnSchemaChange(api.SchemaChangeListener(schemaRegistry))
		if err := clusterMgr.Start(); err != nil {
			slog.Error("Failed to start cluster manager", "error", err)
			os.Exit(1)
		}

		// Join cluster if seeds provided
		if len(cfg.ClusterSeeds) > 0 {
			for _, seed := range cfg.ClusterSeeds {
				if err := clusterMgr.JoinCluster(seed); err != nil {
					slog.Warn("Failed to join cluster", "seed", seed, "error", err)
				} else {
					slog.Info("Joined cluster", "seed", seed)
					break
				}
			}
		}

		slog.Info("Cluster mode enabled", "gossip_addr", cfg.ClusterGossipAddr, "raft_addr", cfg.ClusterRaftAddr, "mutual_tls", cfg.ReplicationTLSEnabled)
	}

	// Create partitions.
	// In standalone mode: create all partitions locally.
	// In cluster mode: create only partition 0 for shared dedup/consumer group state;
	// remaining partitions are lazy-created on first write via GetPartitionForKey/Topic.
	partitionsToCreate := cfg.PartitionCount
	if cfg.ClusterEnabled {
		partitionsToCreate = 1
	}
	for i := int32(0); i < int32(partitionsToCreate); i++ {
		topic := fmt.Sprintf("partition-%d", i)
		// The cluster may already have created the partition while this node
		// was taking up its assignment, so an existing one is not an error.
		if _, err := pm.GetOrCreateInternalPartition(i, topic); err != nil {
			slog.Warn("Failed to create partition", "partition_id", i, "error", err)
			continue
		}
		if cfg.ClusterEnabled {
			// The handlers below are built on this partition's stores, so it
			// stays loaded even when the cluster assigns it to another node.
			pm.PinPartition(i)
		}
		if err := pm.StartPartition(i); err != nil {
			slog.Warn("Failed to start partition", "partition_id", i, "error", err)
		} else {
			slog.Info("Created and started partition", "partition_id", i)
		}
	}

	// Get any available partition for handler setup (dedup and consumer group are shared)
	var part *partition.Partition
	for i := int32(0); i < int32(cfg.PartitionCount); i++ {
		p, err := pm.GetInternalPartition(i)
		if err == nil && p != nil {
			part = p
			break
		}
	}
	if part == nil && !cfg.ClusterEnabled {
		slog.Error("Failed to get any partition")
		os.Exit(1)
	}

	// Create version gate for zero-downtime upgrades
	versionGate := api.NewVersionGate()

	// Create topic rate limiter if configured
	var topicRateLimiter *api.TopicRateLimiter
	if cfg.TopicRateLimitPerSecond > 0 && cfg.TopicRateLimitBurst > 0 {
		topicRateLimiter = api.NewTopicRateLimiter(cfg.TopicRateLimitPerSecond, cfg.TopicRateLimitBurst)
	}

	// Create gRPC server
	grpcConfig := api.DefaultConfig()
	grpcConfig.Address = cfg.GPRCAddress
	grpcConfig.ExperimentalFeatures = cfg.ExperimentalFeatures
	if cfg.TLSEnabled {
		grpcConfig.TLS = &api.TLSConfig{
			Enabled:    cfg.TLSEnabled,
			CAFile:     cfg.TLSCAFile,
			CertFile:   cfg.TLSCertFile,
			KeyFile:    cfg.TLSKeyFile,
			ClientAuth: cfg.TLSClientAuth,
		}
	}
	grpcConfig.Auth = authConfig
	grpcConfig.AuditLogger = auditLogger
	grpcConfig.VersionGate = versionGate
	grpcConfig.TopicRateLimiter = topicRateLimiter
	grpcConfig.SLORecorder = sloRecorder

	grpcServer, err := api.NewGRPCServer(grpcConfig)
	if err != nil {
		slog.Error("Failed to create gRPC server", "error", err)
		os.Exit(1)
	}

	// Create event service handler
	var eventHandler *api.EventServiceHandler
	if part != nil {
		eventHandler = api.NewEventServiceHandler(
			pm,
			part.DedupStore,
			part.ConsumerGroup,
		)
	} else {
		// Cluster mode - partition might be on another node
		eventHandler = api.NewEventServiceHandler(pm, nil, nil)
	}

	eventHandler.SetMaxScheduleAhead(cfg.MaxScheduleAhead)

	// Wire framework components into event handler
	if auditLogger != nil {
		eventHandler.SetAuditLogger(auditLogger)
	}
	if schemaRegistry != nil {
		eventHandler.SetSchemaRegistry(schemaRegistry)
	}
	if tenantAccountant != nil {
		eventHandler.SetTenantAccountant(tenantAccountant)
		pm.SetTenantAccountant(tenantAccountant)
	}

	// Wire cluster router for partition-aware request routing
	if clusterMgr != nil {
		eventHandler.SetClusterRouter(clusterMgr)
	}

	// Wire topic-level RBAC policy (nil when auth is disabled)
	if authConfig != nil {
		eventHandler.SetAuthPolicy(authConfig.Policy)
	}

	// Create consumer group service handler
	var consumerHandler *api.ConsumerGroupServiceHandler
	if part != nil {
		consumerHandler = api.NewConsumerGroupServiceHandler(part.ConsumerGroup)
		if authConfig != nil {
			consumerHandler.SetAuthPolicy(authConfig.Policy)
		}
	}

	// Create partition metadata service handler
	partitionHandler := api.NewPartitionServiceHandler(pm, clusterMgr, cfg.NodeID)
	partitionHandler.SetExperimentalFeatures(cfg.ExperimentalFeatures)
	// Enforce admin authorization on destructive partition RPCs (Compact,
	// RunRetention, SplitPartition) when auth is enabled.
	if authConfig != nil {
		partitionHandler.SetAuthPolicy(authConfig.Policy)
	}

	if cfg.ExperimentalFeatures {
		slog.Warn("Experimental transactions, online splitting and cross-region replication enabled; development use only")
		grpcServer.SetTransactionHandler(tx.NewHandler(pm))
	}

	// Cross-region replication is registered on the INTERNAL listener below, not
	// the public client port: it can inject/read arbitrary partition data, so it
	// must stay on the peer-authenticated internal plane.
	crossRegionServer := api.NewCrossRegionServer(pm)

	// Create dedicated internal cluster gRPC listener for ReplicationService and
	// RaftService. This keeps internal node traffic off the public client port
	// and lets replication use its own mTLS credentials.
	internalGRPCConfig := api.DefaultInternalConfig()
	internalGRPCConfig.Address = cfg.ClusterGRPCAddr
	if cfg.ReplicationTLSEnabled {
		internalGRPCConfig.TLS = &replication.MTLSConfig{
			Enabled:  cfg.ReplicationTLSEnabled,
			CAFile:   cfg.ReplicationTLSCAFile,
			CertFile: cfg.ReplicationTLSCertFile,
			KeyFile:  cfg.ReplicationTLSKeyFile,
		}
	}
	internalServer, err := api.NewInternalGRPCServer(internalGRPCConfig)
	if err != nil {
		slog.Error("Failed to create internal gRPC server", "error", err)
		os.Exit(1)
	}

	// Register internal replication and raft metadata services on the internal listener.
	replicationServer := api.NewReplicationServiceHandler(pm)
	internalServer.RegisterReplicationServer(replicationServer)
	if cfg.ExperimentalFeatures {
		internalServer.RegisterCrossRegionServer(crossRegionServer)
	}
	// In a cluster that runs Raft, schema changes are committed to the
	// cluster metadata log, which every node's registry copies. Other nodes
	// pass theirs on to the Raft leader over the internal listener.
	var clusterSchemas *api.ClusterSchemas
	if clusterMgr != nil && clusterMgr.ReplicatesSchemas() {
		clusterSchemas = api.NewClusterSchemas(clusterMgr, schemaRegistry, cfg.NodeID)
	}
	if clusterMgr != nil {
		raftServer := api.NewRaftServiceHandler(clusterMgr, cfg.NodeID)
		if clusterSchemas != nil {
			raftServer.SetSchemas(clusterSchemas)
		}
		internalServer.RegisterRaftServer(raftServer)
	}

	// Construct the operator-facing AdminService handler. The handler is
	// served on the public listener alongside EventService / PartitionService
	// and reuses the existing auth config. authConfig is nil when auth is
	// disabled (--dev), in which case the handler treats admin RPCs as
	// permitted (mirroring the rest of the auth interceptor behavior).
	adminHandler := api.NewAdminServiceHandler(pm, clusterMgr, authConfig, cfg.NodeID, cfg.DataDir, schemaRegistry, tenantAccountant)
	if clusterSchemas != nil {
		adminHandler.SetSchemaWriter(clusterSchemas)
	}

	// Register services
	grpcServer.RegisterServices(eventHandler, consumerHandler, partitionHandler, adminHandler)

	// Load remote regions from environment
	if remoteRegions != "" {
		for r := range strings.SplitSeq(remoteRegions, ",") {
			parts := strings.SplitN(strings.TrimSpace(r), "=", 2)
			if len(parts) == 2 {
				crossRegionReplicator.AddRegion(&replication.RegionConnection{
					RegionID: replication.RegionID(parts[0]),
					Endpoint: parts[1],
				})
			}
		}
	}

	// Start gRPC server
	slog.Info("Starting gRPC server", "address", cfg.GPRCAddress)
	if err := grpcServer.Start(); err != nil {
		slog.Error("Failed to start gRPC server", "error", err)
		os.Exit(1)
	}

	// Propagate unexpected gRPC server exits as fatal.
	utils.GoSafe("grpc-serve-monitor", func() {
		if err := <-grpcServer.ServeError(); err != nil {
			slog.Error("gRPC server exited unexpectedly", "error", err)
			os.Exit(1)
		}
	})

	// Start internal gRPC server.
	slog.Info("Starting internal gRPC server", "address", cfg.ClusterGRPCAddr)
	if err := internalServer.Start(); err != nil {
		slog.Error("Failed to start internal gRPC server", "error", err)
		os.Exit(1)
	}

	// Propagate unexpected internal gRPC server exits as fatal.
	utils.GoSafe("internal-grpc-serve-monitor", func() {
		if err := <-internalServer.ServeError(); err != nil {
			slog.Error("Internal gRPC server exited unexpectedly", "error", err)
			os.Exit(1)
		}
	})

	// Health check endpoint with cluster status
	mux := http.NewServeMux()

	healthChecker := api.NewHealthChecker(cfg, pm, clusterMgr)
	healthChecker.Register(mux)

	// Admin dashboard SPA + JSON proxy. Same *http.ServeMux as
	// /health and /metrics; no new listener. Reuses the same
	// authConfig the gRPC service uses, so dev mode bypasses auth
	// and production deployments with auth enabled require
	// Subject.Admin=true via Bearer token.
	webHandler := api.NewWebHandler(adminHandler, authConfig)
	webHandler.Register(mux)

	mux.Handle("/metrics", promhttp.Handler())

	healthServer := &http.Server{
		Addr:    cfg.HTTPAddress,
		Handler: mux,
		// Bound request phases so the admin/health/metrics plane cannot be held
		// open by a slow client (Slowloris). Without these, the server had no
		// read/write deadlines at all.
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	if cfg.HTTPTLSEnabled {
		httpTLS, err := api.BuildHTTPTLSConfig(cfg.TLSCertFile, cfg.TLSKeyFile)
		if err != nil {
			slog.Error("Failed to load the TLS certificate for the HTTP port", "error", err)
			os.Exit(1)
		}
		healthServer.TLSConfig = httpTLS
	}

	healthErr := make(chan error, 1)
	utils.GoSafe("health-server", func() {
		slog.Info("Starting health check server", "address", cfg.HTTPAddress, "tls", cfg.HTTPTLSEnabled)
		serve := healthServer.ListenAndServe
		if cfg.HTTPTLSEnabled {
			// The certificate comes from the TLS configuration, which reads
			// it again when its files change.
			serve = func() error { return healthServer.ListenAndServeTLS("", "") }
		}
		if err := serve(); err != nil && err != http.ErrServerClosed {
			healthErr <- err
		}
	})

	// Fail fast if the health server cannot bind or starts serving errors.
	utils.GoSafe("health-start-monitor", func() {
		if err := <-healthErr; err != nil {
			slog.Error("Health server failed", "error", err)
			os.Exit(1)
		}
	})

	// Start auto-scaler with real system metrics
	autoScaler := cluster.NewAutoScaler(cluster.NewSystemMetrics(cfg.DataDir))
	autoScaler.Start()
	defer autoScaler.Stop()

	// Setup signal handling for graceful shutdown
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Schemas this node held in its own files, as every node did before
	// schemas were replicated, are imported into the cluster's.
	if clusterSchemas != nil {
		clusterSchemas.Start(ctx)
	}

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	// Print stats periodically using config interval
	statsPrintInterval := cfg.StatsPrintInterval
	if statsPrintInterval == 0 {
		statsPrintInterval = 30 * time.Second
	}

	utils.GoSafe("stats-printer", func() {
		ticker := time.NewTicker(statsPrintInterval)
		defer ticker.Stop()

		// To keep the stats loop O(1) regardless of partition count, we sample
		// a fixed window of partitions each tick and rotate the window.
		const sampleSize int32 = 16
		partitionCount := int32(cfg.PartitionCount)
		window := sampleSize
		if partitionCount < window {
			window = partitionCount
		}
		var offset int32

		for {
			select {
			case <-ticker.C:
				// Refresh low-frequency gauges on the same interval as stats logging.
				sampled := 0
				for j := int32(0); j < window; j++ {
					i := (offset + j) % partitionCount
					p, err := pm.GetInternalPartition(i)
					if err != nil || p == nil {
						continue
					}
					sampled++

					partitionLabel := strconv.FormatInt(int64(i), 10)

					if p.Scheduler != nil {
						schedulerStats := p.Scheduler.GetStats()
						metrics.SetTimingWheelMetrics(partitionLabel, schedulerStats.ActiveTimers, int64(schedulerStats.OverflowLevel))
					}

					if p.Wal != nil {
						activeSegmentSize := int64(0)
						if activeSegment := p.Wal.GetActiveSegment(); activeSegment != nil {
							activeSegmentSize = activeSegment.GetSize()
						}
						metrics.SetWALMetrics(partitionLabel, len(p.Wal.GetSegments()), activeSegmentSize, p.Wal.GetHighWatermark())
						metrics.SetLogStart(partitionLabel, p.Wal.GetFirstOffset())
						if exported, feeding := p.ChangeFeedPosition(); feeding {
							metrics.SetChangeFeedOffset(partitionLabel, exported)
						}
					}

					if p.DedupStore != nil {
						if dedupStats, err := p.DedupStore.Counters(); err == nil && dedupStats != nil {
							falsePositiveRate := 0.0
							totalBloomPositives := dedupStats.BloomHits + dedupStats.BloomFalsePositives
							if totalBloomPositives > 0 {
								falsePositiveRate = float64(dedupStats.BloomFalsePositives) / float64(totalBloomPositives)
							}
							metrics.SetDedupMetrics(partitionLabel, dedupStats.BloomMemoryBytes, falsePositiveRate, dedupStats.PebbleHits)
						}
					}

					if p.Dispatcher != nil {
						dispatcherStats := p.Dispatcher.GetStats()
						workerQueueDepth := int64(0)
						if p.Worker != nil {
							workerQueueDepth = p.Worker.GetStats().QueueLength
						}
						metrics.SetDeliveryMetrics(partitionLabel, dispatcherStats.ActiveDeliveries, dispatcherStats.CreditsInUse, workerQueueDepth)
					}

					if p.DLQ != nil {
						metrics.SetDeadLetters(partitionLabel, p.DLQ.Count())
					}

					if p.ConsumerGroup != nil && p.Wal != nil {
						for _, deleted := range p.ConsumerGroup.DeletedGroups() {
							if p.ConsumerGroup.GroupDeleted(deleted.GetGroupId()) {
								metrics.DeleteConsumerGroupMetrics(deleted.GetGroupId(), partitionLabel)
							}
						}
						for _, group := range p.ConsumerGroup.ListGroups() {
							for _, part := range group.Partitions {
								lag := p.ConsumerLag(group.CommittedOffsets[part])
								metrics.SetConsumerGroupMetrics(group.GroupID, strconv.FormatInt(int64(part), 10), lag, len(group.Members))
							}
						}
					}
				}

				offset = (offset + window) % partitionCount

				stats := pm.GetStats()
				slog.Info("Stats", "stats", stats, "sampled_partitions", sampled)
				if cfg.ClusterEnabled && clusterMgr != nil {
					clusterStats := clusterMgr.GetStats()
					metrics.SetClusterMetrics(
						int64(clusterStats.TotalNodes),
						int64(clusterStats.AliveNodes),
						int64(clusterStats.NumPartitions),
						int64(clusterStats.LeaderPartitions),
					)
					slog.Info("Cluster Stats", "stats", clusterStats)
				} else {
					metrics.SetClusterMetrics(1, 1, stats.TotalPartitions, stats.LeaderPartitions)
				}
			case <-ctx.Done():
				return
			}
		}
	})

	// Wait for a shutdown signal, or for a partition's log to fail. A failed
	// log takes no more writes and its disk cannot be trusted until it is read
	// again, so the node stops: it is restarted, reopens its logs from what the
	// disk holds, and meanwhile other replicas lead its partitions.
	exitCode := 0
	select {
	case <-sigChan:
	case <-storage.LogFailed():
		slog.Error("A partition's log failed after a write to disk failed; stopping the node so that it restarts and recovers its logs from disk",
			"node_id", cfg.NodeID)
		exitCode = 1
	}
	slog.Info("Shutting down...", "node_id", cfg.NodeID)
	cancel() // Stop background tasks (stats, etc.)

	// Create an overall shutdown context with generous timeout
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer shutdownCancel()

	shutdownDone := make(chan struct{})
	utils.GoSafe("shutdown", func() {
		defer close(shutdownDone)

		// 1. Hand the partitions this node leads to other nodes, while it
		// still serves: clients are held up only for as long as that takes.
		if clusterMgr != nil {
			slog.Info("Shutdown phase 1: Handing over leadership...")
			stepDownCtx, stepDownCancel := context.WithTimeout(shutdownCtx, 12*time.Second)
			clusterMgr.StepDown(stepDownCtx)
			stepDownCancel()
		}

		// 2. Stop accepting NEW requests, end the open streams and wait for
		// the requests under way
		slog.Info("Shutdown phase 2: Draining incoming requests...")
		grpcDrainCtx, grpcDrainCancel := context.WithTimeout(shutdownCtx, 10*time.Second)
		defer grpcDrainCancel()
		grpcServer.GracefulStopWithTimeout(grpcDrainCtx)     // stop accepting new public gRPC connections
		internalServer.GracefulStopWithTimeout(grpcDrainCtx) // stop accepting new internal cluster connections

		// 3. Shutdown health server to stop new HTTP health checks
		healthShutdownCtx, healthShutdownCancel := context.WithTimeout(shutdownCtx, 5*time.Second)
		defer healthShutdownCancel()
		if err := healthServer.Shutdown(healthShutdownCtx); err != nil {
			slog.Warn("Health server shutdown error", "error", err)
		}

		// 4. Stop all partitions gracefully (drains in-flight deliveries, flushes WAL)
		stopRetention()
		<-retentionDone
		backupScheduler.Stop() // wait for checkpoint readers before closing WALs
		slog.Info("Shutdown phase 3: Stopping partitions (draining deliveries, flushing WAL)...")
		if err := pm.Close(); err != nil {
			slog.Error("Failed to cleanly stop all partitions", "error", err)
		}

		// 5. Shutdown cluster manager
		if clusterMgr != nil {
			slog.Info("Shutdown phase 4: Stopping cluster manager...")
			if err := clusterMgr.Stop(); err != nil {
				slog.Error("Failed to stop cluster manager", "error", err)
			}
		}

		// 6. Final WAL flush for all partitions (extra safety)
		slog.Info("Shutdown phase 5: Final WAL flush...")
		for i := int32(0); i < int32(cfg.PartitionCount); i++ {
			p, err := pm.GetInternalPartition(i)
			if err != nil || p == nil || p.Wal == nil {
				continue
			}
			if err := p.Wal.Flush(); err != nil {
				slog.Warn("Final WAL flush failed", "partition", i, "error", err)
			}
		}

		slog.Info("Shutdown complete", "node_id", cfg.NodeID)
	})

	// Wait for shutdown or timeout
	select {
	case <-shutdownDone:
		slog.Info("Graceful shutdown completed successfully")
	case <-shutdownCtx.Done():
		slog.Error("Shutdown timed out after 60s, forcing exit")
		// Force stop gRPC if still running
		grpcServer.Stop()
		internalServer.Stop()
	}
	return exitCode
}
