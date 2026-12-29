// Command cronos-admin (package main) is the CronosDB administrative CLI.
//
// It dials a node over gRPC (optional TLS/mTLS and JWT) and exposes cobra
// subcommands for partitions, consumer groups, cluster status, debug publish,
// JWT generation, and AdminService operator RPCs.
package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/internal/auth"
	"github.com/jatin711-debug/cronos_db_golang/internal/storage"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"github.com/spf13/cobra"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
)

// CLI flags and shared gRPC clients used by subcommands after dial.
var (
	// serverAddr is the target node gRPC address (--server).
	serverAddr string
	// tlsEnabled enables TLS for the client connection (--tls).
	tlsEnabled bool
	// tlsCAFile is an optional CA PEM path for server verification.
	tlsCAFile string
	// tlsCertFile is an optional client certificate path for mTLS.
	tlsCertFile string
	// tlsKeyFile is an optional client private key path for mTLS.
	tlsKeyFile string
	// tlsSkipVerify disables server certificate verification (dev only).
	tlsSkipVerify bool
	// jwtToken is the Bearer token attached to every RPC when set.
	jwtToken string
	// client is the EventService client after dial.
	client types.EventServiceClient
	// partClient is the PartitionService client after dial.
	partClient types.PartitionServiceClient
	// cgClient is the ConsumerGroupService client after dial.
	cgClient types.ConsumerGroupServiceClient
	// adminClient is the AdminService client after dial.
	adminClient types.AdminServiceClient
	// raftClient is the client of the service the nodes use with each other,
	// for the commands that are asked on that port.
	raftClient types.RaftServiceClient
)

func main() {
	rootCmd := &cobra.Command{
		Use:   "cronos-admin",
		Short: "CronosDB administrative CLI",
		PersistentPreRunE: func(cmd *cobra.Command, args []string) error {
			return dial()
		},
		PersistentPostRunE: func(cmd *cobra.Command, args []string) error {
			return closeConn()
		},
	}
	rootCmd.PersistentFlags().StringVarP(&serverAddr, "server", "s", "localhost:9000", "CronosDB server gRPC address")
	rootCmd.PersistentFlags().BoolVar(&tlsEnabled, "tls", false, "Enable TLS for gRPC connection")
	rootCmd.PersistentFlags().StringVar(&tlsCAFile, "tls-ca", "", "Path to CA certificate file")
	rootCmd.PersistentFlags().StringVar(&tlsCertFile, "tls-cert", "", "Path to client TLS certificate file (mTLS)")
	rootCmd.PersistentFlags().StringVar(&tlsKeyFile, "tls-key", "", "Path to client TLS private key file (mTLS)")
	rootCmd.PersistentFlags().BoolVar(&tlsSkipVerify, "tls-skip-verify", false, "Skip server certificate verification (development only)")
	rootCmd.PersistentFlags().StringVar(&jwtToken, "jwt-token", "", "Bearer token for authenticated RPCs (sent as `authorization: Bearer <token>` metadata)")

	rootCmd.AddCommand(
		partitionCmd(),
		consumerCmd(),
		deadLettersCmd(),
		clusterCmd(),
		adminCmd(),
		schemaCmd(),
		debugCmd(),
		generateTokenCmd(),
		restoreCmd(),
		checkLogCmd(),
	)

	if err := rootCmd.Execute(); err != nil {
		os.Exit(1)
	}
}

// dial connects to the CronosDB node, attaching the bearer token (if
// --jwt-token is set) as `authorization: Bearer <token>` metadata on
// every unary and streaming RPC via small client interceptors. Admin RPCs
// require Subject.Admin=true; the token is what carries the subject claim.
func dial() error {
	conn, err := connect(serverAddr)
	if err != nil {
		return err
	}
	client = types.NewEventServiceClient(conn)
	partClient = types.NewPartitionServiceClient(conn)
	cgClient = types.NewConsumerGroupServiceClient(conn)
	adminClient = types.NewAdminServiceClient(conn)
	raftClient = types.NewRaftServiceClient(conn)
	return nil
}

// maxResponseBytes is how large an answer the commands take. It is as much as a
// node sends (GRPCConfig.MaxSendMsgSize).
const maxResponseBytes = 16 << 20

// connect opens a connection to a node with the credentials the command was
// given.
func connect(address string) (*grpc.ClientConn, error) {
	var creds credentials.TransportCredentials
	if tlsEnabled {
		tlsCfg := &tls.Config{
			InsecureSkipVerify: tlsSkipVerify,
			MinVersion:         tls.VersionTLS12,
		}
		if tlsCAFile != "" {
			caPEM, err := os.ReadFile(tlsCAFile)
			if err != nil {
				return nil, fmt.Errorf("read CA cert: %w", err)
			}
			roots := x509.NewCertPool()
			if !roots.AppendCertsFromPEM(caPEM) {
				return nil, fmt.Errorf("parse CA cert: no certificates loaded")
			}
			tlsCfg.RootCAs = roots
		}
		if tlsCertFile != "" && tlsKeyFile != "" {
			cert, err := tls.LoadX509KeyPair(tlsCertFile, tlsKeyFile)
			if err != nil {
				return nil, fmt.Errorf("load client cert/key: %w", err)
			}
			tlsCfg.Certificates = []tls.Certificate{cert}
		}
		creds = credentials.NewTLS(tlsCfg)
	} else {
		creds = insecure.NewCredentials()
	}

	opts := []grpc.DialOption{
		grpc.WithTransportCredentials(creds),
		// As much as a node sends. gRPC takes 4 MiB unless told otherwise, and a
		// dead letter with its payload can be larger.
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(maxResponseBytes)),
	}
	if jwtToken != "" {
		opts = append(opts,
			grpc.WithUnaryInterceptor(bearerUnaryInterceptor(jwtToken)),
			grpc.WithStreamInterceptor(bearerStreamInterceptor(jwtToken)),
		)
	}

	conn, err := grpc.NewClient(address, opts...)
	if err != nil {
		return nil, fmt.Errorf("dial %s: %w", address, err)
	}
	return conn, nil
}

// bearerUnaryInterceptor attaches `authorization: Bearer <token>` to the
// outgoing metadata of every unary RPC.
func bearerUnaryInterceptor(token string) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply interface{}, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+token)
		return invoker(ctx, method, req, reply, cc, opts...)
	}
}

// bearerStreamInterceptor attaches `authorization: Bearer <token>` to the
// outgoing metadata of every streaming RPC.
func bearerStreamInterceptor(token string) grpc.StreamClientInterceptor {
	return func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+token)
		return streamer(ctx, desc, cc, method, opts...)
	}
}

// closeConn is a no-op placeholder; gRPC clients share a connection that is
// process-scoped for this simple CLI.
func closeConn() error {
	// Connection is shared across clients; no direct close on clients needed in this simple impl
	return nil
}

// partitionCmd groups partition list/info/WAL status subcommands.
func partitionCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "partition",
		Short: "Partition management commands",
	}

	listCmd := &cobra.Command{
		Use:   "list",
		Short: "List partitions",
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			resp, err := partClient.ListPartitions(ctx, &types.ListPartitionsRequest{})
			if err != nil {
				return err
			}
			for _, p := range resp.Partitions {
				fmt.Printf("partition-%d topic=%s leader=%s watermark=%d\n", p.GetPartitionId(), p.GetTopic(), p.GetLeaderId(), p.GetHighWatermark())
			}
			return nil
		},
	}

	infoCmd := &cobra.Command{
		Use:   "info [partition-id]",
		Short: "Get partition info",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			id, err := strconv.ParseInt(args[0], 10, 32)
			if err != nil {
				return err
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			resp, err := partClient.GetPartition(ctx, &types.GetPartitionRequest{PartitionId: int32(id)})
			if err != nil {
				return err
			}
			b, _ := json.MarshalIndent(resp, "", "  ")
			fmt.Println(string(b))
			return nil
		},
	}

	walCmd := &cobra.Command{
		Use:   "wal [partition-id]",
		Short: "Get WAL status",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			id, err := strconv.ParseInt(args[0], 10, 32)
			if err != nil {
				return err
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			resp, err := partClient.GetWALStatus(ctx, &types.GetWALStatusRequest{PartitionId: int32(id)})
			if err != nil {
				return err
			}
			fmt.Printf("LastOffset: %d\nSegmentFiles: %d\nTotalSize: %d\n", resp.GetLastOffset(), len(resp.GetSegmentFiles()), resp.GetTotalSizeBytes())
			return nil
		},
	}

	cmd.AddCommand(listCmd, infoCmd, walCmd)
	return cmd
}

// consumerCmd groups consumer-group lag, list and delete subcommands.
func consumerCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "consumer",
		Short: "Consumer group commands",
	}

	lagCmd := &cobra.Command{
		Use:   "lag [group-id]",
		Short: "Show consumer group lag (approximate)",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			resp, err := cgClient.GetConsumerGroup(ctx, &types.GetConsumerGroupRequest{GroupId: args[0]})
			if err != nil {
				return err
			}
			fmt.Printf("Group: %s\nTopic: %s\nPartitions: %v\n", resp.GetGroupId(), resp.GetTopic(), resp.GetPartitions())
			for pid, off := range resp.GetCommittedOffsets() {
				fmt.Printf("  Partition %d -> Offset %d\n", pid, off)
			}
			return nil
		},
	}

	listGroupsCmd := &cobra.Command{
		Use:   "list",
		Short: "List consumer groups",
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			resp, err := cgClient.ListConsumerGroups(ctx, &types.ListConsumerGroupsRequest{})
			if err != nil {
				return err
			}
			for _, g := range resp.Groups {
				fmt.Printf("%s topic=%s partitions=%v\n", g.GetGroupId(), g.GetTopic(), g.GetPartitions())
			}
			return nil
		},
	}

	cmd.AddCommand(lagCmd, listGroupsCmd, consumerDeleteCmd())
	return cmd
}

// clusterCmd groups cluster status helpers.
func clusterCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "cluster",
		Short: "Cluster commands",
	}

	statusCmd := &cobra.Command{
		Use:   "status",
		Short: "Show cluster status: nodes, partition leaders and replicas (same as admin topology)",
		RunE:  adminTopologyCmd().RunE,
	}

	votersCmd := &cobra.Command{
		Use:   "voters",
		Short: "List the nodes that count towards a majority in Raft, as the node asked has them",
		Long: `List the nodes that count towards a majority in Raft.

Ask a node on the port the nodes use with each other (--cluster-grpc-addr),
with the cluster's certificates:

  cronos-admin cluster voters --server node-1:7947 --tls \
    --tls-ca ca.crt --tls-cert tls.crt --tls-key tls.key`,
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			resp, err := raftClient.Status(ctx, &types.RaftStatusRequest{})
			if err != nil {
				return err
			}
			role := "does not coordinate the cluster"
			if resp.GetIsLeader() {
				role = "coordinates the cluster"
			}
			fmt.Printf("Node %s %s (term %d).\n", resp.GetNodeId(), role, resp.GetTerm())
			fmt.Printf("%d nodes count towards a majority:\n", len(resp.GetPeers()))
			for _, peer := range resp.GetPeers() {
				fmt.Printf("  %s\n", peer)
			}
			return nil
		},
	}

	removeNodeCmd := &cobra.Command{
		Use:   "remove-node [node-id]",
		Short: "Remove a node that is gone for good from the cluster",
		Long: `Remove a node that is gone for good from the cluster.

A node that dies stays a member until it is removed, and keeps counting
towards what a majority is. Remove a node that will not come back, after
its replacement has joined: a cluster of three that gets a fourth node in
place of a dead one needs three of four until the dead one is removed.

The node must not be running: one that runs joins again. Any node can be
asked, on the port the nodes use with each other (--cluster-grpc-addr),
with the cluster's certificates:

  cronos-admin cluster remove-node node-3 --server node-1:7947 --tls \
    --tls-ca ca.crt --tls-cert tls.crt --tls-key tls.key`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			resp, err := raftClient.Leave(ctx, &types.RaftLeaveRequest{NodeId: args[0]})
			if err != nil {
				return err
			}
			if !resp.GetSuccess() {
				return fmt.Errorf("node %s was not removed: %s", args[0], resp.GetError())
			}
			fmt.Printf("Node %s was removed from the cluster.\n", args[0])
			return nil
		},
	}

	cmd.AddCommand(statusCmd, votersCmd, removeNodeCmd)
	return cmd
}

// debugCmd groups ad-hoc debug helpers such as single-event publish.
func debugCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "debug",
		Short: "Debug commands",
	}

	publishCmd := &cobra.Command{
		Use:   "publish [topic] [payload]",
		Short: "Publish a single test event",
		Args:  cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			resp, err := client.Publish(ctx, &types.PublishRequest{
				Event: &types.Event{
					MessageId:  fmt.Sprintf("admin-%d", time.Now().UnixNano()),
					ScheduleTs: time.Now().Add(5 * time.Second).UnixMilli(),
					Payload:    []byte(args[1]),
					Topic:      args[0],
				},
			})
			if err != nil {
				return err
			}
			if !resp.GetSuccess() {
				return fmt.Errorf("the event was not published: %s", resp.GetError())
			}
			fmt.Printf("Published: success=%v offset=%d partition=%d\n", resp.Success, resp.Offset, resp.PartitionId)
			return nil
		},
	}

	cmd.AddCommand(publishCmd)
	return cmd
}

// restoreCmd restores a backup into the data directory of a stopped node. It
// works on files only and never contacts a server.
func restoreCmd() *cobra.Command {
	var backupDir, dataDir, keyFile string
	cmd := &cobra.Command{
		Use:   "restore",
		Short: "Restore a backup into an empty data directory (run with the node stopped)",
		Long: "Copies one backup generation (a backups/backup-* directory) into a data\n" +
			"directory, checking every file against the backup's manifest. The data\n" +
			"directory must not already hold the partitions being restored. Start the\n" +
			"node on it afterwards; timers are rebuilt from the restored log.\n\n" +
			"A backup of an encrypted log is restored as ciphertext and holds no key:\n" +
			"the node needs the key the backup was taken with. Pass that key with\n" +
			"--encryption-key-file to have it checked before anything is restored.",
		RunE: func(cmd *cobra.Command, args []string) error {
			manifest, err := storage.RestoreBackup(backupDir, dataDir, storage.RestoreOptions{EncryptionKeyFile: keyFile})
			if err != nil {
				return err
			}
			fmt.Printf("Restored backup taken %s into %s\n", manifest.Created.Format(time.RFC3339), dataDir)
			if !manifest.CutAt.IsZero() {
				fmt.Printf("  every partition log is as of %s\n", manifest.CutAt.Format(time.RFC3339Nano))
			}
			for _, partition := range manifest.Partitions {
				fmt.Printf("  partition %d: log through offset %d, %d files (%s)\n",
					partition.PartitionID, partition.LastOffset, len(partition.Files), strings.Join(append([]string{"log"}, partition.Components...), ", "))
			}
			switch {
			case manifest.Encryption == nil:
			case keyFile != "":
				fmt.Println("  the logs are encrypted; the given key matches")
			default:
				fmt.Printf("  the logs are encrypted: start the node with the key whose check value is %s (not verified here; pass --encryption-key-file to check)\n", manifest.Encryption.KeyCheck)
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&backupDir, "from", "", "Backup directory to restore (contains backup.json)")
	cmd.Flags().StringVar(&dataDir, "data-dir", "", "Data directory to restore into")
	cmd.Flags().StringVar(&keyFile, "encryption-key-file", "", "Master key of an encrypted backup, checked before restoring")
	_ = cmd.MarkFlagRequired("from")
	_ = cmd.MarkFlagRequired("data-dir")
	return cmd
}

// checkLogCmd reads the partition logs of a stopped node and reports where
// they are damaged. It works on files only and never contacts a server.
func checkLogCmd() *cobra.Command {
	var dataDir, keyFile string
	var partitionID int
	var repair bool
	cmd := &cobra.Command{
		Use:   "check-log",
		Short: "Check the partition logs of a stopped node for damage, and optionally cut it out",
		Long: "Reads every record of every log segment under a data directory and reports\n" +
			"what each partition's log holds and where bytes are not valid records.\n\n" +
			"Such bytes at the end of a log are what a crash leaves behind; a node cuts\n" +
			"them off by itself when it starts. Anywhere else they are damage, and a\n" +
			"node refuses to open that partition. What to do then depends on whether\n" +
			"the partition has other replicas:\n\n" +
			"  In a cluster, remove the partition's directory (partitions/<id>) while\n" +
			"  the node is stopped. The node rejoins the partition with nothing and the\n" +
			"  leader fills it again. Nothing is lost.\n\n" +
			"  Without another replica, restore a backup, or run this command with\n" +
			"  --repair --partition <id>. That cuts the damaged segment after its last\n" +
			"  valid record. The events it reports as unreadable are given up: they are\n" +
			"  not delivered and cannot be replayed.\n\n" +
			"Run it with the node stopped.",
		RunE: func(cmd *cobra.Command, args []string) error {
			if repair && partitionID < 0 {
				return fmt.Errorf("--repair needs --partition: it gives up events, one partition at a time")
			}
			var key []byte
			if keyFile != "" {
				loaded, err := storage.LoadMasterKey(keyFile)
				if err != nil {
					return err
				}
				key = loaded
			}
			entries, err := os.ReadDir(filepath.Join(dataDir, "partitions"))
			if err != nil {
				return fmt.Errorf("read partitions of %s: %w", dataDir, err)
			}
			var ids []int
			for _, entry := range entries {
				if id, err := strconv.Atoi(entry.Name()); err == nil && entry.IsDir() && (partitionID < 0 || id == partitionID) {
					ids = append(ids, id)
				}
			}
			sort.Ints(ids)
			if len(ids) == 0 {
				return fmt.Errorf("no matching partition under %s", filepath.Join(dataDir, "partitions"))
			}

			damaged := 0
			for _, id := range ids {
				var cipher *storage.SegmentCipher
				if key != nil {
					if cipher, err = storage.NewSegmentCipher(key, int32(id)); err != nil {
						return err
					}
				}
				check, err := storage.CheckLog(filepath.Join(dataDir, "partitions", strconv.Itoa(id)), cipher, repair)
				if err != nil {
					return fmt.Errorf("partition %d: %w", id, err)
				}
				if check.Events == 0 {
					fmt.Printf("partition %d: empty, %d segment files\n", id, check.Segments)
				} else {
					fmt.Printf("partition %d: %d events at offsets %d to %d in %d segment files\n", id, check.Events, check.FirstOffset, check.LastOffset, check.Segments)
				}
				for _, damage := range check.Damage {
					switch {
					case damage.EndOfLog:
						fmt.Printf("  %s: %s at byte %d, after the last event (offset %d). An interrupted write; the node cuts it off when it starts.\n",
							damage.Segment, damage.Found, damage.Position, damage.AfterOffset)
					case damage.Repaired:
						if damage.NextOffset < 0 {
							fmt.Printf("  %s: REPAIRED. It held %s at byte %d. Records from offset %d onward in this segment were given up; the last offset is unknown.\n",
								damage.Segment, damage.Found, damage.Position, damage.AfterOffset+1)
							break
						}
						fmt.Printf("  %s: REPAIRED. It held %s at byte %d. Offsets %d to %d are given up.\n",
							damage.Segment, damage.Found, damage.Position, damage.AfterOffset+1, damage.NextOffset-1)
					default:
						damaged++
						if damage.NextOffset < 0 {
							fmt.Printf("  %s: DAMAGED. It holds %s at byte %d. Records from offset %d onward in this segment cannot be read or would be discarded by repair; the last offset is unknown.\n",
								damage.Segment, damage.Found, damage.Position, damage.AfterOffset+1)
							break
						}
						fmt.Printf("  %s: DAMAGED. It holds %s at byte %d. Offsets %d to %d cannot be read.\n",
							damage.Segment, damage.Found, damage.Position, damage.AfterOffset+1, damage.NextOffset-1)
					}
				}
			}
			if damaged > 0 {
				return fmt.Errorf("%d damaged segments; the node will not open their partitions (see --help for how to repair)", damaged)
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&dataDir, "data-dir", "", "Data directory of the stopped node")
	cmd.Flags().IntVar(&partitionID, "partition", -1, "Check only this partition (required with --repair)")
	cmd.Flags().StringVar(&keyFile, "encryption-key-file", "", "Master key, when the logs are encrypted")
	cmd.Flags().BoolVar(&repair, "repair", false, "Cut damaged segments after their last valid record, giving up the events that cannot be read")
	_ = cmd.MarkFlagRequired("data-dir")
	return cmd
}

// generateTokenCmd issues an HS256 JWT for testing/CLI auth.
func generateTokenCmd() *cobra.Command {
	var secret string
	var subject string
	var ttl time.Duration

	cmd := &cobra.Command{
		Use:   "generate-token",
		Short: "Generate a JWT token for testing",
		RunE: func(cmd *cobra.Command, args []string) error {
			if secret == "" {
				return fmt.Errorf("--secret is required")
			}
			token, err := auth.GenerateToken(subject, []byte(secret), ttl)
			if err != nil {
				return err
			}
			fmt.Println(token)
			return nil
		},
	}
	cmd.Flags().StringVar(&secret, "secret", "", "HMAC secret")
	cmd.Flags().StringVar(&subject, "subject", "admin", "Token subject")
	cmd.Flags().DurationVar(&ttl, "ttl", 24*time.Hour, "Token TTL")
	return cmd
}

// ---------------------------------------------------------------------------
// adminCmd — operator-facing subcommand group calling AdminService.
//
// All commands require --jwt-token (Subject.Admin=true) when the server
// runs with auth enabled. In --dev mode auth is bypassed and the token
// is optional.
// ---------------------------------------------------------------------------

// adminCmd is the operator-facing AdminService subcommand group.
// Commands require Subject.Admin=true when the server has auth enabled.
func adminCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "admin",
		Short: "AdminService RPCs (operator-facing; require admin role)",
	}

	cmd.AddCommand(
		adminTopologyCmd(),
		adminPartitionHealthCmd(),
		adminReplicationLagCmd(),
		adminConsumerGroupsCmd(),
		adminConsumerGroupLagCmd(),
		adminSchemaListCmd(),
		adminSchemaGetCmd(),
		adminTenantUsageCmd(),
		adminRetentionRunCmd(),
		adminCompactionRunCmd(),
		adminRebalanceCmd(),
	)
	return cmd
}

// adminTopologyCmd prints cluster topology via AdminService.GetClusterTopology.
func adminTopologyCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "topology",
		Short: "Show cluster topology (nodes, partitions, ISR, follower offsets)",
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			resp, err := adminClient.GetClusterTopology(ctx, &types.GetClusterTopologyRequest{})
			if err != nil {
				return err
			}
			fmt.Printf("local=%s cluster_mode=%v total_nodes=%d alive_nodes=%d total_partitions=%d leader_partitions=%d captured_at=%d\n",
				resp.GetLocalNodeId(), resp.GetIsClusterMode(),
				resp.GetTotalNodes(), resp.GetAliveNodes(),
				resp.GetTotalPartitions(), resp.GetLeaderPartitions(),
				resp.GetCapturedAtUnixMs())
			for _, n := range resp.GetNodes() {
				fmt.Printf("  node id=%s addr=%s is_local=%v is_alive=%v state=%s\n",
					n.GetNodeId(), n.GetAddress(), n.GetIsLocal(), n.GetIsAlive(), n.GetState())
			}
			for _, p := range resp.GetPartitions() {
				if !p.GetLeaderReported() {
					fmt.Printf("  partition id=%d leader=%s replicas=%v isr=unknown (the leader did not report)\n",
						p.GetPartitionId(), p.GetLeaderId(), p.GetReplicas())
					continue
				}
				fmt.Printf("  partition id=%d leader=%s replicas=%v isr=%v hwm=%d\n",
					p.GetPartitionId(), p.GetLeaderId(), p.GetReplicas(), p.GetIsr(), p.GetLeaderHighWatermark())
			}
			return nil
		},
	}
}

// adminPartitionHealthCmd prints per-partition health stats.
func adminPartitionHealthCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "partition-health [partition-id]",
		Short: "Get per-partition runtime stats (WAL, scheduler, dedup, replay status)",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			id, err := strconv.ParseInt(args[0], 10, 32)
			if err != nil {
				return err
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			resp, err := adminClient.GetPartitionHealth(ctx, &types.PartitionHealth{PartitionId: int32(id)})
			if err != nil {
				return err
			}
			fmt.Printf("partition=%d hwm=%d segments=%d disk=%d active_timers=%d ready=%d cold=%d replay_err=%v\n",
				resp.GetPartitionId(), resp.GetHighWatermark(),
				resp.GetSegmentCount(), resp.GetDiskUsageBytes(),
				resp.GetActiveTimers(), resp.GetReadyEvents(), resp.GetColdStoreEntries(),
				resp.GetReplayError())
			if resp.GetLastError() != "" {
				fmt.Printf("  last_error=%s\n", resp.GetLastError())
			}
			return nil
		},
	}
}

// adminReplicationLagCmd shows leader HWM and per-follower replication lag.
func adminReplicationLagCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "replication-lag [partition-id]",
		Short: "Show leader HWM and per-follower lag (no partition-id = every partition this node leads)",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			var pid *int32
			if len(args) == 1 {
				v, err := strconv.ParseInt(args[0], 10, 32)
				if err != nil {
					return err
				}
				pid = proto.Int32(int32(v))
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			resp, err := adminClient.GetReplicationLag(ctx, &types.ReplicationLag{PartitionId: pid})
			if err != nil {
				return err
			}
			fmt.Printf("partition=%d hwm=%d\n", resp.GetPartitionId(), resp.GetLeaderHighWatermark())
			for _, f := range resp.GetFollowers() {
				fmt.Printf("  follower=%s offset=%d lag_events=%d in_sync=%v\n",
					f.GetFollowerId(), f.GetOffset(), f.GetLagEvents(), f.GetInSync())
			}
			return nil
		},
	}
}

// adminConsumerGroupsCmd lists consumer groups known to the node.
func adminConsumerGroupsCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "consumer-groups",
		Short: "Consumer group admin commands",
	}
	listCmd := &cobra.Command{
		Use:   "list",
		Short: "List consumer groups known to this node",
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			resp, err := adminClient.ListConsumerGroups(ctx, &types.AdminListConsumerGroupsRequest{})
			if err != nil {
				return err
			}
			for _, g := range resp.GetGroups() {
				fmt.Printf("group=%s topic=%s partitions=%v members=%d\n",
					g.GetGroupId(), g.GetTopic(), g.GetPartitions(), g.GetMemberCount())
			}
			return nil
		},
	}
	cmd.AddCommand(listCmd)
	return cmd
}

// adminConsumerGroupLagCmd shows committed offset vs high watermark lag.
func adminConsumerGroupLagCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "consumer-group-lag [group-id] [partition-id]",
		Short: "Show committed-vs-high-watermark lag for a (group, partition)",
		Args:  cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			pid, err := strconv.ParseInt(args[1], 10, 32)
			if err != nil {
				return err
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			resp, err := adminClient.GetConsumerGroupLag(ctx, &types.AdminConsumerGroupLag{
				GroupId: args[0], PartitionId: int32(pid),
			})
			if err != nil {
				return err
			}
			fmt.Printf("group=%s partition=%d committed=%d hwm=%d lag=%d\n",
				resp.GetGroupId(), resp.GetPartitionId(),
				resp.GetCommittedOffset(), resp.GetPartitionHighWatermark(), resp.GetLag())
			return nil
		},
	}
}

// adminSchemaListCmd lists registered topic schemas.
func adminSchemaListCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "schema-list",
		Short: "List registered topic schemas",
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			resp, err := adminClient.ListSchemas(ctx, &types.ListSchemasRequest{})
			if err != nil {
				return err
			}
			if len(resp.GetSchemas()) == 0 {
				fmt.Println("(no schemas registered)")
				return nil
			}
			for _, s := range resp.GetSchemas() {
				fmt.Printf("topic=%s version=%d compat=%s\n",
					s.GetTopic(), s.GetLatestVersion(), s.GetCompatibilityMode())
			}
			return nil
		},
	}
}

// adminSchemaGetCmd fetches a specific schema version (0 = latest).
func adminSchemaGetCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "schema-get [topic] [version]",
		Short: "Get a specific schema version (0 = latest)",
		Args:  cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			ver, err := strconv.ParseInt(args[1], 10, 32)
			if err != nil {
				return err
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			resp, err := adminClient.GetSchema(ctx, &types.GetSchemaRequest{
				Topic: args[0], Version: int32(ver),
			})
			if err != nil {
				return err
			}
			fmt.Printf("topic=%s version=%d type=%s definition=%s\n",
				resp.GetTopic(), resp.GetVersion(), resp.GetSchemaType(), resp.GetDefinition())
			return nil
		},
	}
}

// adminTenantUsageCmd shows per-tenant in-flight and storage usage.
func adminTenantUsageCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "tenant-usage [tenant-id]",
		Short: "Show per-tenant in-flight / storage usage (empty = all tenants)",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			tenantID := ""
			if len(args) == 1 {
				tenantID = args[0]
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			resp, err := adminClient.GetTenantUsage(ctx, &types.TenantUsage{TenantId: tenantID})
			if err != nil {
				return err
			}
			fmt.Printf("tenant=%s in_flight=%d storage=%d limits_configured=%v\n",
				resp.GetTenantId(), resp.GetInFlight(), resp.GetStorageBytes(), resp.GetLimitsConfigured())
			if !resp.GetLimitsConfigured() {
				fmt.Println("(tenant limits not configured)")
			}
			return nil
		},
	}
}

// partitionFlag is the --partition-id the command was given, 0 included, or
// nil, meaning every partition, when it was not given.
func partitionFlag(cmd *cobra.Command, id int64) *int32 {
	if !cmd.Flags().Changed("partition-id") {
		return nil
	}
	return proto.Int32(int32(id))
}

// adminRetentionRunCmd triggers a one-shot age/size retention run.
func adminRetentionRunCmd() *cobra.Command {
	var partitionID int64
	var maxAgeHours int64
	var maxSizeBytes int64

	cmd := &cobra.Command{
		Use:   "retention-run",
		Short: "Run age/size retention once (RBAC: Subject.Admin=true)",
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			resp, err := adminClient.RunRetention(ctx, &types.RunRetentionRequest{
				PartitionId:  partitionFlag(cmd, partitionID),
				MaxAgeHours:  maxAgeHours,
				MaxSizeBytes: maxSizeBytes,
			})
			if err != nil {
				return err
			}
			if !resp.GetSuccess() {
				return fmt.Errorf("retention failed: %s (segments_deleted=%d bytes_freed=%d)",
					resp.GetError(), resp.GetSegmentsDeleted(), resp.GetBytesFreed())
			}
			fmt.Printf("retention: success=true segments_deleted=%d bytes_freed=%d\n",
				resp.GetSegmentsDeleted(), resp.GetBytesFreed())
			return nil
		},
	}
	cmd.Flags().Int64Var(&partitionID, "partition-id", 0, "Partition ID (omit for every partition of the node)")
	cmd.Flags().Int64Var(&maxAgeHours, "max-age-hours", 0, "Max age in hours (0 = no limit)")
	cmd.Flags().Int64Var(&maxSizeBytes, "max-size-bytes", 0, "Max size in bytes (0 = no limit)")
	return cmd
}

// adminCompactionRunCmd triggers consumer-offset-bounded WAL compaction once.
func adminCompactionRunCmd() *cobra.Command {
	var partitionID int64

	cmd := &cobra.Command{
		Use:   "compaction-run",
		Short: "Run consumer-offset-bounded compaction once (RBAC: Subject.Admin=true)",
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			resp, err := adminClient.RunCompaction(ctx, &types.RunCompactionRequest{
				PartitionId: partitionFlag(cmd, partitionID),
			})
			if err != nil {
				return err
			}
			if !resp.GetSuccess() {
				return fmt.Errorf("compaction failed: %s (segments_removed=%d)", resp.GetError(), resp.GetSegmentsCompacted())
			}
			fmt.Printf("compaction: success=true segments_removed=%d\n", resp.GetSegmentsCompacted())
			return nil
		},
	}
	cmd.Flags().Int64Var(&partitionID, "partition-id", 0, "Partition ID (omit for every partition of the node)")
	return cmd
}

// adminRebalanceCmd requests a cluster router rebalance via AdminService.
func adminRebalanceCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "cluster-rebalance",
		Short: "Trigger a router rebalance (RBAC: Subject.Admin=true; deferred — see error)",
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			resp, err := adminClient.TriggerRebalance(ctx, &types.RebalanceRequest{})
			if err != nil {
				return err
			}
			fmt.Printf("rebalance: success=%v moved=%d error=%q\n",
				resp.GetSuccess(), resp.GetPartitionsMoved(), resp.GetError())
			return nil
		},
	}
}
