//go:build acceptance

package acceptance

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/internal/replication"
	"github.com/jatin711-debug/cronos_db_golang/internal/storage"
	"github.com/jatin711-debug/cronos_db_golang/pkg/client"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const (
	partitionCount = 4
	// readyTimeout bounds how long a node may take to serve again after it was
	// started, which after a crash includes replaying its logs and rejoining.
	readyTimeout = 90 * time.Second
)

var (
	binaryOnce      sync.Once
	binaryPath      string
	binaryDir       string
	binaryErr       error
	adminBinaryOnce sync.Once
	adminBinaryPath string
	adminBinaryDir  string
	adminBinaryErr  error
)

func TestMain(m *testing.M) {
	code := m.Run()
	if binaryDir != "" {
		_ = os.RemoveAll(binaryDir)
	}
	if adminBinaryDir != "" {
		_ = os.RemoveAll(adminBinaryDir)
	}
	os.Exit(code)
}

// serverBinary returns the server to run: the one CRONOS_BINARY names, or one
// built from this checkout.
func serverBinary(t *testing.T) string {
	t.Helper()
	binaryOnce.Do(func() {
		if path := os.Getenv("CRONOS_BINARY"); path != "" {
			binaryPath, binaryErr = filepath.Abs(path)
			return
		}
		root, err := repoRoot()
		if err != nil {
			binaryErr = err
			return
		}
		if binaryDir, err = os.MkdirTemp("", "cronos-acceptance-bin-"); err != nil {
			binaryErr = err
			return
		}
		binaryPath = filepath.Join(binaryDir, "cronos-api")
		if runtime.GOOS == "windows" {
			binaryPath += ".exe"
		}
		build := exec.Command("go", "build", "-o", binaryPath, "./cmd/api")
		build.Dir = root
		if out, err := build.CombinedOutput(); err != nil {
			binaryErr = fmt.Errorf("build the server: %v\n%s", err, out)
		}
	})
	if binaryErr != nil {
		t.Fatal(binaryErr)
	}
	return binaryPath
}

func repoRoot() (string, error) {
	dir, err := os.Getwd()
	if err != nil {
		return "", err
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", fmt.Errorf("go.mod not found above the test directory")
		}
		dir = parent
	}
}

// node is one server process and the addresses it was given.
type node struct {
	index   int
	id      string
	dataDir string
	logPath string

	grpcAddr    string
	httpAddr    string
	gossipAddr  string
	clusterAddr string
	// clusterDialAddr reaches a container's internal replication listener
	// from the test host; clusterAddr remains its advertised peer address.
	clusterDialAddr string
	raftAddr        string

	mu     sync.Mutex
	cmd    *exec.Cmd
	exited chan struct{}
	frozen bool

	// container is the name of the container the node runs in, when the
	// cluster runs in containers and not as processes of this machine. It
	// exists once created, and up says whether it is running.
	container string
	created   bool
	up        bool

	// remote is set for a node that runs on another host, which the test
	// acts on with commands (see remote_test.go); up and frozen then say
	// what was last done to it.
	remote *remoteNode
}

func (n *node) running() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.container != "" || n.remote != nil {
		return n.up && !n.frozen
	}
	return n.cmd != nil && !n.frozen
}

// cluster is a three-node CronosDB cluster running as local processes.
type cluster struct {
	t      *testing.T
	binary string
	dir    string
	nodes  []*node
	// extraArgs are appended to every node's command line, and what nodeArgs
	// returns to the command line of the node it is given.
	extraArgs []string
	nodeArgs  func(n *node) []string
	// caFile, certFile and keyFile are what the nodes secure their traffic
	// with each other with: replication, membership and Raft. ca issued the
	// certificate, which is valid for certHosts.
	caFile, certFile, keyFile string
	ca                        *authority
	certHosts                 []string

	// For a cluster in containers: the image the nodes run, the network they
	// share, and the directory with their certificates, which each mounts.
	image, network, certDir string
	// runOptions are given to docker when a node's container is created.
	runOptions []string

	// env is added to the environment of every node process.
	env []string
	// lowPriority starts node processes below normal scheduling priority, so
	// that a run of hours leaves the machine to whatever else it is doing.
	lowPriority bool
	// encryptionKey is the key the nodes encrypt their logs with, when they
	// do. readLog is sent the nodes' segment files and needs it to read them.
	encryptionKey []byte
}

// newCluster prepares three nodes without starting them. Whatever is still
// running when the test ends is killed, and the node logs are shown if the
// test failed.
func newCluster(t *testing.T, extraArgs ...string) *cluster {
	t.Helper()
	c := &cluster{t: t, binary: serverBinary(t), dir: t.TempDir(), extraArgs: extraArgs}
	ports := freePorts(t, 15)
	if err := os.MkdirAll(filepath.Join(c.dir, "logs"), 0o755); err != nil {
		t.Fatal(err)
	}
	c.certHosts = []string{"127.0.0.1"}
	c.ca, c.caFile, c.certFile, c.keyFile = nodeCertificates(t, c.dir, c.certHosts...)
	for i := 0; i < 3; i++ {
		addr := func(k int) string { return fmt.Sprintf("127.0.0.1:%d", ports[i*5+k]) }
		id := fmt.Sprintf("node%d", i+1)
		c.nodes = append(c.nodes, &node{
			index:       i,
			id:          id,
			dataDir:     filepath.Join(c.dir, id),
			logPath:     filepath.Join(c.dir, "logs", id+".log"),
			grpcAddr:    addr(0),
			httpAddr:    addr(1),
			gossipAddr:  addr(2),
			clusterAddr: addr(3),
			raftAddr:    addr(4),
		})
	}
	// Registered after TempDir, so it runs before the directory is removed.
	t.Cleanup(func() {
		for _, n := range c.nodes {
			c.kill(n)
		}
		c.keepLogs()
	})
	return c
}

// Keep allocations unique for the entire test process. Listeners are closed
// before child processes start, so a later call (for example addNode) can be
// offered a port already assigned to a node that has not bound it yet.
var testPorts portAllocator

type portAllocator struct {
	mu   sync.Mutex
	used map[int]bool
}

func (a *portAllocator) take(count int, listen func() (net.Listener, error)) ([]int, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.used == nil {
		a.used = make(map[int]bool)
	}
	listeners := make([]net.Listener, 0, count)
	defer func() {
		for _, l := range listeners {
			_ = l.Close()
		}
	}()
	ports := make([]int, 0, count)
	for len(ports) < count {
		l, err := listen()
		if err != nil {
			return nil, err
		}
		// Hold rejected ports too, so the OS cannot offer the same one
		// repeatedly while we look for a new allocation.
		listeners = append(listeners, l)
		port := l.Addr().(*net.TCPAddr).Port
		if a.used[port] {
			continue
		}
		ports = append(ports, port)
	}
	for _, port := range ports {
		a.used[port] = true
	}
	return ports, nil
}

func freePorts(t *testing.T, count int) []int {
	t.Helper()
	ports, err := testPorts.take(count, func() (net.Listener, error) {
		return net.Listen("tcp", "127.0.0.1:0")
	})
	if err != nil {
		t.Fatal(err)
	}
	return ports
}

// args is the command line of a node. It follows the layout of the production
// chart: every node names every node as a seed, and the first is the one that
// creates the cluster, which it does when it has no state and neither of the
// others belongs to one.
func (c *cluster) args(n *node) []string {
	dataDir, grpcAddr, httpAddr := n.dataDir, n.grpcAddr, n.httpAddr
	caFile, certFile, keyFile := c.caFile, c.certFile, c.keyFile
	if n.container != "" {
		// Inside its container a node listens on the image's ports; the
		// addresses above are where this machine reaches them.
		dataDir, grpcAddr, httpAddr = "/data", "0.0.0.0:9000", "0.0.0.0:8080"
		caFile, certFile, keyFile = "/certs/ca.crt", "/certs/tls.crt", "/certs/tls.key"
	}
	args := []string{
		"--dev",
		"--node-id=" + n.id,
		"--auth-enabled=false",
		"--cluster",
		fmt.Sprintf("--partition-count=%d", partitionCount),
		"--replication-factor=3",
		"--min-insync-replicas=2",
		"--cluster-expected-nodes=3",
		"--fsync-mode=batch",
		// Small segments and frequent passes, so that the nodes remove
		// finished log entries during a run of a few thousand events.
		"--segment-size=16384",
		"--compaction-interval=2s",
		"--bloom-capacity=200000",
		"--follower-reads=true",
		"--ack-timeout=5s",
		"--data-dir=" + dataDir,
		"--grpc-addr=" + grpcAddr,
		"--http-addr=" + httpAddr,
		"--cluster-gossip-addr=" + n.gossipAddr,
		"--cluster-grpc-addr=" + n.clusterAddr,
		"--cluster-raft-addr=" + n.raftAddr,
		// Between themselves the nodes speak mutual TLS, as in production.
		"--replication-tls-enabled",
		"--replication-tls-ca-file=" + caFile,
		"--replication-tls-cert-file=" + certFile,
		"--replication-tls-key-file=" + keyFile,
	}
	if n.container == "" {
		// Clients find the nodes they were not given through partition
		// metadata, at this address. In containers the tests name each node's
		// address to the client themselves.
		args = append(args, "--advertise-grpc-addr="+n.grpcAddr)
	}
	seeds := make([]string, len(c.nodes))
	for i, other := range c.nodes {
		seeds[i] = other.gossipAddr
	}
	args = append(args, "--cluster-seeds="+strings.Join(seeds, ","))
	if n.index == 0 {
		args = append(args, "--cluster-bootstrap")
	}
	if c.nodeArgs != nil {
		args = append(args, c.nodeArgs(n)...)
	}
	return append(args, c.extraArgs...)
}

func (c *cluster) note(n *node, format string, a ...any) {
	line := fmt.Sprintf("=== harness %s: %s ===\n", time.Now().Format("15:04:05.000"), fmt.Sprintf(format, a...))
	if f, err := os.OpenFile(n.logPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644); err == nil {
		_, _ = f.WriteString(line)
		_ = f.Close()
	}
}

// start runs the node's process. Its output is appended to the node's log.
func (c *cluster) start(n *node) {
	c.t.Helper()
	if n.container != "" {
		c.startContainer(n)
		return
	}
	if n.remote != nil {
		c.remote(n, "start", n.remote.Start)
		n.mu.Lock()
		n.up, n.frozen = true, false
		n.mu.Unlock()
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.cmd != nil {
		c.t.Fatalf("%s is already running", n.id)
	}
	c.note(n, "starting")
	logFile, err := os.OpenFile(n.logPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		c.t.Fatal(err)
	}
	cmd := exec.Command(c.binary, c.args(n)...)
	// The test runner may need a Go heap limit of its own. Nodes exercise
	// their configured/container memory policy and must pace their own heaps.
	for _, entry := range os.Environ() {
		key, _, _ := strings.Cut(entry, "=")
		if !strings.EqualFold(key, "GOMEMLIMIT") {
			cmd.Env = append(cmd.Env, entry)
		}
	}
	cmd.Env = append(cmd.Env, c.env...)
	cmd.Dir = c.dir
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	if c.lowPriority {
		err = startLowPriority(cmd)
	} else {
		err = cmd.Start()
	}
	if err != nil {
		_ = logFile.Close()
		c.t.Fatalf("start %s: %v", n.id, err)
	}
	exited := make(chan struct{})
	go func() {
		_ = cmd.Wait()
		_ = logFile.Close()
		close(exited)
	}()
	n.cmd, n.exited, n.frozen = cmd, exited, false
}

// kill ends the node's process at once, as a crash or a lost machine does:
// nothing is flushed and nobody is told.
func (c *cluster) kill(n *node) {
	if n.container != "" {
		c.killContainer(n)
		return
	}
	if n.remote != nil {
		c.remote(n, "kill", n.remote.Kill)
		n.mu.Lock()
		n.up, n.frozen = false, false
		n.mu.Unlock()
		return
	}
	n.mu.Lock()
	cmd, exited := n.cmd, n.exited
	n.cmd, n.exited, n.frozen = nil, nil, false
	n.mu.Unlock()
	if cmd == nil {
		return
	}
	_ = thawProcess(cmd.Process) // a frozen process cannot die on every platform
	_ = cmd.Process.Kill()
	select {
	case <-exited:
	case <-time.After(30 * time.Second):
		c.t.Errorf("%s did not exit after being killed", n.id)
	}
	c.note(n, "killed")
}

// wipe removes everything the node has stored, as losing its disk does. The
// node must not be running.
func (c *cluster) wipe(n *node) {
	c.t.Helper()
	if n.running() {
		c.t.Fatalf("%s is running", n.id)
	}
	if n.container != "" {
		c.removeContainer(n)
		c.note(n, "data removed")
		return
	}
	if n.remote != nil {
		c.remote(n, "wipe", n.remote.Wipe)
		return
	}
	if err := os.RemoveAll(n.dataDir); err != nil {
		c.t.Fatalf("remove the data of %s: %v", n.id, err)
	}
	c.note(n, "data removed")
}

// freeze stops the node's process from running until thaw.
func (c *cluster) freeze(n *node) {
	c.t.Helper()
	if n.remote != nil {
		c.remote(n, "freeze", n.remote.Freeze)
		n.mu.Lock()
		n.frozen = true
		n.mu.Unlock()
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.cmd == nil {
		c.t.Fatalf("%s is not running", n.id)
	}
	if err := freezeProcess(n.cmd.Process); err != nil {
		c.t.Fatalf("freeze %s: %v", n.id, err)
	}
	n.frozen = true
	c.note(n, "frozen")
}

func (c *cluster) thaw(n *node) {
	c.t.Helper()
	if n.remote != nil {
		c.remote(n, "thaw", n.remote.Thaw)
		n.mu.Lock()
		n.frozen = false
		n.mu.Unlock()
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.cmd == nil {
		c.t.Fatalf("%s is not running", n.id)
	}
	if err := thawProcess(n.cmd.Process); err != nil {
		c.t.Fatalf("thaw %s: %v", n.id, err)
	}
	n.frozen = false
	c.note(n, "thawed")
}

// ready reports whether the node answers its readiness check: it is part of
// the cluster and every partition it should serve has a leader and is loaded.
func (c *cluster) ready(n *node) (bool, string) {
	httpClient := http.Client{Timeout: 2 * time.Second}
	resp, err := httpClient.Get("http://" + n.httpAddr + "/health/ready")
	if err != nil {
		return false, err.Error()
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	return resp.StatusCode == http.StatusOK, strings.TrimSpace(string(body))
}

// waitReady waits until every given node is ready.
func (c *cluster) waitReady(nodes ...*node) {
	c.t.Helper()
	deadline := time.Now().Add(readyTimeout)
	for _, n := range nodes {
		for {
			ok, detail := c.ready(n)
			if ok {
				break
			}
			select {
			case <-n.exitedChan():
				c.t.Fatalf("%s exited while it was expected to become ready", n.id)
			default:
			}
			if time.Now().After(deadline) {
				c.t.Fatalf("%s is not ready after %s: %s", n.id, readyTimeout, detail)
			}
			time.Sleep(250 * time.Millisecond)
		}
	}
}

// exitedChan is closed when the node's current process has ended. It blocks
// forever for a node that is not running.
func (n *node) exitedChan() <-chan struct{} {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.exited
}

// startAll starts every node and waits until the cluster serves.
func (c *cluster) startAll() {
	c.t.Helper()
	for _, n := range c.nodes {
		c.start(n)
	}
	c.waitReady(c.nodes...)
}

func (c *cluster) addresses() []string {
	addrs := make([]string, len(c.nodes))
	for i, n := range c.nodes {
		addrs[i] = n.grpcAddr
	}
	return addrs
}

func (c *cluster) nodeByID(id string) *node {
	for _, n := range c.nodes {
		if n.id == id {
			return n
		}
	}
	return nil
}

// dial connects a client to the cluster by its bootstrap addresses alone, as
// an application does.
func (c *cluster) dial() *client.Client {
	c.t.Helper()
	cfg := client.DefaultConfig(c.addresses()...)
	if c.image != "" {
		// The nodes name each other by addresses that mean something inside
		// their network only. The application is told where each is reached
		// from outside, as it would be behind a load balancer per node.
		cfg.NodeIDToAddress = make(map[string]string, len(c.nodes))
		for _, n := range c.nodes {
			cfg.NodeIDToAddress[n.id] = n.grpcAddr
		}
	}
	// Short enough that a publish has time to go on to another node when the
	// first one it tries does not answer.
	cfg.RequestTimeout = 3 * time.Second
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cl, err := client.Dial(ctx, cfg)
	if err != nil {
		c.t.Fatalf("connect to the cluster: %v", err)
	}
	c.t.Cleanup(func() { _ = cl.Close() })
	return cl
}

// leaderOf returns the running node that leads the partition, waiting for one
// to be assigned.
func (c *cluster) leaderOf(observer *client.Client, partitionID int32) *node {
	c.t.Helper()
	deadline := time.Now().Add(readyTimeout)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err := observer.ForceMetadataRefresh(ctx)
		cancel()
		if err == nil {
			for _, meta := range observer.PartitionMetadata() {
				if meta.PartitionID != partitionID {
					continue
				}
				if n := c.nodeByID(meta.LeaderID); n != nil && n.running() {
					return n
				}
			}
		}
		if time.Now().After(deadline) {
			c.t.Fatalf("partition %d has no running leader after %s (last error: %v)", partitionID, readyTimeout, err)
		}
		time.Sleep(250 * time.Millisecond)
	}
}

// readLog inspects a consistent physical snapshot, including internal records,
// on leaders and followers. Public replay intentionally omits internal records
// and cannot prove that every physical offset agrees between replicas.
func (c *cluster) readLog(n *node, partitionID int32) ([]*types.Event, error) {
	var cipher *storage.SegmentCipher
	if c.encryptionKey != nil {
		var err error
		if cipher, err = storage.NewSegmentCipher(c.encryptionKey, partitionID); err != nil {
			return nil, err
		}
	}
	wal, err := storage.NewWAL(c.t.TempDir(), partitionID, &storage.WALConfig{
		SegmentSizeBytes: 1 << 20, IndexInterval: 100, FsyncMode: "every_event",
	}, cipher)
	if err != nil {
		return nil, err
	}
	defer wal.Close()
	serverName, _, err := net.SplitHostPort(n.clusterAddr)
	if err != nil {
		return nil, err
	}
	f := replication.NewFollower(partitionID, wal, "acceptance-inspection", &replication.MTLSConfig{
		Enabled: true, CAFile: c.caFile, CertFile: c.certFile, KeyFile: c.keyFile, ServerName: serverName,
	})
	// This copy only inspects WAL entries; it never serves or recovers work.
	f.SetTermStartHook(1, func() error { return nil })
	f.SetLifecycleHooks(1, func() error { return nil }, func() error { return nil })
	f.SetRecoveryHook(1, func() error { return nil })
	f.SetDeadLetterSink(func([]*types.DeadLetterRecord) error { return nil })
	addr := n.clusterAddr
	if n.clusterDialAddr != "" {
		addr = n.clusterDialAddr
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := f.InstallSnapshot(ctx, addr, partitionID, 0); err != nil {
		return nil, err
	}
	if wal.GetLastOffset() < wal.GetFirstOffset() {
		return nil, nil
	}
	return wal.ReadEvents(wal.GetFirstOffset(), wal.GetLastOffset())
}

// logged returns how many times text appears in what the node has written
// to its log since it was first started.
func (c *cluster) logged(n *node, text string) int {
	data, err := os.ReadFile(n.logPath)
	if err != nil {
		c.t.Fatalf("read the log of %s: %v", n.id, err)
	}
	return strings.Count(string(data), text)
}

// logBounds returns where the node's log of a partition starts and the offset
// of its last entry. A log that holds nothing ends just before it starts: the
// node has removed everything below its start, or never had anything.
func (c *cluster) logBounds(n *node, partitionID int32) (first, last int64, err error) {
	conn, err := grpc.NewClient(n.grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return 0, 0, err
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	status, err := types.NewPartitionServiceClient(conn).GetWALStatus(ctx, &types.GetWALStatusRequest{PartitionId: partitionID})
	if err != nil {
		return 0, 0, err
	}
	return status.GetFirstOffset(), status.GetLastOffset(), nil
}

// keepLogs copies the node logs to CRONOS_ACCEPTANCE_ARTIFACTS and, when the
// test failed, prints the end of each.
func (c *cluster) keepLogs() {
	artifacts := os.Getenv("CRONOS_ACCEPTANCE_ARTIFACTS")
	for _, n := range c.nodes {
		data, err := os.ReadFile(n.logPath)
		if err != nil {
			continue
		}
		if artifacts != "" {
			dir := filepath.Join(artifacts, strings.ReplaceAll(c.t.Name(), "/", "_"))
			if err := os.MkdirAll(dir, 0o755); err == nil {
				_ = os.WriteFile(filepath.Join(dir, n.id+".log"), data, 0o644)
			}
		}
		if c.t.Failed() {
			const tail = 12000
			if len(data) > tail {
				data = data[len(data)-tail:]
			}
			c.t.Logf("---- end of the log of %s ----\n%s", n.id, data)
		}
	}
}
