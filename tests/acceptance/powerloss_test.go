//go:build acceptance && linux

package acceptance

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
	"unsafe"
)

// Power cuts. Killing a process, which the other tests do, loses nothing the
// process wrote, synced or not, because the kernel still writes it out. A
// machine that loses its power loses what was not synced. Jepsen found that a
// power cut of one node, or of all of them at once, loses acknowledged writes
// in systems whose kill tests pass.
//
// Each node keeps its data on a filesystem of its own that can be cut. A cut
// kills a node and drops its unsynced writes; the last rounds cut all three at
// once. With every_event fsync, an event is acknowledged only once a majority
// of the replicas has synced it, so what must hold is what holds for the other
// faults: nothing acknowledged is lost, nothing is delivered early, and the
// replicas end with the same log.
//
// The two kinds of filesystem lose different things, and the test runs on
// either:
//
//   - LazyFS (https://github.com/dsrhaslab/lazyfs), a FUSE filesystem that
//     keeps written data in its own page cache until it is synced. It drops
//     all data that was not, but keeps files that were created, renamed or
//     removed without a sync of their directory.
//   - ext4 or XFS on a loop device, shut down as xfstests does for its power
//     failure tests: from one moment on nothing reaches the device any more,
//     neither data nor the journal. The next mount recovers from the journal,
//     so creations, renames, removals and file lengths can be lost as well.
//     What the kernel had written back by itself is kept, though.
//
// Neither has the disk itself lie about what it has written.
//
// It needs Linux, and a LazyFS build with FUSE or root, and is opt-in:
//
//	CRONOS_LAZYFS_BIN=/path/to/lazyfs/lazyfs/build/lazyfs \
//	  go test -tags acceptance -run '^TestPowerLoss$' -count=1 -v -timeout 40m ./tests/acceptance/
//	sudo env PATH="$PATH" CRONOS_POWERLOSS_FS=ext4 \
//	  go test -tags acceptance -run '^TestPowerLoss$' -count=1 -v -timeout 40m ./tests/acceptance/
//
// Settings (environment):
//
//	CRONOS_POWERLOSS_FS        ext4 or xfs: use this filesystem, as root
//	CRONOS_LAZYFS_BIN          use LazyFS: the lazyfs executable
//	CRONOS_LAZYFS_CONFIG       a LazyFS configuration to use instead of the one
//	                           written here, with {{FIFO}} where the fault FIFO goes
//	CRONOS_LAZYFS_UNMOUNT      the unmount command (fusermount3 -u, else fusermount -u)
//	CRONOS_POWERLOSS_ROUNDS    cuts of a single node, which come first (6)
//	CRONOS_POWERLOSS_ALL_ROUNDS  cuts of all nodes at once (3): nothing that a
//	                           node lost can come back from another
//	CRONOS_POWERLOSS_FSYNC     the nodes' --fsync-mode (every_event); batch is the
//	                           production default, and periodic, which acknowledges
//	                           before it syncs, should fail: a check of the test itself
//
// The configuration written here follows LazyFS 0.2's default.toml; another
// version may name its settings differently, so give it CRONOS_LAZYFS_CONFIG.
func TestPowerLoss(t *testing.T) {
	bin, fsType := os.Getenv("CRONOS_LAZYFS_BIN"), os.Getenv("CRONOS_POWERLOSS_FS")
	if bin == "" && fsType == "" {
		t.Skip("set CRONOS_LAZYFS_BIN to a LazyFS executable, or CRONOS_POWERLOSS_FS to ext4 or xfs, to run the power-loss test")
	}
	count := func(name string, fallback int) int {
		if raw := os.Getenv(name); raw != "" {
			if _, err := fmt.Sscan(raw, &fallback); err != nil || fallback < 0 {
				t.Fatalf("%s=%q", name, raw)
			}
		}
		return fallback
	}
	rounds, allRounds := count("CRONOS_POWERLOSS_ROUNDS", 6), count("CRONOS_POWERLOSS_ALL_ROUNDS", 3)
	fsync := "every_event"
	if mode := os.Getenv("CRONOS_POWERLOSS_FSYNC"); mode != "" {
		fsync = mode
	}
	t.Logf("nodes sync with --fsync-mode=%s", fsync)
	c := newCluster(t, "--fsync-mode="+fsync)
	disks := make(map[string]powerDisk, len(c.nodes))
	for _, n := range c.nodes {
		if fsType != "" {
			m := mountLoopFS(t, fsType, filepath.Join(c.dir, "disk-"+n.id))
			disks[n.id], n.dataDir = m, m.dir
		} else {
			m := mountLazyFS(t, bin, filepath.Join(c.dir, "lazyfs-"+n.id))
			disks[n.id], n.dataDir = m, m.dir
		}
	}
	// Cleanups run last first: the nodes stop before their mounts go.
	t.Cleanup(func() {
		for _, n := range c.nodes {
			c.kill(n)
		}
	})

	c.startAll()
	w := startWorkload(t, c, "powerloss", "powerloss-workers", 2, 20, 2)
	accepted := func() int64 { return w.ledger.accepted.Load() }
	delivered := func() int64 { return w.ledger.delivered.Load() }
	w.waitProgress(accepted, 100, 60*time.Second, "publishes before the first power cut")
	w.waitProgress(delivered, 50, 60*time.Second, "deliveries before the first power cut")

	// cut kills nodes and drops whatever they had not synced, as a power cut
	// does, then starts them again.
	cut := func(nodes ...*node) {
		t.Helper()
		// Stopped, a node cannot act on the errors of a disk that is gone.
		for _, n := range nodes {
			c.freeze(n)
		}
		for _, n := range nodes {
			disks[n.id].cutPower(t)
		}
		for _, n := range nodes {
			n.mu.Lock()
			_ = n.cmd.Process.Kill() // ends it while it is stopped; c.kill continues it first
			n.mu.Unlock()
			c.kill(n)
			disks[n.id].recover(t)
			c.note(n, "power cut: unsynced writes dropped")
		}
		for _, n := range nodes {
			c.start(n)
		}
		c.waitReady(c.nodes...)
		w.waitProgress(accepted, 50, 90*time.Second, "publishes after the power cut")
		w.waitProgress(delivered, 50, 90*time.Second, "deliveries after the power cut")
	}

	observer := c.dial()
	for round := 0; round < rounds; round++ {
		// Leaders first: a leader's unsynced tail is what a careless design
		// acknowledges.
		victim := c.nodes[round%len(c.nodes)]
		if round%2 == 0 {
			victim = c.leaderOf(observer, int32(round%partitionCount))
		}
		step(t, "power cut %d: %s", round+1, victim.id)
		cut(victim)
	}
	for round := range allRounds {
		step(t, "power cut of every node at once, %d", round+1)
		cut(c.nodes...)
	}

	step(t, "power cuts done; waiting for the remaining deliveries")
	w.stopPublishers()
	checkDelivery(t, w)
	w.stopConsumers()
	checkLogs(t, c, w.topic, w.ledger, false)
}

// powerDisk is a filesystem that loses what was not synced to it.
type powerDisk interface {
	// cutPower is called while the node is stopped.
	cutPower(t *testing.T)
	// recover has the filesystem ready again. The node must have ended.
	recover(t *testing.T)
}

// loopMount is a filesystem on a loop device.
type loopMount struct{ dir, image, fsType string }

func mountLoopFS(t *testing.T, fsType, base string) *loopMount {
	t.Helper()
	if os.Geteuid() != 0 {
		t.Fatal("CRONOS_POWERLOSS_FS needs root, to mount and to shut a filesystem down")
	}
	m := &loopMount{dir: filepath.Join(base, "mnt"), image: filepath.Join(base, "image"), fsType: fsType}
	if err := os.MkdirAll(m.dir, 0o755); err != nil {
		t.Fatal(err)
	}
	f, err := os.Create(m.image)
	if err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(f.Truncate(2<<30), f.Close()); err != nil {
		t.Fatal(err)
	}
	run(t, "mkfs."+fsType, "-q", m.image)
	m.mount(t)
	t.Cleanup(func() {
		if mounted(m.dir) {
			run(t, "umount", m.dir)
		}
	})
	return m
}

func run(t *testing.T, name string, args ...string) {
	t.Helper()
	if out, err := exec.Command(name, args...).CombinedOutput(); err != nil {
		t.Fatalf("%s %s: %v\n%s", name, strings.Join(args, " "), err, out)
	}
}

func (m *loopMount) mount(t *testing.T) {
	t.Helper()
	run(t, "mount", "-t", m.fsType, "-o", "loop", m.image, m.dir)
}

// cutPower shuts the filesystem down without writing its journal out.
func (m *loopMount) cutPower(t *testing.T) {
	t.Helper()
	const (
		fsIOCShutdown  = 0x8004587d // _IOR('X', 125, __u32), of ext4 and XFS
		shutdownNoSync = 2          // *_GOING_FLAGS_NOLOGFLUSH
	)
	dir, err := os.Open(m.dir)
	if err != nil {
		t.Fatal(err)
	}
	defer dir.Close()
	flags := uint32(shutdownNoSync)
	if _, _, errno := syscall.Syscall(syscall.SYS_IOCTL, dir.Fd(), fsIOCShutdown, uintptr(unsafe.Pointer(&flags))); errno != 0 {
		t.Fatalf("shut %s down: %v", m.dir, errno)
	}
}

func (m *loopMount) recover(t *testing.T) {
	t.Helper()
	run(t, "umount", m.dir)
	m.mount(t)
}

// lazyMount is a LazyFS mount: dir is where the node keeps its data, root is
// where LazyFS stores it, and fifo takes LazyFS's fault commands.
type lazyMount struct {
	dir, root, fifo string
	cmd             *exec.Cmd
	out             *bytes.Buffer
	ended           chan error // has LazyFS's exit status once it has ended
}

func mountLazyFS(t *testing.T, bin, base string) *lazyMount {
	t.Helper()
	m := &lazyMount{
		dir:  filepath.Join(base, "mnt"),
		root: filepath.Join(base, "root"),
		fifo: filepath.Join(base, "faults.fifo"),
		out:  new(bytes.Buffer),
	}
	for _, dir := range []string{m.dir, m.root} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	config := filepath.Join(base, "lazyfs.toml")
	template := lazyFSConfig
	if path := os.Getenv("CRONOS_LAZYFS_CONFIG"); path != "" {
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		template = string(raw)
	}
	if err := os.WriteFile(config, []byte(strings.ReplaceAll(template, "{{FIFO}}", m.fifo)), 0o644); err != nil {
		t.Fatal(err)
	}
	// -s: one thread. With more, LazyFS 0.2 can crash, as it changes its table of
	// locks without holding one, and takes the node's disk away with it.
	m.cmd = exec.Command(bin, m.dir, "--config-path", config, "-o", "modules=subdir", "-o", "subdir="+m.root, "-f", "-s")
	m.cmd.Stdout, m.cmd.Stderr = m.out, m.out
	if err := m.cmd.Start(); err != nil {
		t.Fatalf("start LazyFS: %v", err)
	}
	m.ended = make(chan error, 1)
	go func() { m.ended <- m.cmd.Wait() }()
	t.Cleanup(func() { m.unmount(t) })
	deadline := time.Now().Add(30 * time.Second)
	for !mounted(m.dir) {
		if time.Now().After(deadline) {
			t.Fatalf("LazyFS did not mount %s:\n%s", m.dir, m.out.String())
		}
		time.Sleep(100 * time.Millisecond)
	}
	return m
}

func (m *lazyMount) cutPower(*testing.T) {}

// recover tells LazyFS to forget what was written to the mount and not synced.
func (m *lazyMount) recover(t *testing.T) {
	t.Helper()
	f, err := os.OpenFile(m.fifo, os.O_WRONLY, 0)
	if err != nil {
		t.Fatalf("open LazyFS fault FIFO: %v", err)
	}
	defer f.Close()
	if _, err := f.WriteString("lazyfs::clear-cache\n"); err != nil {
		t.Fatalf("drop unsynced writes: %v", err)
	}
	time.Sleep(500 * time.Millisecond) // LazyFS applies the command asynchronously
}

func (m *lazyMount) unmount(t *testing.T) {
	select {
	case err := <-m.ended:
		t.Errorf("LazyFS ended during the test (%v), and the node's disk at %s went with it; this is no fault of the node's:\n%s", err, m.dir, m.out.String())
		m.ended <- err
	default:
	}
	command := []string{"fusermount3", "-u", m.dir}
	if raw := os.Getenv("CRONOS_LAZYFS_UNMOUNT"); raw != "" {
		command = append(strings.Fields(raw), m.dir)
	} else if _, err := exec.LookPath("fusermount3"); err != nil {
		command = []string{"fusermount", "-u", m.dir}
	}
	if out, err := exec.Command(command[0], command[1:]...).CombinedOutput(); err != nil && mounted(m.dir) {
		t.Errorf("unmount %s: %v: %s", m.dir, err, out)
	}
	select {
	case <-m.ended:
	case <-time.After(10 * time.Second):
		_ = m.cmd.Process.Kill()
	}
}

// mounted reports whether dir is a mount point.
func mounted(dir string) bool {
	raw, err := os.ReadFile("/proc/self/mounts")
	if err != nil {
		return false
	}
	for _, line := range strings.Split(string(raw), "\n") {
		if fields := strings.Fields(line); len(fields) > 1 && fields[1] == dir {
			return true
		}
	}
	return false
}

// lazyFSConfig follows LazyFS 0.2's config/default.toml, with the fault FIFO
// at {{FIFO}}. The cache must hold what the nodes write between syncs.
const lazyFSConfig = `[faults]
fifo_path="{{FIFO}}"

[cache]
apply_eviction=false

[cache.simple]
custom_size="1gb"
blocks_per_page=1

[filesystem]
log_all_operations=false
logfile=""
`
