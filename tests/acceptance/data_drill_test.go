//go:build acceptance

package acceptance

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io/fs"
	"maps"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jatin711-debug/cronos_db_golang/pkg/client"
)

// The data drill. The other tests of upgrades, lost disks and backups do them
// with a few hundred small events. This one does them with gigabytes on every
// node, one after another on the same cluster, and says how long each took:
//
//  1. a rolling upgrade from an earlier release (with CRONOS_UPGRADE_FROM_BINARY)
//  2. a node that lost its disk, filled again by the others
//  3. a backup of every node, the loss of the whole cluster, and its restore
//
// A producer goes on publishing through 1 and 2 and the backups. In the end a
// consumer must be given every event that was acknowledged before the backups,
// with the payload it was published with and not before its time, and none of
// those its group had finished before, except the last of them.
//
// It is opt-in. It needs about six times its size on the disk, and minutes for
// each gigabyte:
//
//	CRONOS_DRILL_GIB=4 go test -tags acceptance -run '^TestDataDrill$' -count=1 -v -timeout 3h ./tests/acceptance/
//
// Settings (environment):
//
//	CRONOS_DRILL_GIB      payload published, which is what every node holds (required)
//	CRONOS_DRILL_PAYLOAD  bytes of an event's payload (4096)
//	CRONOS_DRILL_WITHIN   bound on each step (30m)
func TestDataDrill(t *testing.T) {
	size := envNumber(t, "CRONOS_DRILL_GIB", 0)
	if size <= 0 {
		t.Skip("set CRONOS_DRILL_GIB (for example 4) to run the data drill")
	}
	const topic, group = "drill", "drill-workers"
	payload := int(envNumber(t, "CRONOS_DRILL_PAYLOAD", 4096))
	within := envDuration(t, "CRONOS_DRILL_WITHIN", 30*time.Minute)
	bulk := int(size * (1 << 30) / float64(payload))
	const live = 200_000 // events of the producer that goes on, at most

	c := newCluster(t,
		"--segment-size=67108864",
		"--compaction-interval=10m",
		"--bloom-capacity=2000000",
		"--memory-limit=1073741824",
		"--ack-timeout=30s")
	noBackups := func(*node) []string { return []string{"--backup-interval=0"} }
	c.nodeArgs = noBackups
	candidate := c.binary
	if previous := os.Getenv("CRONOS_UPGRADE_FROM_BINARY"); previous != "" {
		c.binary = previous
	}
	admin := adminBinary(t)
	d := &drill{t: t, c: c, topic: topic, group: group, payload: payload, acked: make([]atomic.Int64, bulk+live), due: make([]atomic.Int64, bulk+live), got: make([]atomic.Int32, bulk+live)}

	// ready waits for nodes, however much they have to read first.
	ready := func(nodes ...*node) time.Duration {
		t.Helper()
		start := time.Now()
		for _, n := range nodes {
			for {
				ok, detail := c.ready(n)
				if ok {
					break
				}
				select {
				case <-n.exitedChan():
					t.Fatalf("%s exited", n.id)
				default:
				}
				if time.Since(start) > within {
					t.Fatalf("%s is not ready after %s: %s", n.id, within, detail)
				}
				time.Sleep(100 * time.Millisecond)
			}
		}
		return time.Since(start)
	}

	c.startAll()
	c.waitPlacement(c.nodes, "before the first event", readyTimeout)

	// A tenth is due now and consumed; most is due now and has no consumer; a
	// tenth is due later, in the best case after the restore.
	now := time.Now()
	later := now.Add(time.Duration((3 + 3*size) * float64(time.Minute)))
	finished, delayed := bulk/10, bulk/10
	step(t, "publishing %d events of %d bytes: %d to be finished, %d due at %s", bulk, payload, finished, delayed, later.Format("15:04:05"))
	d.publishAll(0, finished, now)
	d.publishAll(finished, bulk-delayed, now)
	d.publishAll(bulk-delayed, bulk, later)
	took := time.Since(now)
	t.Logf("published in %s: %.0f events and %.0f MiB a second", took.Round(time.Second), float64(bulk)/took.Seconds(), float64(bulk)*float64(payload)/(1<<20)/took.Seconds())

	step(t, "a consumer finishes at least %d events", finished)
	stop := d.consume()
	d.waitUntil("events finished", within, func() bool { return d.delivered.Load() >= int64(finished) })
	stop()
	time.Sleep(2 * time.Second) // the followers hear of it
	done := make([]bool, bulk)
	count := 0
	for i := range done {
		if done[i] = d.got[i].Load() > 0; done[i] {
			count++
		}
		d.got[i].Store(0)
	}
	d.delivered.Store(0)
	t.Logf("%d events are finished; each node holds %s", count, sizes(c))

	d.step("nothing else going on")
	stopLive := d.publishLive(bulk)
	defer stopLive()
	time.Sleep(5 * time.Second)

	if c.binary != candidate {
		c.binary = candidate
		for _, n := range c.nodes {
			d.step("upgrading " + n.id)
			start := time.Now()
			c.stop(n)
			c.start(n)
			up := ready(n)
			c.waitPlacement(c.nodes, "after the upgrade of "+n.id, within)
			t.Logf("%s: ready %s after it started, every replica in sync %s after it was stopped", n.id, up.Round(time.Millisecond), time.Since(start).Round(time.Millisecond))
		}
	}

	victim := c.leaderOf(c.dial(), 0)
	d.step(victim.id + " loses its disk, and is filled again")
	c.kill(victim)
	c.wipe(victim)
	start := time.Now()
	c.start(victim)
	ready(victim)
	c.waitPlacement(c.nodes, "after "+victim.id+" lost its disk", within)
	took = time.Since(start)
	held := diskBytes(victim.dataDir)
	t.Logf("%s holds %.2f GiB again after %s: %.0f MiB a second", victim.id, float64(held)/(1<<30), took.Round(time.Millisecond), float64(held)/(1<<20)/took.Seconds())

	// Backups are made at multiples of the interval, so the nodes are started
	// again with one, and make theirs at the same time. A backup is a copy, and
	// the next must not follow at once.
	interval := max(20*time.Second, time.Duration(size*float64(40*time.Second)).Round(time.Second))
	d.step("restarting every node")
	c.nodeArgs = func(n *node) []string {
		return []string{"--backup-interval=" + interval.String(), "--backup-dir=" + filepath.Join(c.dir, "backups", n.id)}
	}
	for _, n := range c.nodes {
		c.stop(n)
		c.start(n)
		ready(n)
		c.waitPlacement(c.nodes, "after the restart of "+n.id, within)
	}
	d.step("backing every node up")
	mark := time.Now()
	var firstCut time.Time
	chosen := make(map[string]string)
	for _, n := range c.nodes {
		dir, cut := backupAfter(t, filepath.Join(c.dir, "backups", n.id), mark, within)
		chosen[n.id] = dir
		if firstCut.IsZero() || cut.Before(firstCut) {
			firstCut = cut
		}
		info, err := os.Stat(filepath.Join(dir, "backup.json"))
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("%s: a backup of %.2f GiB took %s", n.id, float64(diskBytes(dir))/(1<<30), info.ModTime().Sub(cut).Round(time.Millisecond))
	}
	time.Sleep(time.Second)
	stopLive()

	step(t, "the cluster is lost, and restored from the backups")
	lost := time.Now()
	for _, n := range c.nodes {
		c.kill(n)
	}
	for _, n := range c.nodes {
		c.wipe(n)
	}
	c.nodeArgs = noBackups
	start = time.Now()
	for _, n := range c.nodes {
		from := time.Now()
		if out, err := exec.Command(admin, "restore", "--from", chosen[n.id], "--data-dir", n.dataDir).CombinedOutput(); err != nil {
			t.Fatalf("restore %s: %v\n%s", n.id, err, out)
		}
		t.Logf("%s: restored %.2f GiB in %s", n.id, float64(diskBytes(n.dataDir))/(1<<30), time.Since(from).Round(time.Millisecond))
	}
	copied := time.Now()
	for _, n := range c.nodes {
		c.start(n)
	}
	ready(c.nodes...)
	c.waitPlacement(c.nodes, "after the restore", within)
	t.Logf("serving again %s after the cluster was lost: %s to copy the backups, %s to start", time.Since(lost).Round(time.Millisecond), copied.Sub(start).Round(time.Millisecond), time.Since(copied).Round(time.Millisecond))
	if time.Now().After(later) {
		t.Logf("the delayed events came due %s ago, before the restore was done", time.Since(later).Round(time.Second))
	}

	// What was acknowledged after the first backup may be lost with the
	// cluster: that is what a backup means.
	owed, after := 0, 0
	for i := range d.acked {
		switch at := d.acked[i].Load(); {
		case at == 0, i < bulk && done[i]:
		case at < firstCut.UnixNano():
			owed++
		default:
			after++
		}
	}
	step(t, "consuming the %d events that are owed; %d were acknowledged after the first backup", owed, after)
	start = time.Now()
	stop = d.consume()
	waiting, caughtUp := 0, false // those that are due already
	missing := func() (n, first int) {
		now := time.Now().UnixMilli()
		waiting = 0
		for i := range d.acked {
			if at := d.acked[i].Load(); at != 0 && at < firstCut.UnixNano() && !(i < bulk && done[i]) && d.got[i].Load() == 0 {
				if n++; n == 1 {
					first = i
				}
				if d.due[i].Load() <= now {
					waiting++
				}
			}
		}
		return n, first
	}
	deadline := time.Now().Add(max(within, time.Until(later)+within))
	for {
		n, first := missing()
		if waiting == 0 && !caughtUp {
			caughtUp = true
			took := time.Since(start)
			t.Logf("all that were due were delivered in %s: %.0f a second", took.Round(time.Second), float64(owed-n)/took.Seconds())
		}
		if n == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d of the %d events that are owed were not delivered, the first %s", n, owed, d.id(first))
		}
		time.Sleep(time.Second)
	}
	t.Logf("all of them were delivered after %s; the delayed ones were due at %s", time.Since(start).Round(time.Second), later.Format("15:04:05"))
	stop()

	twice, again := 0, 0
	for i := range d.got {
		if d.got[i].Load() > 1 {
			twice++
		}
		if i < bulk && done[i] && d.got[i].Load() > 0 {
			again++
		}
	}
	t.Logf("%d were delivered more than once, and %d of the %d that were finished before the backup were delivered again", twice, again, count)
	// The consumer was stopped with deliveries under way, at most as many as
	// it may have at a time on each partition.
	if limit := partitionCount * int(client.DefaultConsumerConfig(topic, group).MaxBufferSize); again > limit {
		t.Errorf("%d finished events were delivered again; at most %d may have been under way", again, limit)
	}
	if bad, early := d.bad.Load(), d.early.Load(); bad > 0 || early > 0 {
		t.Errorf("%d deliveries had another payload or time than was published, and %d came early", bad, early)
	}
}

// drill keeps, for every event by its number, when it was acknowledged, when
// it is due and how often it was delivered.
type drill struct {
	t            *testing.T
	c            *cluster
	topic, group string
	payload      int
	acked, due   []atomic.Int64
	got          []atomic.Int32

	delivered, bad, early atomic.Int64

	// What the producer that goes on saw during each step.
	mu    sync.Mutex
	phase string
	seen  map[string]*latencies
}

type latencies struct {
	order, count, slow, refused int
	longest                     time.Duration
}

// step begins a step of the drill.
func (d *drill) step(phase string) {
	d.t.Helper()
	step(d.t, "%s", phase)
	d.mu.Lock()
	defer d.mu.Unlock()
	d.phase = phase
}

// note records how long an event took that was published during phase.
func (d *drill) note(phase string, took time.Duration, err error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.seen == nil {
		d.seen = make(map[string]*latencies)
	}
	l := d.seen[phase]
	if l == nil {
		l = &latencies{order: len(d.seen)}
		d.seen[phase] = l
	}
	l.count++
	if took > time.Second {
		l.slow++
	}
	if err != nil {
		l.refused++
	}
	l.longest = max(l.longest, took)
}

func (d *drill) id(i int) string { return fmt.Sprintf("drill-%09d", i) }

// body returns the payload of an event: bytes that do not compress, and that
// follow from its number.
func (d *drill) body(i int) []byte {
	random := rand.NewPCG(uint64(i), 0x64726c6c)
	out := make([]byte, 0, d.payload+8)
	for len(out) < d.payload {
		out = binary.LittleEndian.AppendUint64(out, random.Uint64())
	}
	return out[:d.payload]
}

// send publishes an event until it is acknowledged or giveUp has come.
func (d *drill) send(producer *client.Producer, i int, due time.Time, giveUp time.Time) error {
	d.due[i].Store(due.UnixMilli())
	message := client.Message{MessageID: d.id(i), Topic: d.topic, Payload: d.body(i), ScheduleTS: due.UnixMilli()}
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		_, err := producer.Send(ctx, message)
		cancel()
		if err == nil || acceptedEarlier(err) {
			d.acked[i].Store(time.Now().UnixNano())
			return nil
		}
		if time.Now().After(giveUp) {
			return err
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (d *drill) producer() *client.Producer {
	d.t.Helper()
	producer, err := d.c.dial().NewProducer(client.DefaultProducerConfig())
	if err != nil {
		d.t.Fatal(err)
	}
	return producer
}

// publishAll publishes the events from up to end, all of which must be
// acknowledged.
func (d *drill) publishAll(from, end int, due time.Time) {
	d.t.Helper()
	producer := d.producer()
	defer producer.Close()
	var next atomic.Int64
	next.Store(int64(from))
	var failed atomic.Pointer[error]
	var workers sync.WaitGroup
	for range 128 {
		workers.Go(func() {
			for failed.Load() == nil {
				i := int(next.Add(1) - 1)
				if i >= end {
					return
				}
				if err := d.send(producer, i, due, time.Now().Add(2*time.Minute)); err != nil {
					failed.Store(&err)
				}
			}
		})
	}
	workers.Wait()
	if err := failed.Load(); err != nil {
		d.t.Fatalf("publish: %v", *err)
	}
}

// publishLive publishes 100 events a second from number from on until the
// function it returns is called, and says how long they took in each step.
func (d *drill) publishLive(from int) (stop func()) {
	producer := d.producer()
	quit := make(chan struct{})
	var under, publisher sync.WaitGroup
	next := from
	publisher.Go(func() {
		tick := time.NewTicker(10 * time.Millisecond)
		defer tick.Stop()
		for ; next < len(d.acked); next++ {
			select {
			case <-quit:
				return
			case <-tick.C:
			}
			i := next
			d.mu.Lock()
			phase := d.phase
			d.mu.Unlock()
			// Each by itself: one that waits for its partition's next leader
			// holds up no other.
			under.Go(func() {
				start := time.Now()
				err := d.send(producer, i, start, start.Add(time.Minute))
				d.note(phase, time.Since(start), err)
			})
		}
	})
	return sync.OnceFunc(func() {
		close(quit)
		publisher.Wait()
		under.Wait()
		_ = producer.Close()
		d.mu.Lock()
		defer d.mu.Unlock()
		phases := slices.SortedFunc(maps.Keys(d.seen), func(a, b string) int { return d.seen[a].order - d.seen[b].order })
		for _, phase := range phases {
			l := d.seen[phase]
			d.t.Logf("published during %q: %d, %d of them took longer than a second, the slowest %s; %d were not acknowledged within a minute",
				phase, l.count, l.slow, l.longest.Round(time.Millisecond), l.refused)
		}
	})
}

// consume runs a consumer of the group until the function it returns is called.
func (d *drill) consume() (stop func()) {
	consumer := d.c.dial()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	cfg := client.DefaultConsumerConfig(d.topic, d.group)
	cfg.ReconnectBackoff, cfg.MaxReconnectBackoff = 200*time.Millisecond, 2*time.Second
	go func() {
		done <- consumer.Subscribe(ctx, cfg, func(_ context.Context, delivery client.Delivery) error {
			now := time.Now().UnixMilli()
			events := delivery.Batch
			if delivery.Event != nil {
				events = append(events[:len(events):len(events)], delivery.Event)
			}
			for _, event := range events {
				i, err := strconv.Atoi(event.GetMessageId()[len("drill-"):])
				if err != nil || i >= len(d.got) || event.GetScheduleTs() != d.due[i].Load() || !bytes.Equal(event.GetPayload(), d.body(i)) {
					d.bad.Add(1)
					continue
				}
				if now < event.GetScheduleTs() {
					d.early.Add(1)
				}
				if d.got[i].Add(1) == 1 {
					d.delivered.Add(1)
				}
			}
			return nil
		})
	}()
	return func() {
		cancel()
		select {
		case <-done:
		case <-time.After(60 * time.Second):
			d.t.Error("the consumer did not stop")
		}
	}
}

func (d *drill) waitUntil(what string, within time.Duration, reached func() bool) {
	d.t.Helper()
	for deadline := time.Now().Add(within); !reached(); time.Sleep(100 * time.Millisecond) {
		if time.Now().After(deadline) {
			d.t.Fatalf("%s: not after %s", what, within)
		}
	}
}

// diskBytes adds up the files under dir.
func diskBytes(dir string) (total int64) {
	_ = filepath.WalkDir(dir, func(_ string, entry fs.DirEntry, err error) error {
		if err == nil && !entry.IsDir() {
			if info, err := entry.Info(); err == nil {
				total += info.Size()
			}
		}
		return nil // a file may go while the node runs
	})
	return total
}

func sizes(c *cluster) string {
	var out []byte
	for i, n := range c.nodes {
		if i > 0 {
			out = append(out, ", "...)
		}
		out = fmt.Appendf(out, "%.2f GiB", float64(diskBytes(n.dataDir))/(1<<30))
	}
	return string(out)
}
