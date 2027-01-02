# Deployment validation and remaining release gates

## Local single-host campaign — 2026-11-11

The gates at the end of this record need separate hosts. To find software
defects before that, the acceptance suite gained a soak (`TestSoak`), a growth
test (`TestClusterGrowsFromThreeToFive`) and a CDC failover test, run on one
Windows machine with the nodes as processes: three nodes of 384 MiB and 2 CPUs
each, encrypted WAL, `every_event` fsync, RF=3/minISR=2, replication TLS, a CDC
webhook, a slow consumer group and a dead-lettering topic, at 100 publishes per
second with bursts of 500.

It found three defects in v0.12.0, fixed in [v0.12.1](RELEASE_V0.12.1.md): a
leader that came back with an empty disk had its followers delete their logs; CDC
skipped events after a failover once anything had been dead-lettered; and every
replicated append read the log back from disk, which held the cluster to about 50
publishes per second. With the fixes, a 25-minute soak passed all seven of its
disruptions (leader lost, leader frozen, leader lost during catch-up, CDC
destination down, consumer group behind, a leader replaced by an empty node,
whole cluster lost) and ended with every acknowledged event delivered to both
consumer groups and exported. The growth test (three to five nodes, a leader lost
during the handoff, rolling restarts, an empty replacement, a removal) and the
rolling upgrade drill from v0.12.0 also passed. The v0.12.1 notes give the
figures.

This does not close the gates below. The soak ran for 25 minutes on one host, not
24 to 72 hours on separate ones; growth, drain and replacement ran as processes,
not on separate hosts or Kubernetes; power loss was not tested; and the
latencies are those of a shared desktop machine. A 24-hour run of `TestSoak` on
one machine is the next step, before the separate-host run.

## Separate-host soak — 2026-12-01

The first run of `TestSoak` with its nodes on separate machines: v0.14.2 on
four RunPod CPU pods in one data center (EU-RO-1), each on a different
physical host (their kernels' boot IDs differ). Three nodes of 2 vCPUs and 4
GB, run as `scripts/soak/local-remote-node.sh` runs them (384 MiB memory
limit, 8 MiB segments, `every_event`, encrypted WAL, replication TLS); the
soak itself on the fourth pod, 4 vCPUs. The pods reached each other through
SSH tunnels, since CPU pods have no private network: TCP only, which is all
the default membership uses.

Two hours at 100 publishes per second with bursts of 500, 100,000 delayed
events seeded, and all seven disruptions:

| Disruption | Publishes again after | Reconciled after |
|---|---|---|
| Leader lost (node2, leading two partitions, down 2m23s) | 0.3 s | 151 s |
| Leader frozen for 20 s | | 25 s |
| Leader lost while another node caught up | 0.3 s | 188 s |
| CDC destination down for 7 min (364 requests refused) | | 443 s |
| Consumer group slow, then offline, 48,484 events behind | | 434 s |
| A node replaced with an empty one (1,022 MiB lost) | | 59 s |
| Whole cluster killed and started again | 6.4 s | 13 s |

904,972 events were acknowledged; every one was delivered to both consumer
groups and exported, and the replicas' logs were equal at the end. 8,665 and
9,466 deliveries repeated an event the group had already received, about 1%.
Heap in use stayed under 250 MiB per node.

The run failed on 162 deliveries that arrived 1 to 3 ms before their time by
the clock of the soak's host, each under its right scheduled time: the nodes
delivered on time by their own clocks. The soak had no allowance for the
clocks of other hosts, which the network-partition test has; it now measures
them the same way (see [Fault testing](FAULT_TESTING.md#the-separate-host-soak)).
The pods were gone before the clocks could be compared directly.

Not shown yet: one node's resident memory rose by about 66 MiB an hour over
the two hours and the other two stayed flat, which only a longer run can tell
apart from growth that levels off. The gate asks for 24 to 72 hours; this was
two, in one data center, over SSH tunnels.

## v1.0.0 — 2027-01-02

The server and the client are those of v1.0.0-rc.3 (`c40fe05`), so what is recorded for
it below holds. Added since:

**From v0.16.0.** The `upgrade` job of nightly run 53309731102 (on `bf171e0`, the same
server) started from v0.16.0 instead of the last release candidate and passed: the
rolling upgrade, the rollback and the second upgrade under traffic, the restore from
backups that v0.16.0 made, and `TestDataDrill` with a gigabyte on each node.
`TestRollingUpgradeAndRollback` now also registers a topic schema before the upgrade,
since v1.0.0 copies schemas into the cluster's metadata by itself. Against v0.16.0 on
the development machine every node had the schema after each of the three steps, and
every partition refused an event that breaks it. All of the 641, 504 and 561 events
published during the steps were delivered.

**A failed nightly.** In the scheduled run 53284698915 on `bf171e0`, `TestPowerLoss`
failed ten seconds before its first power cut: node3 exited, because its disk was gone
(`transport endpoint is not connected`). LazyFS, which simulates the disk, had crashed.
The same LazyFS crashed on the development machine within a second with nothing but a
script writing to it, 1 time in 34. It changes its table of locks from several threads
without holding one; the race detector reports 271 conflicts with several threads and
none with one. The test now runs it with one thread, and says so when it ends before its
time. With that the test passed with `every_event` and `batch`, and with `periodic`,
where it has to find lost events, it found 22.

**Still open:** a soak of 24 to 72 hours on separate hosts with power cuts. v1.0.0 was
released without it.

## Towards v1.0.0-rc.3 — 2026-12-30

Measured on the changes since v1.0.0-rc.2, most of it on GitHub's shared runners:
one machine with 4 CPUs, three nodes as processes or containers on it.

**Gigabytes on every node** (`TestDataDrill`, nightly run 52744671525 on
`51d23af`, 1.3 million events of 4 KiB, upgraded from the v1.0.0-rc.2 release
binary). Producers publish all the time.

| Step | Measured |
|---|---|
| Data on each node | 5.25 GiB |
| Upgrade, one node after the other | every replica in sync 6.9, 8.2 and 10.3 s after the node was stopped; slowest publish 121 ms |
| A node loses its disk and is refilled | 5.12 GiB in 33 s, 159 MiB/s; slowest publish 5.3 s, while its partitions got new leaders |
| Every node restarted in turn | slowest publish 1.5 s |
| Every node backed up | 5.13 GiB in 78 to 108 s; slowest publish 1.1 s |
| Cluster lost and restored from the backups | serving after 2 min 23 s, of which 1 min 45 s copied the backups |
| The 1,182,758 events that were owed | all delivered, none twice; 256,000 a second once due |

Run 52753652748 on `3e1ad77`, where a replica also fetches message IDs, gave
figures of the same size: every replica in sync 9.1 to 13.3 s after an upgraded
node was stopped, 5.12 GiB refilled in 22 s, and serving 1 min 56 s after the
cluster was lost. So did run 52815518586 on `a3c9c16`: 8.5 to 11.8 s, 32 s, and
2 min 37 s. The slowest publish while the node was refilled took 1.8 s there. In
run 52791937822 on `e6ec772`, before the next paragraph's fixes, one had taken
12.6 s.

**Power cuts on a real filesystem.** `TestPowerLoss` with the nodes' data on ext4
and on XFS, which are shut down (`EXT4_IOC_SHUTDOWN`, `XFS_IOC_GOINGDOWN`) with
what is in memory dropped. With `every_event` and `batch` nothing acknowledged was
lost. With `periodic`, which does not promise it, 99 events were lost on ext4 and
109 on XFS. It runs every night, with six cuts of one node and three of all at
once. The disk's own cache is not cut by this. See
[Fault testing](FAULT_TESTING.md).

**Takeover.** With 2 million events in 4 partitions, the partitions of a killed
leader took publishes again after 6.2 and 6.3 s, where v1.0.0-rc.2 needed 8.9 and
10.1 s and more with a longer log. A dead leader has been noticed sooner since:
5.6 and 5.7 s with 100,000 events, of which 5 are `--failure-timeout`.

**A leader that is back at once, without its disk.** That one slow publish led to a
test with a few hundred publishes waiting while it happens:
`TestLeaderThatIsBackEmptyDoesNotHoldPublishesUp` takes the disk of whichever node
leads three times in a row. Before the fixes the slowest publish took 35.9 s and
publishes were refused 6,008 times for want of a quorum, although two nodes held
the log. With them the slowest took 4.6 to 5.5 s in the nightly, 5.4 to 6.8 s on
the development machine, and none was refused.

**Message IDs of removed events.** `TestMessageIDsOutliveTheNodesThatRecordedThem`
replaces the three nodes one after the other and publishes 6000 events again that
had been delivered and removed. Without the change of this version all 6000 were
accepted a second time; with it none.

**Five hours of load.** `TestSoak` ran for 4 h 51 min three times at once (run
52723107812 on `ba19763`): built with cgo as the image is, built without as the
release binaries are, and with all seven disruptions. 5,758,175 events were
accepted. Every one was delivered to both groups, or dead-lettered where it was
meant to be, and exported; none came early, and the replicas' logs were equal at
the end. With the disruptions 1.4% of the deliveries repeated an event, without
them fewer than 1 in 30,000. After a killed leader the partitions took publishes
again within 7.8 and 10.5 s, and after the loss of the whole cluster within 15.1 s.

The run with cgo failed for growing memory, and there was a leak. The resident
memory of the nodes that led partitions rose for two hours and stayed at 300 MiB
for the other three; without cgo it stayed at 260 MiB after the first hour. But
with cgo what is held outside the Go runtime went on growing, by about 13 MiB with
each hourly scan of the duplicate stores; the server gives Go less to make up for
it. The C library kept what
Pebble's block cache had freed. With a scan every 20 seconds it rose to 84 MiB
within seven minutes, and with the fix it goes back to between 6 and 30 MiB. The
soak now judges the second half of a run, when caches are filled, and has a limit
for memory outside the Go runtime.

**The same five hours with the fix.** All three passed (run 52780677233 on
`a9bd293`, before the changes to publishes and takeovers described above).
5,781,214 events were accepted; each was delivered to both groups or dead-lettered
as intended, and exported, and none came early. After a killed leader the
partitions took publishes again within 5.1 and 8.0 s, after the loss of the whole
cluster within 11.9 s.

| Built with cgo, memory outside the Go runtime | Without the fix | With it |
|---|---|---|
| node2, median of the last half hour | 64 MiB | 15 MiB |
| node3, median of the last half hour | 60 MiB | 2 MiB |
| Over the last two hours | rising with each scan | node2 between 0 and 19 MiB |

The resident memory of the nodes that led partitions stayed between 285 and 302 MiB
from the third hour on, with a limit of 384 MiB, and around 265 MiB without cgo.
Whether anything grows more slowly than these runs can show is for the long run
below.

**And with the released v1.0.0-rc.3.** All three passed again (run 53028287836 on
`c40fe05`). 5,780,594 events were accepted, and each was delivered to both groups or
dead-lettered as intended, and exported; none came early. After a killed leader the
partitions took publishes again within 5.0 and 7.9 s, after the loss of the whole
cluster within 11.9 s. Memory outside the Go runtime stayed below 10 MiB at the
median of every half hour in the steady run with cgo.

**Nodes on hosts of their own.** `scripts/soak/ssh-nodes.sh` runs `TestSoak` with
its nodes on three machines and can switch these off and on. It was tried for 20
minutes with stand-ins on one machine. The gate below, 24 to 72 hours on separate
hosts with power cuts, is open.

## v1.0.0-rc.2 — 2026-12-29

CI (`production-checks`, run 52533657367 on `3f2fcf5`) passed all 5 jobs.
Nightly CI (`nightly-acceptance`, run 52533676466 on `3f2fcf5`) passed 4 of its
5 active jobs (`power-loss`, `upgrade` from `v1.0.0-rc.1`, `containers`,
`remote-soak`). In `processes`, one of the three runs of
`TestDeadLettersAreRetriedAfterAFailover` failed. The test killed the leader
0.6 seconds after the first event, before the followers had been sent its dead
letters, and expected the next leader to list them. The next leader delivers
such events again instead, so none is lost. The test now waits for the copies,
and `TestFailedEventsAreNotLostWhenTheirLeaderDiesAtOnce` checks the other case.
Run 52548226994 on `39f4c53`, which has these tests and the same server code,
passed all 5 active jobs, with the 26 process tests passed three times each.

The tag adds only documentation and that test to `3f2fcf5`. The rolling upgrade
from `v0.16.0` and the rollback passed on `765f570`. Multi-host 24–72 hour soak
and real-disk power-cut gates remain open before `v1.0.0`.

## v1.0.0-rc.1 — 2026-12-16

CI (`production-checks`) on PR #68 (run 49855360888 on `df870b0`) passed all 6
jobs (`go`, `fault-campaign` including Raft-replicated schema registration,
follower forwarding, restart, and zero-conflict verification,
`dashboard-and-chart`, `go-security`, `production-chart-startup`, and
`GitGuardian`). Nightly CI (`nightly-acceptance`, run 49819959914 on `v0.16.0`
`50eb58a`) passed all 5 active jobs (`power-loss`, `upgrade`, `containers`,
`processes`, `remote-soak`).

Local Linux WSL (`-race`, Rust cgo, `CGO_ENABLED=0`, acceptance) and Windows
`amd64` (`CGO_ENABLED=0`, acceptance) runs also passed on the Raft-replicated
schema changes. Multi-host 24–72 hour soak and real-disk power-cut gates remain
open before `v1.0.0`.

## v0.16.0 — 2026-12-16

CI (`production-checks`) on PR #66 (run 49779139519 on `a4bc82c`) passed all 6
jobs: `go` (Rust `cargo test --locked`, `go test -race` with `CGO_ENABLED=1`,
pure-Go `CGO_ENABLED=0`, 5-platform release cross-builds), `fault-campaign`
(including `TestProducerHedgingAndFailoverAcrossLeaderStepDown`,
`TestConsumerReconnectCheckpointResumeAndSyncManualAckAcrossLeaderStepDown`,
and `TestSchemaRegistryHTTPAdminAndCLIEndToEnd`), `dashboard-and-chart`,
`go-security` (`govulncheck` + `cargo audit`), `production-chart-startup`
(Trivy image scan, `TestNetworkPartitions`,
`TestRestartInContainersWithABacklogLargerThanTheirMemory`, and Kubernetes kind
smoke test), and `GitGuardian`.

Local Linux WSL (`go1.26.12`, `cargo 1.95.0`) runs additionally passed
`cargo test --locked`, `CGO_ENABLED=1 go test -race -count=1` across all 18
touched packages with zero data races, `CGO_ENABLED=0` builds and tests, and
all 3 new acceptance tests; Windows `amd64`/`386` runs passed vet, builds,
all 18 touched package suites, `TestLeaderReplacedByAnEmptyNode`, and all 3
new acceptance tests.

This does not close the gates below: every run was on one host.

## v0.15.0 — 2026-12-15

CI (`production-checks`) on the release code (PR #64, run 49669339008 on
`b4f9481`) passed all 6 jobs: `go` (Rust `cargo test --locked`,
`go test -race` with `CGO_ENABLED=1`, pure-Go `CGO_ENABLED=0`, 5-platform
release cross-builds), `fault-campaign`, `dashboard-and-chart`, `go-security`
(`govulncheck` + `cargo audit`), `production-chart-startup` (Trivy image scan,
`TestNetworkPartitions`,
`TestRestartInContainersWithABacklogLargerThanTheirMemory`, and Kubernetes kind
smoke test), and `GitGuardian`.

Nightly CI (`nightly.yml`, run 49669334938 on `b4f9481`, `baseline=v0.14.3`)
passed all 5 active jobs: `upgrade` (rolling upgrade and rollback against
`v0.14.3`), `power-loss` (LazyFS in `every_event` and `batch` modes),
`remote-soak`, `processes`, and `containers`.

Local Linux WSL runs on the PR #63 code additionally passed
`cargo test --locked`, the full `CGO_ENABLED=1 go test -race -count=1
./internal/... ./pkg/... ./cmd/...` suite with zero data races, and
`CGO_ENABLED=0` builds and tests; Windows `amd64` runs passed vet, builds, and
the modified package suites. Review of the release found that a schema file
v0.14.3 accepted but full JSON Schema validation cannot compile (reproduced
with a lookahead `pattern`) stopped the node at startup; `b4f9481` loads such
a version with the v0.14.3 checks and a warning instead.

This does not close the gates below: every run was on one host.

## v0.14.3 — 2026-12-15

CI (`production-checks`) on PR #58 (run 49528851009) passed every job: Rust
`cargo test --locked`, `go test -race` (`CGO_ENABLED=1`), pure-Go `go test`
(`CGO_ENABLED=0`), 5-platform release cross-builds, `fault-campaign`,
`dashboard-and-chart`, `go-security` (`govulncheck` v1.11.0 + `cargo audit`),
and `production-chart-startup` (Trivy image scan, `TestNetworkPartitions`,
`TestRestartInContainersWithABacklogLargerThanTheirMemory`, and Kubernetes kind
smoke test).

Local Linux WSL runs on the same fixes additionally passed the full 20-test
runnable acceptance suite including `TestRollingUpgradeAndRollback` against
`v0.14.2` and `TestPowerLoss` under LazyFS in both `every_event` and `batch`
fsync modes, and Windows `amd64` runs verified locked-file DLQ cleanup
(`TestDLQCompactionLockedOldFile`).

This does not close the gates below: every run was on one host.

## v0.14.2 — 2026-12-01

The nightly workflow on the commit of the last fix (run 46621808148)
ran the acceptance suite three times in a row, the container
suite three times, the rolling upgrade from v0.14.1 with a rollback,
`TestPowerLoss` with `every_event` and `batch`, and the soak's remote mode
against three nodes driven by command; all passed. The soak (20 minutes at 50
publishes per second with bursts, encrypted WAL, `every_event`, three
disruptions) delivered 15 events a second time to each consumer group over
the whole run; the same job on v0.14.1, in the scheduled run of 30 November
(run 46432144133), repeated 848. CI on the pull request (run
46621802666) passed every job.

The container suite's partition test spent up to 90 seconds, in one run of
three, re-reading a replica whose log changed while the test compared the
replicas at the end. It did so on v0.14.1 too (run 46432144133); the test
passed each time.

This does not close the gates below: every run was on one host.

## v0.14.1 — 2026-11-23

The nightly workflow ran the acceptance suite three times in a row, the
container suite, the rolling upgrade from v0.13.1 with a rollback,
`TestPowerLoss` with `every_event` and `batch`, and the soak's remote mode
against three nodes driven by command; all passed (run 44997241289). Its run
before that failed once in the snapshot catch-up test, which had waited for a
copy the node did not need; the test now has its leaders keep their logs. This
entry first said the upgrade started from v0.14.0: a nightly run started by
hand took the catch-up comparison's default release, v0.13.1, and the workflow
now starts from the last release. After the release, the published Windows
binaries passed the rolling upgrade from v0.14.0 to v0.14.1 with a rollback,
with no event delivered twice.

The soak ran for 40 minutes at 450 publishes per second on one GitHub runner
with v0.14.0 and with this release in turn (`catchup_ab` with profiles, run
44899806945; three nodes of 2 CPUs and 384 MiB). Each of the two nodes that led
partitions used 30 to 42 percent of a core with v0.14.0 and 19 to 24 percent
with v0.14.1; the median publish took 2.8 and 2.5 ms, the slowest 1,445 and
724 ms. Neither refused a publish or delivered an event early.

The compressed soak that v0.13.1 failed ran again on RunPod (three nodes as
processes on one 4-vCPU host, 384 MiB each, `every_event`, 8 MiB segments, 4
hours at 450 publishes per second with bursts of 1,200) and passed all seven
disruptions: 6,690,058 events accepted, every one delivered to both consumer
groups and exported, none refused or early. The disruptions reconciled in 304,
23, 344, 877, 902, 47 and 67 seconds; the consumer group that fell 387,051
events behind was back in step 44 seconds after it returned, with publishes
held at 450 per second, where v0.13.1 fell to about 180 and did not catch up.
Heap in use stayed under 250 MiB per node and each node's data peaked at 9.3
GiB, within 13 MiB of its file sizes. The soak allowed 45 minutes per
disruption instead of 15; none needed it.

It also counted repeated deliveries for the first time at this size: 245,686
for one group and 266,049 for the other, all when leadership moved. A node
that returns is handed its partitions back as soon as its log has caught up,
before it has been copied what the groups finished while it was away, and
delivers that again; and later in the run a follower that took over repeated
thousands of events too. v0.14.0 has the same code for both. The
[v0.14.1 notes](RELEASE_V0.14.1.md) give the figures.

This does not close the gates below: every run was on one host; LazyFS models
a page cache, not a disk that loses its own writes; and the remote mode ran
against processes on one runner, not separate hosts.

## v0.14.0 — 2026-11-20

The long tests moved to GitHub-hosted runners. The compressed soak's
consumer-group catch-up (450 publishes per second, a group stopped for 14
minutes and about 390,000 events behind, nodes of 2 CPUs and 384 MiB) ran on
one runner with each server in turn (`nightly.yml`, `catchup_ab`). v0.13.1
reconciled after 50 minutes, with publishes at a median of 405 per second and
28 at the worst; v0.14.0 after 17 minutes, with publishes held at 450 and a
median publish latency of 13 ms instead of 63. Its first run failed this
release: a bug in the new completion blocks delivered finished events again
and a group with 4 credits fell 1.6 million behind. The fix came with a test
that checks the blocks against a plain model.

Power cuts were tested for the first time, with LazyFS dropping what the nodes
had not synced (`TestPowerLoss`): single nodes six times, then all three at
once. With `every_event` and `batch` fsync every acknowledged event was
delivered, in WSL2 and on a GitHub runner; with `periodic`, which acknowledges
before it syncs, an acknowledged event was lost, as the control expects. The
nightly workflow also ran the rolling upgrade from v0.13.1 with a rollback (60
events delivered twice in the rollback phase, as the notes describe) and the
soak's remote mode against three nodes driven by command.

This does not close the gates below: the soaks were short repeats of one
disruption, on one host each; LazyFS models a page cache, not a disk that
loses its own writes; and the remote mode ran against processes on one runner,
not separate hosts.

## v0.13.1 — 2026-11-18

The first 24-hour run of `TestSoak` ran on RunPod, not on a desktop. It used one
4-vCPU Linux host with the nodes as processes, in the configuration of the
local campaign above. v0.13.0 failed it, and v0.13.1 fixes what it found.

**v0.13.0: failed at 7.9 hours.** At the third disruption (a leader lost while
the slow consumer group caught up), 16,107 acknowledged events had never been
delivered to that group, and publishes had fallen from about 90 per second to
9. Local soaks with node profiles reproduced both problems. Held-back events
were queued for redelivery as one span, which older events kept resetting. The
client held acknowledgements, which capped a 4-credit group at 80 events per
second per partition. The fsync coalescer never wrote segment indexes, so after
a node was killed every point read decrypted its segments from the start.

**2-hour runs of the fixes.** Both passed all seven disruptions with every
acknowledged event delivered to both groups and exported. The second build,
with the scheduler, replication and allocation changes, accepted 900,496 events
(772,635 before). Its shortfall against the target rate was 16,214 events
(144,054 before). It reconciled the disruptions in 160, 24, 199, 439, 552, 26
and 14 seconds. Publishes held about 100 per second with a 3–5 ms median through
the slow group's catch-up (30–50 per second before). The scheduler's hydrator
took 5–15% of a leader's CPU (48–62% before).

**First 24-hour run of the fixes: stopped at 5.5 hours.** Nothing was lost.
From about four hours on, the nodes held more than their 384 MiB limits. They
refused 612,046 publishes within 80 minutes and fired some scheduled
events up to five minutes late. A heap profile showed Pebble's dedup memtables
(225 MiB) and block cache (43 MiB) on the Go heap. v0.13.1 sizes both from the
memory limit. Four dedup stores holding 1.2 million IDs each then take 39 MiB of
heap instead of 525 MiB.

**Second 24-hour run of the fixes: failed at 7.6 hours, on disk.** Memory
held: heap in use stayed at 100–250 MiB per node, and publishes ran at about
100 per second with a 1.6 ms median for 6.5 hours. Then the disk guard refused
every publish (95.8% of the 40 GB disk), followers rejected appends for the
same reason, and the third disruption failed when its partitions took no
publishes within 15 minutes. The nodes' files added up to 13.5 GiB. A
diagnostic run on the same host found the rest: on XFS, every sealed segment
held about twice its size in blocks reserved past its end, which XFS never
freed while the segment stayed open. v0.13.1 truncates a segment to its own
length when it is sealed or opened.

**Compressed run of the release build.** About the data of 18 hours at 100
publishes per second, in 4 hours at 450 per second with 8 MiB segments and the
same durability settings. A first host for it was replaced: its disk stalled
for about 30 seconds at a time, even with nothing running. The run failed at
2.7 hours, at its fifth disruption, on capacity. The first four reconciled in
303, 27, 479 and 940 seconds at a steady 450 publishes per second, with none
refused, lost or early. Memory held (heap in use at most 258 MiB per node), and
each node's disk use stayed within 22 MiB of its files' 7.2 GiB. The fifth
disruption stops the slow consumer group for 14 minutes, which left it 391,000
events behind. Its catch-up made the nodes CPU-bound, mostly on Pebble
compactions (58% of a node's CPU, against 36% in steady state). Publishes fell
to about 180 per second, and the group took about 200 events per second, too
few to catch up within the 15 minutes the soak allows. At 100 publishes per
second the same disruption had reconciled in 552 seconds. Scheduled events
fired up to 122 seconds late around the leader kills. Making catch-up cheaper
is the next release's work.

**What was run.** The unit suites passed, with the race detector clean on the
changed packages. The acceptance suite passed on processes on one Windows
machine, and again in CI on the merged code (the fault campaign in
996 seconds, and the container tests).
The soaks above ran on one host, so the separate-host soak gate below stays
open. The release's own checks are recorded on its release page.

**The release.** Released from `78c06ac`. Checks on the release itself:
pull-request and `main` CI; the release workflow's image scan (no fixable HIGH or
CRITICAL findings) and its network-partition and memory-limited restart tests on
the exact image; a local smoke test of that image under a 512 MiB limit; and
`TestRollingUpgradeAndRollback` with the checksum-verified Windows binaries of
v0.13.0 and v0.13.1, which passed in 131.71 s with 796, 749 and 650 acknowledged
events in its three phases, all delivered, none early, none delivered more than
once, and replica logs in agreement after each phase.

## v0.13.0 — 2026-11-13

Two growths found after v0.12.2 are stopped, and the take-up guard's firing on
ordinary restarts (see v0.12.2 below) is removed at its cause.

**Consumer progress.** A group's completion floor stopped at the first entry it
does not take: another topic's event in the same partition, or the term-start
record each new leader writes. So after the first failover every group kept
its progress as per-event records until the entry left the log. The redelivery
sweep now raises the floor over such entries and the group's completed events.
An in-process test with two topics interleaved on one partition ends with the
group's floor at the end of the log and no records left; without the change
the floor stays at offset 0 with 10 records above it.

**Metadata log.** Raft's default snapshot threshold (8,192 entries) meant the
metadata log was never snapshotted and every start replayed all of it. It is
now snapshotted every 128 entries and at a clean stop, and a starting node
acts on the committed assignments only once its copy is current. In the
acceptance suite's node logs, restarted nodes of the build before the
readiness condition was complete declined 3 stale epoch-1 assignments met
during the replay; the release build declined none. Its 3 remaining declines
were at current epochs, where another replica held more of the log, which is
what the guard is for. The suite kills its nodes, and none reached 128
entries, so it did not start a node from a snapshot; unit tests cover that.

**Tests thought flaky.** `TestIsolation_AcknowledgementsBelongToTheirRecipient`
failed twice in CI (2026-10-13 and 2026-10-21), both before the per-IP rate
limiter's out-of-order timestamp stall was fixed on 2026-10-21; it then passed
600 local runs, 300 of them under `-race` with `GOMAXPROCS` 1 and 2, and every
CI run since. `TestClusterRestoredFromBackups`, whose log comparison race was
fixed on 2026-10-27, passed 5 of 5 runs. Neither needed a change.

**What was run.** The unit suites, and the acceptance suite on processes on one
Windows machine, passed with the changes; the container tests, the soak and the
upgrade drill were skipped there, the container tests running in CI. The
release's own checks are recorded on its release page. The environment gates
below are unchanged by this release.

**The release.** Released from `193d788`. Checks on the release itself:
pull-request and `main` CI; the release workflow's image scan (no fixable HIGH or
CRITICAL findings) and its network-partition and memory-limited restart tests on
the exact image; a local smoke test of that image under a 512 MiB limit; and
`TestRollingUpgradeAndRollback` with the checksum-verified Windows binaries of
v0.12.2 and v0.13.0, which passed in 131.69 s with 679, 621 and 718 acknowledged
events in its three phases, all delivered, none early, and replica logs in
agreement after each phase. 2, 2 and 1 events were delivered more than once.

## v0.12.2 — 2026-11-12

The v0.12.1 upgrade drill left two observations open. Both were examined with
the drill rerun under a trace of every redelivered event.

**Redeliveries.** The last phase redelivered 74 to 137 events across four runs,
the first two phases at most 10. Each burst was one leader, restarted and back
before the others saw it go, delivering again every event its consumer group had
completed on that partition in the phase. The cause was a defect in how a
restarted node reads a group's progress, present since v0.9.0 and fixed in
[v0.12.2](RELEASE_V0.12.2.md): the floor raised when a partition starts was
taken as the group's highest completed offset before the completions recorded
above it had been read. The last phase was the one hit because its group's floor
could not pass the previous phase's entries of another topic, so all its
progress was in those records. With the fix the last phase redelivered 3 and 5
events in two runs. Nothing was lost in any run.

**A second cause.** The drill of the first v0.12.2 build, run with its release
binaries before publication, still redelivered 38 events in its last phase.
Further runs, traced per event and then with the dispatcher's decisions logged,
found bursts of 5 to 13 redeliveries a few milliseconds apart at a leader, of
events acknowledged up to seconds before, in 6 of 10 traced runs and in every
phase. Each burst was a redelivery scan that came in while an acknowledgement
raised its group's floor: the new floor was stored, and the records below it
removed, before the floor was raised in memory, and the scan found neither.
Raising the log start on compaction had the same order, which is why groups
waiting behind another topic's entries were hit hardest. The fix, also in
v0.12.2, removes the records only after the floor is raised in memory. In six
runs with both fixes every redelivery was of an event delivered just before
its node was killed, at most 4 in a phase. The first build was not published;
its tag and draft release were replaced.

**The take-up guard on ordinary restarts.** The committed assignment did not
lag. A node that starts replays the cluster's metadata log from the beginning,
having no snapshot of it yet, and its leadership loop ran during that replay and
saw the first assignments, which named it leader at epoch 1. v0.12.1's guard
declined them. v0.12.0 has no guard, but for a restarted process with its disk
two older checks hold: a partition refuses an epoch below the one it has durably
accepted (its logs show `epoch regression: 1 < 3` on such restarts), and a
follower refuses log entries and consumer progress from a leader whose epoch is
below its own. A node can take back the exact epoch it held, when it is still the
committed leader; with its log intact that is correct. After a power loss with
`batch` or `periodic` fsync its log could end before its followers' at that
epoch; v0.12.1 declines that, and v0.12.0 has not been tested in it.

**The release.** Released from `0632aa8`. Checks on the release itself:
pull-request and `main` CI; the release workflow's image scan (no fixable HIGH or
CRITICAL findings) and its network-partition and memory-limited restart tests on
the exact image; a local smoke test of that image under a 512 MiB limit; and
`TestRollingUpgradeAndRollback` with the checksum-verified Windows binaries of
v0.12.1 and v0.12.2, which passed in 131.39 s with 631, 662 and 622 acknowledged
events in its three phases, all delivered, none early, and replica logs in
agreement after each phase. 1, 32 and 1 events were delivered more than once;
the rollback phase runs v0.12.1 nodes, which still have both defects. The
environment gates below are unchanged by this release.

## v0.12.1 — 2026-11-11

Released from `2e8a8d7`: the three fixes of the campaign above, Go 1.26.11 for
`GO-2026-6859`, and release documentation. Checks on the release itself:
pull-request and `main` CI; the release workflow's image scan (no fixable HIGH or
CRITICAL findings) and its network-partition and memory-limited restart tests on
the exact image; a local smoke test of that image under a 512 MiB limit; and
`TestRollingUpgradeAndRollback` with the checksum-verified Windows binaries of
v0.12.0 and v0.12.1, which passed in 124.34 s with 612, 651 and 631 acknowledged
events in its three phases, all delivered, none early, and replica logs in
agreement after each phase.

Two observations from that drill, the redeliveries of its last phase and the
take-up guard firing on ordinary restarts, were examined the same day; the
v0.12.2 section above has the results. The environment gates below are unchanged
by this release.

## v0.12.0 — 2026-11-09

Released from `1704f5a` (the v0.12.0-rc.2 source plus release documentation). The
candidate's fixes listed below as "not yet released" shipped in it. Checks on the
release itself: pull-request and `main` CI; the release workflow's image scan (no
fixable HIGH or CRITICAL findings) and its network-partition and memory-limited
restart tests on the exact image; a local smoke test of that image under a 512 MiB
limit; and `TestRollingUpgradeAndRollback` with the checksum-verified Windows
binaries of v0.11.0 and v0.12.0, which passed in 125.41 s with 679, 624 and 586
acknowledged events in its three phases, all delivered, none early, and replica
logs in agreement after each phase (20, 1 and 9 delivered more than once). The
environment gates below are unchanged by this release.

## Release candidate v0.12.0-rc.1 — 2026-11-06

**Release hold, 2026-11-09:** the subsequent
[main image scan](https://github.com/jatin711-debug/cronos_db_golang/actions/runs/42603851217)
flags `golang.org/x/net` v0.60.0 for CVE-2026-78661, fixed in v0.62.0.
The passed scans below describe November 6 evidence, not current clearance.
The dependency is being updated; a newly built and scanned candidate is required
before promotion. The rc.1 and rc.2 draft releases and their artifacts were
removed on 2026-11-11, after v0.12.0 shipped.

PRs #25 and #26 are merged. The candidate is pinned to
`08be93b61f8e4f510c61ed2708c7ebf665335143`. It remains a **draft prerelease**;
passing these checks does not close the target-environment gates below.

- [Merged-source CI](https://github.com/jatin711-debug/cronos_db_golang/actions/runs/42214183750)
  passed Go/race/pure-Go checks, dependency security, the fault campaign,
  dashboard/chart checks and production chart startup.
- [Release workflow](https://github.com/jatin711-debug/cronos_db_golang/actions/runs/42214272737)
  built all five binary targets and staged the tested Linux amd64 image archive.
  Trivy passed the fixable HIGH/CRITICAL threshold. Network partitions passed
  in 135.90 s: all 2,682 acknowledged events were delivered. The memory-limited
  restart passed in 60.86 s: all 16,331 acknowledged events were delivered;
  another 53 publish attempts failed and were not counted as acknowledged.
- Candidate-source recovery tests passed on Windows amd64 without cgo:
  partition recovery contracts (18.708 s), storage recovery contracts (1.222 s),
  and the three-process backup-restore acceptance drill (169.117 s). These
  include pending CDC exports, DLQ records, consumer progress, deduplication,
  scheduled work and refusal of invalid backup/format inputs. CDC/DLQ coverage
  here is component-level, not a production-sized external-sink drill.
- Checksum-verified Windows release binaries for v0.11.0 and v0.12.0-rc.1
  passed a rolling upgrade, rollback and second upgrade under traffic. The
  finalized harness passed in 125.570 s (test body 124.53 s), acknowledging
  628, 625 and 654 events in its three phases. Every acknowledged event was
  delivered, none early, and replica logs agreed after each phase. There were
  8, 4 and 103 events delivered more than once respectively, permitted by the
  at-least-once contract. This small local drill uses development mode,
  replication TLS, RF=3/minISR=2 and batch fsync. It establishes compatibility
  for that binary pair and exercised data, not arbitrary downgrade safety.

The staged image's recorded `IMAGE_ID` is
`sha256:aadd7babcb58ee04a302a34ed5babf6883cd19279ab76e587251bcde02d4b457`.
Its compressed archive SHA-256 is
`cdf2260577ba76b4adcd13bdc2002573542c6532e7460d05e3041734d0b94f6e`.
This identifies the staged artifact; no registry digest or signed publication
provenance is claimed. The draft's assets held checksums, the image scan, the
local recovery/upgrade logs and an evidence manifest until it was removed.

The reusable drill is `TestRollingUpgradeAndRollback` in `tests/acceptance`.
Set `CRONOS_BINARY` to the candidate executable and
`CRONOS_UPGRADE_FROM_BINARY` to the compatible prior executable, then run:

```sh
go test -tags acceptance -run '^TestRollingUpgradeAndRollback$' -count=1 -v -timeout 15m ./tests/acceptance/
```

The drill skips when the prior binary is unspecified. The candidate tag is
unchanged: this test and evidence record are a follow-up to its source.
Still open: the independent-host 24-hour soak, production-sized CDC/DLQ/upgrade
drills, disk/backlog operating bounds, target-storage power-loss evidence and
signed publication. The next environment step is three disposable hosts with
the intended storage; none has been connected in this session.

## Dedicated production candidate — closure criteria, 2026-11-05

The first production deployment is dedicated to one application/operator.
Schemas are managed as configuration. Shared-tenant storage/in-flight quotas,
live schema registration and forced manual rebalance are excluded from this
release scope; membership-driven reconciliation remains supported. This scope
decision does not claim those excluded features were implemented.

Schema files must be distributed identically to every node before startup.
Malformed/unreadable files, unknown types and duplicate versions now stop startup
instead of silently removing validation. A topic with no schema still accepts
arbitrary payloads. Deployment preflight must compare the expected topic/version
inventory on every node using `schema-list`/`schema-get`, and verify a known-invalid
payload is refused. Use only the documented schema keyword subset.

Product fixes in this candidate (not yet released):

- Publish response failures include `error_code`. Updated SDKs report internal
  failures as `ErrorKindInternal`, exhausted leadership refusals as
  `ErrorKindLeaderChange`, and authentication/permission failures as
  `ErrorKindAuth`. Old servers retain the legacy response fallback; an internal
  error can occur after append, so retries must preserve message ID and payload.
- A valid non-admin dashboard token receives HTTP 403 and "Admin access required";
  missing/invalid credentials still receive HTTP 401.
- Schema loading fails closed and a failed reload preserves the active registry.

### Reference test profile

These are acceptance targets to establish, not measured capacity or a hardware
purchase recommendation. Use disposable staging instances on three separate Linux
amd64 hosts/failure domains, initially 4 vCPUs, 8 GiB RAM and 100 GiB persistent SSD
per node. Record actual disk model/storage service, filesystem and cache semantics.
Use replication factor 3, minimum in-sync replicas 2, TLS, JWT/RBAC, encryption at
rest and `every_event` fsync. Pin the exact commit and image digest throughout.

- Run for 24 hours at 100 events/s; once per hour burst to 500 events/s for 60 s.
  Use 1 KiB payloads normally and 64 KiB for 1% of events, unique message IDs,
  dedup enabled, and a mix of immediate and delayed schedules. Seed 100,000
  delayed events before injecting failures. Increase this envelope only after
  it passes and disk/memory headroom is measured.
- Require zero lost acknowledged events and zero early deliveries. Track every
  acknowledged ID through delivery and, when enabled, CDC export. Record
  duplicates separately under the at-least-once contract.
- Under healthy steady load, target publish p99 <= 250 ms and scheduling
  lateness p99 <= 1 s; no unexpected refusals. Report the same metrics separately
  for bursts and disruptions instead of hiding them in whole-run averages.
- After losing one host, target resumed publish/delivery service within 60 s.
  After a full backup restore, target service recovery within 30 minutes and
  zero loss of events acknowledged before the backup's recorded cut. Measure
  actual backup age separately; later acknowledgements are outside that cut.
- Include slow consumers, a failed CDC destination, disk pressure, 3-to-5 node
  growth, drain/replacement and leader loss during catch-up. Do not proceed to
  another disruption until the ledger and replica state reconcile. Record
  memory, disk, pinned retention and DLQ journal growth; unexplained unbounded
  growth or inability to recover within the envelope fails the gate.
- Test the intended upgrade from v0.11.0 on copied data. Verify the documented
  on-disk format boundary before rollback; never assume a downgrade is safe.
  Test controlled host/power loss only on disposable infrastructure using the
  intended storage. A process kill or VM reboot is not a physical power-cut test.

### Current evidence and remaining work

Local Windows amd64, CGO-disabled checks passed for the SDK/API and the schema/server
packages. Regression coverage includes post-append replication failure followed by
same-ID recovery, SDK failure classification and old-server fallback, HTTP 401/403,
and corrupt/duplicate schema loading. Dashboard tests/build passed.
`TestClusterRestoredFromBackups` passed in 142.121 s on this workstation during this
change, before the subsequent schema-startup hardening. That test covers scheduled
work and consumer progress; it does not close pending-CDC/DLQ recovery, upgrade,
physical-host failure, or final-image gates. The raw local run is recorded under
`build/production-contract-restore.log` (an ignored local artifact).

The independent-host soak, target-storage power-loss campaign, complete
CDC/DLQ/upgrade drills, bounded-operation measurements and final candidate
CI/security/provenance evidence remain required. No separate staging hosts have
been provided in this session. Local evidence and explicit scope exclusions do
not close these environment gates.

## Local remediation validation — 2026-11-05

Candidate: working-tree changes on `579fd79a15b84cf4bcc7bda878aee6fa9d665fc6`.
Local image `cronos-db:audit-fixes-final` (also tagged `cronos-db:ci`):
`sha256:22ee76ee3f088cf433bcd4628081f2538856d105a9aa56d22290ca67053c4632`.
This image was not published. Evidence is in
[`audit-probes/2026-11-05/remediation/`](audit-probes/2026-11-05/remediation/).

- Fixed CDC cursor recovery, production cluster validation/readiness, misleading
  manual rebalance success, and missing per-subject publish-rate configuration.
  The changed Windows Go packages passed their regression suite. Earlier dashboard
  tests/build passed; chart assertions and `git diff --check` also pass.
- The final Docker image builds successfully. Trivy 0.75.0 with a freshly downloaded
  database reports zero fixable HIGH/CRITICAL findings in Debian packages and both
  Go binaries. The previous image had two APT package findings. Runtime-layer cache
  bypass, package upgrades and a minimum APT version check close those findings.
  This thresholded result does not claim zero vulnerabilities of every severity.
- `cargo audit` passes on the updated Rust lockfile (23 dependencies).
- Final-image `TestNetworkPartitions` passes (258.97 s): isolated nodes, asymmetric
  link failure and total partition, followed by replica-log agreement.
- Final-image `TestRestartInContainersWithABacklogLargerThanTheirMemory` passes
  (172.96 s). Of 16,384 attempts at 64 KiB each, 16,370 were acknowledged and 14
  failed quorum admission. All acknowledged events were delivered after killing
  and restarting every node with 1,023 MiB pending. Peak sampled memory was 209 MiB
  per node against a kernel-enforced 384 MiB limit; no node was OOM-killed.
- Five-worker kind smoke passes on Kubernetes v1.37.0: five Cronos pods placed on
  separate workers, TLS/auth/key-permission checks, rolling restart and recovery
  with the first pod's volume emptied. This script sends no events; event recovery
  evidence comes from the separate container campaign. The local Docker engine
  uses cgroup v1, so the initial bootstrap failed. A disposable-cluster-only
  `failCgroupV1: false` compatibility override allowed the run; the workflow does
  not apply that override. The cluster was deleted after evidence collection.

The earlier Linux race run had two package timeouts and a Raft TLS leadership
failure; five isolated reruns of that TLS test passed. Those original failures
remain part of the record and are not proof of a data race. The resumed full suite
passed all 35 test-bearing packages (three others have no test files), with no
reported races, using Linux amd64 Go 1.27.3, cgo enabled, one package at a time and
a 600-second package timeout:
`go test -race -p 1 -count=1 -timeout 600s ./internal/... ./pkg/... ./cmd/...`.
This local run is not a claim that remote CI's parallel 180-second profile passed.

These checks close local container/deployment gaps. Separate-host soak, physical
power loss, workload-specific capacity, and upgrade/rollback validation remain
open. They cannot be inferred from a single Docker host.

## Configured tenant rates

Create a persistent JSON file, for example:

```json
{"publisher-a":{"max_events_per_second":1000},"publisher-b":{"max_events_per_second":100}}
```

Start the authenticated server with `--tenant-limits-file=/etc/cronos/tenant-limits.json`
or `CRONOS_TENANT_LIMITS_FILE`. Subjects are verified JWT subjects, not client-supplied
event metadata. Limits apply per node across the subject's topics, with a one-second
burst. A batch must fit that burst. Unlisted subjects are unlimited. Restart to load
changes; bucket state resets on restart. These are not cluster-wide rate limits.

With Helm, put that JSON into the existing auth Secret and set
`auth.tenantLimitsKey` to its key name. Restart the pods after updating the Secret.
Invalid files and unsupported quota fields fail startup. Storage and in-flight
quotas remain unsupported: their counters do not yet have durable recovery or
cluster-wide accounting. Do not advertise quota-isolated shared tenancy.

## CDC recovery contract change

Missing, malformed, null, negative-invalid or beyond-log CDC positions now start
from the retained log's beginning. First enabling CDC on existing data also exports
retained history. Destinations must tolerate duplicates. This cannot restore records
already removed by retention; restore them from an appropriate backup if needed.
All nodes must use consistent CDC configuration.

## Executable topology coverage

The manual `five-node-production-topology` workflow uses five kind workers and
five Cronos pods with hard anti-affinity. It exercises startup, rolling restart and
loss of the first pod's data volume using the production security settings. The
ordinary CI smoke profile remains three pods. Both use reduced resource/partition
settings for CI. Kind workers share one physical host: this is scheduling/topology
coverage, not physical multi-host fault or capacity evidence.

## Gates requiring the target environment

Record the commit and immutable image digest, machine/storage topology, workload,
configuration, timestamps and raw logs for each run. Agree on throughput, p99
scheduling lateness, recovery time and acceptable duplicate delivery before testing.

1. Run a 24–72 hour representative soak on separate hosts, with actual payload
   sizes and scheduled backlog, slow consumers, a failed CDC sink and disk pressure.
   Account for every accepted event through eventual delivery/export; measure
   memory, disk growth, lateness and refusal rates against the agreed limits.
2. Grow from three to five nodes, replace nodes, drain one at a time, and fail a
   leader during handoff/catch-up. Verify acknowledged-event conservation and
   replica agreement before proceeding to the next disruption.
3. Restore backups containing scheduled events, pending CDC, consumer progress and
   DLQ records. Measure recovery time and recovery point. Test the intended upgrade
   path and only supported rollback boundaries on copies of real-sized data.
4. Perform controlled host/power-loss tests on disposable infrastructure using the
   intended disks and durability settings. Process kills and kind restarts do not
   prove that storage honors power-loss durability.
5. Run candidate CI, race and acceptance suites and fresh Go/Rust/image scans.
   Preserve failures and diagnose intermittent results. Publish the tested digest.

Automatic snapshot selection for large replication lag and DLQ journal compaction
(including leader-authorized follower compaction) are implemented and covered by
unit and acceptance tests, but still require measured operating limits under
target-environment soak and recovery drills. Bound supported refill/backlog sizes
and alert on pinned retention/disk pressure until those paths have measured
operating limits.

## Dashboard and feature journey, 2026-11-05

Run against a Windows amd64 build of the working tree. A single authenticated node
(real JWTs, RBAC policy, per-subject limits file, persisted schema) and a three-node
TLS cluster (the acceptance harness, with a workload) were driven through the
dashboard in a browser and through the public RPCs.

Verified end to end: sign-in with an admin, a non-admin and an expired token (admin
APIs refuse the last two); publish, deduplication, schema rejection, delivery no
earlier than the scheduled time, acknowledgement and replay; cluster topology with
leaders, replicas and in-sync sets; partition health; replication lag; consumer
groups and committed-offset lag; schemas; tenant usage with configured limits;
retention and compaction actions; manual rebalance reported as unsupported.

Defects found and fixed:

- JSON schema validation ignored `required`, so `{}` was accepted by a schema that
  requires `order_id`. It is now enforced; other keywords (enum, pattern, ranges,
  additionalProperties) were still not enforced at that point (later implemented
  in `internal/schema/json_schema.go` for Draft-07 / 2020-12 core keywords; `format`
  remains annotation-only).
- The dashboard's replication view could not show partition 0 (the HTTP API treated
  `partition_id=0` as "all partitions") and titled partition 0 "All Partitions". The
  HTTP API now treats an explicit 0 as partition 0; the RPC keeps 0 as "all".
- The dashboard labelled the per-node leader count "Leader Partitions" beside the
  cluster-wide total, so a node leading nothing showed 0 while every partition had a
  leader. It is now "Led by this node".
- `AckRequest.next_offset` was documented as optional, but a successful ack with any
  value other than the highest delivered offset plus one is rejected. The comment now
  says so; the client library already sends it.

Limits left as they are: replication lag is only reported by a partition's leader
(the cluster view has the same information from any node), while partition health is
local to each node and answers for any partition the node holds;
retention and compaction take 0 as "all local partitions", so partition 0 cannot be
targeted alone; a node serves the dashboard assets compiled into it, and the files
checked in under `internal/api/web/dist` are older than the source (the Docker build
stages a fresh build, a plain `go build` does not).

Acceptance campaign on this host: every test passed except
`TestOverloadIsRefusedAndSurvived`, which failed in 1 of 4 runs of this tree and in 3
of 7 runs of an unmodified HEAD worktree, and in 2 of 2 runs of the cgo build in a
Linux container. In failing runs the nodes took the whole 624 MiB flood without
refusing. The evidence points at the test, not the nodes: its events fell due 45 seconds
into the flood, and the failing runs were the slow ones (about 90 events/s instead of
200), which outlast that window; the mechanism, that an event which is due no longer
counts toward the memory the guard measures, is inferred, not observed. With the due
time at 20 minutes the nodes refused as designed (one run). The test now schedules
its events 150 seconds out. With that change it passed 4 of 4 runs in the Linux
container and 4 of 4 on Windows (about 160 s each, up from about 55 s).
