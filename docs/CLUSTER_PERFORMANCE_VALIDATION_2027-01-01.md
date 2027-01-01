# Three-node throughput validation — 2027-01-01

These measurements compare the published Linux binaries of v0.7.0, v0.16.0,
v1.0.0-rc.2 and v1.0.0-rc.3. Three server processes and the load generator share one
virtual machine in a cloud: 4 virtual CPUs (Intel Xeon, 2.1 GHz), 15 GB of memory,
ext4, Linux 6.18. The binaries are built without cgo. Payloads have 256 bytes.

They are results of this machine, not a capacity to size a deployment on. They
cannot be compared with the [record of 2026-10-16](CLUSTER_PERFORMANCE_VALIDATION_2026-10-16.md),
which was measured on a Windows laptop whose disk needs about 19 ms to sync a file.
v0.7.0 was therefore measured again.

## In short

- With production settings v1.0.0-rc.3 accepted **about 58,000 to 60,000 events a
  second** in batches of 1,000, and delivered all of them. v0.7.0 reached 20,000 to
  23,000.
- That is 3% to 9% less than v1.0.0-rc.2 with batches of 1,000, and with batches of
  100 from several publishers. Since rc.3 every replica records the message IDs, and
  not only the leader. Single events are as fast as before.
- In 33 trials with 13.6 million events v1.0.0-rc.3 refused, lost and repeated
  nothing.

## Production settings, every event checked as delivered

`scripts/measure-throughput-native.sh`, with the settings of the earlier record:
RF=3 with `min-insync-replicas=2`, 3 partitions, `batch` fsync with a 2 ms flush
interval, deduplication, public TLS, replication mTLS, JWT authentication and
encryption at rest. Each node has `GOMAXPROCS=2`, a 150 MiB Go memory target and a
budget of 384 MiB. One consumer group reads all the time, publishers pause while
20,000 events are undelivered, and a trial is valid only when every accepted event
was delivered.

Accepted events per second, medians of three rounds. The versions ran in turn, in
another order each round, and nothing else ran on the machine. A trial takes 15
seconds, or ends after 500,000 events.

| Batch × publishers | v0.7.0 | v0.16.0 | v1.0.0-rc.2 | v1.0.0-rc.3 | rc.3, lowest to highest | Publish p99, v0.16.0 | Publish p99, rc.3 |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1 × 1 | — | 997 | 1,004 | 991 | 984 – 1,008 | 2 ms | 2 ms |
| 1 × 4 | — | 2,324 | 2,316 | 2,266 | 2,128 – 2,313 | 4 ms | 4 ms |
| 100 × 1 | 23,459 | 33,699 | 33,521 | 33,335 | 32,145 – 33,734 | 6 ms | 8 ms |
| 100 × 4 | 23,165 | 53,235 | 50,145 | 46,998 | 42,904 – 47,813 | 22 ms | 41 ms |
| 100 × 8 | 12,851 (1 of 3) | 48,447 | 51,731 | 47,054 | 44,538 – 47,180 | 76 ms | 63 ms |
| 1,000 × 1 | 23,188 (1 of 3) | 58,859 | 62,405 | 58,295 | 54,101 – 61,168 | 87 ms | 50 ms |
| 1,000 × 4 | 20,400 (1 of 3) | 58,980 | 64,407 | 59,926 | 56,752 – 61,619 | 99 ms | 110 ms |
| 1,000 × 8 | — | 65,666 | 64,091 | 59,144 | 52,481 – 60,434 | 154 ms | 144 ms |
| 1,000 × 16 | — | 65,831 | 60,691 | 58,920 | 56,783 – 60,242 | 373 ms | 191 ms |

- **Delivery** kept up with v1.0.0-rc.3: the rate at which events were accepted and
  delivered was at most 5% below the accepted rate. At most 1% of the deliveries were
  later than 10 ms with one publisher of up to 100 events, and later than 1.3 s where
  the publishers filled the backlog.
- **Memory:** at most 170 MiB for a node of v1.0.0-rc.3, 167 MiB for v0.16.0 and
  v1.0.0-rc.2, and 303 MiB for v0.7.0.
- **v0.7.0 finished no run.** It refused batches with "partition is at capacity" or
  did not answer a publish in time, which ends a run, so that it has no figures for
  the last configurations. In two of three runs a node then did not stop either. A
  dump of such a node showed a loop without an end in its rate limiter, which takes a
  whole CPU. That was fixed in v0.14.0. Who still runs an older version should
  upgrade.

## What recording the message IDs costs

CPU time for each accepted event, over a whole run, medians of three:

| | v0.16.0 | v1.0.0-rc.2 | v1.0.0-rc.3 |
|---|---:|---:|---:|
| All three nodes together | 57 µs | 59 µs | 64 µs |
| The node that follows every partition and leads none | 8.8 µs | 8.8 µs | 11.8 µs |

In a profile of that node, about 14% of the time goes into reading the events back
from its log to record their message IDs, and about 13% into its embedded databases
compacting their files, which did not have to take these IDs before.

That is what rc.3 added so that an event is not accepted a second time after another
node has taken over, and so that a takeover does not have to read the log (see the
[release notes](RELEASE_V1.0.0-RC.3.md)). Here all nodes share four CPUs, so that a
follower's work is missing elsewhere. With nodes on machines of their own it should
cost less of the rate; that was not measured.

## Publish acceptance only

The same script with `-m publish`: `--dev`, no TLS, authentication or encryption,
`periodic` fsync, which production mode refuses, and no consumer. It counts accepted
publishes only. Three rounds, lowest to highest, and the median:

| | v0.7.0 | v0.16.0 | v1.0.0-rc.3 |
|---|---:|---:|---:|
| RF=1, deduplication bypassed, 4.8 million events | 381,852 – 416,455, **407,023** | 380,683 – 405,266, **391,688** | 360,513 – 398,678, **366,546** |
| RF=3, minISR=2, deduplication, 240,000 events | 79,148 – 81,328, **80,192** | 74,302 – 88,229, **83,094** | 77,789 – 91,114, **86,980** |

No publish failed. With RF=1 v1.0.0-rc.3 was 6% slower than v0.16.0 at the median,
with RF=3 5% faster; the rounds of one version differ by 3% to 19%.

## Measuring it again

```bash
scripts/measure-throughput-native.sh                                  # this checkout
scripts/measure-throughput-native.sh -b path/to/cronos-api -o results # another version
scripts/measure-throughput-native.sh -m publish -r 3
```

Single runs on a shared machine differ by 10% to 20%. To compare two versions, run
them in turn several times, make sure that nothing else runs, and look at the CPU
time per event as well.
