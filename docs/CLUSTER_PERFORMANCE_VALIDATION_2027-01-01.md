# Three-node throughput validation — 2027-01-01

These measurements compare the published Linux binaries of v0.7.0, v0.16.0 and
v1.0.0-rc.3, and for one question those of rc.1 and rc.2. Three server processes
and the load generator share one virtual machine in a cloud: 4 virtual CPUs (Intel
Xeon, 2.1 GHz), 15 GB of memory, ext4, Linux 6.18. The binaries are built without
cgo. Payloads have 256 bytes.

They are results of this machine, not a capacity to size a deployment on. They
cannot be compared with the [record of 2026-10-16](CLUSTER_PERFORMANCE_VALIDATION_2026-10-16.md),
which was measured on a Windows laptop whose disk needs about 19 ms to sync a file.
v0.7.0 was therefore measured again.

## In short

- With production settings v1.0.0-rc.3 accepted **44,000 to 46,000 events a second**
  in batches of 1,000, and 34,000 to 36,000 in a second session, when the machine was
  slower (medians). It delivered all of them. v0.7.0 reached about 20,000.
- v1.0.0-rc.3 is **slower than v0.16.0** where the nodes use all CPUs: by about 8%
  to 20%. Since rc.3 every replica records the message IDs, and not only the leader.
- In 48 trials with 20.7 million events v1.0.0-rc.3 refused and lost nothing.

## Production settings, every event checked as delivered

`scripts/measure-throughput-native.sh`, with the settings of the earlier record:
RF=3 with `min-insync-replicas=2`, 3 partitions, `batch` fsync with a 2 ms flush
interval, deduplication, public TLS, replication mTLS, JWT authentication and
encryption at rest. Each node has `GOMAXPROCS=2`, a 150 MiB Go memory target and a
budget of 384 MiB. One consumer group reads all the time, publishers pause while
20,000 events are undelivered, and a trial is valid only when every accepted event
was delivered.

Accepted events per second, medians of three rounds. The versions ran in turn, in
another order each round. A trial takes 15 seconds, or ends after 500,000 events.

| Batch × publishers | v0.7.0 | v0.16.0 | v1.0.0-rc.3 | rc.3, lowest to highest | Publish p99, v0.16.0 | Publish p99, rc.3 |
|---|---:|---:|---:|---:|---:|---:|
| 1 × 1 | 362 | 957 | 879 | 809 – 952 | 2 ms | 2 ms |
| 1 × 4 | 637 (1 run) | 1,999 | 1,788 | 1,787 – 2,030 | 5 ms | 6 ms |
| 100 × 1 | 20,227 (1 run) | 26,403 | 26,264 | 26,001 – 29,417 | 8 ms | 10 ms |
| 100 × 4 | 20,620 (1 run) | 43,319 | 35,751 | 33,738 – 37,736 | 39 ms | 54 ms |
| 100 × 8 | 11,561 (1 run) | 41,907 | 36,184 | 35,642 – 39,185 | 79 ms | 85 ms |
| 1,000 × 1 | 20,495 (1 run) | 50,052 | 46,136 | 45,366 – 51,993 | 66 ms | 68 ms |
| 1,000 × 4 | 17,852 (1 run) | 51,693 | 43,783 | 42,053 – 49,420 | 142 ms | 124 ms |
| 1,000 × 8 | 18,461 (1 run) | 54,042 | 44,069 | 41,650 – 48,681 | 184 ms | 270 ms |
| 1,000 × 16 | — | 56,574 | 45,001 | 42,152 – 49,746 | 278 ms | 306 ms |

- **Delivery** kept up: the rate at which events were accepted and delivered was at
  most 4% below the accepted rate with v1.0.0-rc.3. Deliveries were up to 1.5 s late
  (p99) where the publishers filled the backlog, and at most 14 ms with single events
  and with one publisher of 100.
- **v0.7.0 finished only one of its three runs.** The others ended in the second
  configuration, when a publish timed out. In the one that went on it refused
  batches with "partition is at capacity" at 1,000 × 16.
- **v0.16.0 refused one batch** in a repeated trial: "replication quorum not met".
  v1.0.0-rc.3 refused none.
- **Memory:** at most 169 MiB for a node of v1.0.0-rc.3, 167 MiB for v0.16.0 and 289
  MiB for v0.7.0.

## Where v1.0.0-rc.3 is slower, and why

A second session with three of the configurations that differed most, again three
rounds in turn. The machine was slower as a whole then.

| | v0.16.0 | v1.0.0-rc.1 | v1.0.0-rc.2 | v1.0.0-rc.3 |
|---|---:|---:|---:|---:|
| 100 × 4 | 32,838 | 32,705 | 30,667 | 29,790 |
| 1,000 × 4 | 43,180 | 43,132 | 42,547 | 36,291 |
| 1,000 × 8 | 40,758 | 42,552 | 41,607 | 34,025 |
| CPU per event, all nodes | 41 µs | 41 µs | 44 µs | 50 µs |
| CPU per event, node that only follows | 5.5 µs | 5.4 µs | 5.5 µs | 8.9 µs |

The rate fell with rc.3, and the node that follows every partition and leads none
needs 60% more CPU time for an event. A profile of it shows two things: it reads
the events back from its log to record their message IDs (14% of its time), and its
embedded databases, which did not have to take these IDs before, compact their files
(13%).

That is what rc.3 added so that an event is not accepted a second time after another
node has taken over, and so that a takeover does not have to read the log (see the
[release notes](RELEASE_V1.0.0-RC.3.md)). Here all nodes share four CPUs, so that
each follower's work is missing elsewhere. With nodes on machines of their own it
should cost less of the rate; that was not measured.

## Publish acceptance only

The same script with `-m publish`: `--dev`, no TLS, authentication or encryption,
`periodic` fsync, which production mode refuses, and no consumer. It counts accepted
publishes only. Three rounds, lowest to highest, and the median:

| | v0.7.0 | v0.16.0 | v1.0.0-rc.3 |
|---|---:|---:|---:|
| RF=1, deduplication bypassed, 4.8 million events | 302,692 – 379,009, **333,097** | 264,732 – 367,453, **354,037** | 264,543 – 367,107, **352,924** |
| RF=3, minISR=2, deduplication, 240,000 events | 63,868 – 76,647, **72,283** | 58,494 – 83,708, **83,418** | 73,101 – 83,105, **79,702** |

No publish failed. The versions do not differ here by more than their rounds do.

## Measuring it again

```bash
scripts/measure-throughput-native.sh                                  # this checkout
scripts/measure-throughput-native.sh -b path/to/cronos-api -o results # another version
scripts/measure-throughput-native.sh -m publish -r 3
```

Single runs on a shared machine differ by 20% and more. To compare two versions, run
them in turn several times, and look at the CPU time per event as well.
