# CronosDB v1.0.0-rc.2 (Pre-release)

Fixes found in a review of the whole code base after
[v1.0.0-rc.1](RELEASE_V1.0.0-RC.1.md), and the operator commands that were
missing for consumer groups and dead letters. There are no new requirements for
a rolling upgrade, and rolling back to v0.16.0 works as before.

This is a pre-release, to try out before 1.0. The Helm chart and the `:latest`
image stay on v0.16.0.

## What changes for you

Read these before upgrading. Everything else needs no action.

**Running a node**

- **A stopped node hands over before it stops.** On `SIGTERM` it moves Raft
  leadership and its partitions to other nodes, then ends its subscriptions. It
  no longer waits up to 25 s for consumers. Give the process at least 75 s
  before it is killed (`stop_grace_period`, `terminationGracePeriodSeconds`).
- **A consumer that is connected and does not read loses its subscription** with
  `ResourceExhausted` when it has not taken one message for the ack timeout, and
  10 s at least. It subscribes again to go on; the SDK does so by itself.
- **The ack timeout no longer runs while a delivery waits for its turn.** It
  starts with the last acknowledgement of a delivery that was sent before it.
  Deliveries to a new subscription have 16 events at first, and grow with a
  consumer that is fast enough for more.
- **A stored consumer group that cannot be read keeps its partition from
  opening.** It used to be skipped, and retention then removed events the group
  had not read.
- **A node joins as a Raft voter once its Raft port answers.** The Raft leader
  tries every two seconds. `RaftService.Join` refuses a node that is no member
  or lacks a capability the cluster requires.
- **A backup fails, instead of waiting, when a replica has to discard the end of
  a log that is being copied.** Run it again.
- **Snapshots are served from `<partition>/snapshot-serving`**, as links to the
  log's files, and no longer from the system's temporary directory. A
  `.log.tmp` file can be left after a crash. Both are removed at the next start.

**Monitoring and Helm**

- **`cronos_replication_lag` counts events on the leader, once a second.** The
  alert `CronosDBReplicationLagHigh` compares it with
  `alerts.replicationLagEvents` (10000 by default).
- **`helm upgrade` restarts the pods when their settings changed.** Before, a
  changed setting had no effect until a pod happened to restart. Changing the
  number of replicas restarts nothing.
- **Alerts select the release's own job**, also with `nameOverride` or
  `fullnameOverride`.
- `cronos_dispatcher_backpressure_skips_total` has a new reason, `slow_stream`.
  `cronos_dead_letters` is new.

**Administration**

- **`cronos-admin` exits with status 1 when a node refuses the command.**
  `retention-run`, `compaction-run` and `debug publish` exited with 0.
- **`members` in `admin consumer-groups list` is the number of subscriptions
  open on the node that answers,** one for each partition that a consumer reads.
  It used to count members of nodes that had been killed as well.
- **Registering a schema with the text of the latest one and another type is a
  change of type.** It is refused unless compatibility is `NONE`. It used to
  answer with the old version, and events went on being checked as the old type.

**Go SDK**

- **A publish that nobody answered is `ErrorKindTimeout`,** no longer
  `ErrorKindLeaderChange`. Code that retries on the latter should retry on both.
- **A publish can succeed with `SendResult.Offset` -1.** The event is stored,
  but the answer that said where was lost. Its `Reference()` is incomplete. The
  same goes for the results of `SendBatch`.
- **`AutoAck = false` on `DefaultConsumerConfig` works.** `AckMode` overrode it,
  so such consumers acknowledged automatically.
- **`Dial` returns when the first bootstrap address answers.** It connects to
  the others in the background and keeps trying.
- **`OnJoin` and `OnAssigned` are called when the server has accepted the
  subscription,** not when it was asked. Against a server up to v1.0.0-rc.1 that
  takes about 250 ms when there is nothing to deliver.
- **`DetectCapabilities` returns an error when no node answers.** It returned no
  capabilities and no error.
- Timeouts count as failures for a node's circuit breaker.
- `ConsumerConfig.PreferredCodec` and `ProducerConfig.CircuitBreaker` never had
  an effect and are deprecated.

## New commands

| Command | Use |
|---|---|
| `cronos-admin consumer delete <group>` | Delete a consumer group and its progress on every partition. Retention keeps what a group has not finished, so a group that nobody uses any more fills the disk |
| `cronos-admin dead-letters list`, `show` | See what a group failed for good, with its payload |
| `cronos-admin dead-letters retry` | Deliver dead letters to their group again, once the consumer is fixed |
| `cronos-admin dead-letters delete` | Delete dead letters for good |

They are RPCs of `AdminService` as well. See
[ADMINISTRATION.md](ADMINISTRATION.md#cronos-admin-command-reference).

A replica that runs v1.0.0-rc.1 or earlier ignores the deletion of a group. The
command names the replicas that have not confirmed it: finish the upgrade, and
run it again.

## Fixed

**Events and progress**

- Retention could remove events that a consumer group had not read, after a
  restart, when the group's name begins with `~` or a character outside ASCII.
- A group with a colon in its name could not acknowledge anything. All it
  consumed was sent again and ended as dead letters.
- A slow consumer had events delivered twice, and dead-lettered although it had
  handled them, when it was sent more than it could handle within the ack
  timeout: with the defaults, below about 34 events a second.
- One consumer that did not read stopped delivery, timeouts and retries for every
  group of the partition.
- Removing one dead letter could hide others: of another group whose consumers
  used the same subscription ID, or of the same event when it failed again.
- An append from cross-region replication or a transaction during a shutdown
  could be reported as done and be lost.
- After a restart, a standalone log could give the offsets of removed events to
  new ones.
- A failed duplicate check refused every retry of a batch until the message IDs
  expired.
- With a clock that had been set back, a partition delivered nothing scheduled
  until the clock had caught up.

**Availability**

- In clusters addressed by host name, as with the Helm chart and Docker Compose,
  no node could tell which one coordinates. Schemas could be registered on one
  node only, and `cluster remove-node` was refused by the others.
- A node that joined during a failover could stay without cluster metadata for
  good.
- Reading a log for retention, a backup, a snapshot, or a new leader stopped
  publishes, to that partition or to all of the node's.
- With one of three replicas down, another could copy a log it already had, and
  refuse appends meanwhile.
- A partition that failed to recover from its log once stayed shut until the
  node was restarted.
- `--max-ingest-rate` could refuse publishes for hours after a long idle time,
  and refused a batch larger than `--ingest-burst-size` for good.
- An idle node reported itself as not ready once retention had removed every
  event.
- `Dial` and publishes waited for a node that was down although others answered,
  and did not end with the caller's context.

**Dashboard**

- A node without a cluster showed no partitions, so that several views had
  nothing to select.
- A partition's first offset and disk usage were always 0, and a consumer group
  was listed with only some of its partitions.
- The first visit loads about 91 KB instead of 675 KB, and the next ones no
  assets.

**Starting after a crash**

- A crash while a segment was created, a hole in the part of an encrypted log
  that had not been synced, and retention of the event that the duplicate check
  had noted last each kept a partition from opening.
- An interrupted truncation on a follower could leave a hole in its log.

**Resources**

- An unencrypted log segment took twice its size on disk.
- Up to 10,000 dead letters of each partition were held in memory, with their
  payloads.
- The Raft leader opened a connection to every replica of every partition every
  five seconds.

## Compatibility

- **On disk:** no format changes. Deleted groups leave a marker in the consumer
  store, and dead letters record their group; v0.16.0 ignores both.
- **Wire:** new `AdminService` RPCs, and optional fields in the internal
  replication of consumer progress.
- **Rolling upgrade and rollback:** as for v1.0.0-rc.1, one node at a time.

## Known limits

- A node whose disk is completely full may not start. Publishes are refused
  before that (`--max-disk-usage`); if something else fills the disk, free some
  space first.
- Dead letters that wait to be retried are forgotten when another node becomes
  the partition's leader. They stay in the queue; retry them again.
- `cronos-admin consumer list` and `consumer lag` still read partition 0 only.

## Verification

On the source of this release (`3f2fcf5`; the commits after it change only
documentation and an acceptance test), on Linux amd64:

- CI (`production-checks`): every Go package with the race detector and the Rust
  filter, and again without cgo; the integration tests; the fault campaign; the
  chart in a Kubernetes cluster; the dashboard; `govulncheck`.
- Nightly acceptance tests: the 26 that run as processes on one machine, three
  times each; network partitions and restarts of memory-limited containers;
  power loss on a simulated disk; the rolling upgrade from v1.0.0-rc.1 and the
  rollback to it; and a soak of 25 minutes.

The rolling upgrade from v0.16.0 and the rollback to it passed on an earlier
commit of this release (`765f570`).

Not done yet, and required before v1.0.0:

- A soak of 24 to 72 hours, and one with the nodes on separate hosts.
- Power loss on real disks.
- Backup, restore and upgrade drills with production-sized data.
