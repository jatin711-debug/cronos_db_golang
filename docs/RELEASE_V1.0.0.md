# CronosDB v1.0.0

The first stable release. From here on, the client, the APIs, the settings and the
data on disk stay compatible through all of 1.x:
[what that covers](COMPATIBILITY.md).

The server and the client are those of [v1.0.0-rc.3](RELEASE_V1.0.0-RC.3.md),
unchanged. If you come from v0.16.0, read [Upgrading](#upgrading-from-v0160).

## What has not been tested

Read this before you trust it with data that you cannot lose:

- **1.0 has not run for long with its nodes on separate machines.** Its tests, of
  up to five hours, had all three nodes on one machine, where they share a clock, a
  disk and a power supply. The only run on separate machines was two hours long,
  with v0.14.2: it lost no event.
- **No disk has had its power pulled.** Power cuts were tested on a simulated disk,
  and on ext4 and XFS with everything dropped that had not been synced: no
  acknowledged event was lost. A disk that loses what it has confirmed was not.
- **No capacity was measured on production hardware.**

The release requirements asked for 24 to 72 hours on separate machines with power
cuts before 1.0. That run is still to be done. `scripts/soak/ssh-nodes.sh` does it on
three Linux hosts ([how](FAULT_TESTING.md#with-three-hosts-and-ssh)). Keep
[backups](ADMINISTRATION.md) in any case.

## Upgrading from v0.16.0

Replace one node at a time, and wait until it is ready before the next. Publishing and
delivery go on. Nothing has to be converted, and you can go back to v0.16.0 the same
way, one node at a time.

What to check first:

- **Give a node at least 75 seconds to stop** before it is killed
  (`stop_grace_period`, `terminationGracePeriodSeconds`). On `SIGTERM` it now hands
  its partitions to other nodes first. The Helm chart does this.
- **Leave room on the disk for message IDs.** Every replica keeps those of the last
  `--dedup-ttl` hours in its `dedup` directory now, not only the leader.
- **The alert on `cronos_replication_lag` needs another limit** if you wrote your own.
  The metric counts events on the leader now.
- **Code that retries on `ErrorKindLeaderChange`** should do so on `ErrorKindTimeout`
  as well, which a publish that nobody answered returns now.
- **`AutoAck = false` works now.** Consumers that set it and never acknowledged were
  acknowledging by accident, and will get their events again.
- **Scripts around `cronos-admin`** get exit status 1 when a node refuses a command.

Topic schemas are copied into the cluster once every node runs 1.0. Until then a new
schema is refused with `FailedPrecondition`. If you go back to v0.16.0 after that, a node
has to keep its data and its address: the nodes that still run 1.0 admit no new member
that cannot hold the cluster's schemas.

After the upgrade, wait for `cronos_dedup_missing_offsets` to be 0 on a node before you
replace its disk.

The notes of [rc.1](RELEASE_V1.0.0-RC.1.md), [rc.2](RELEASE_V1.0.0-RC.2.md) and
[rc.3](RELEASE_V1.0.0-RC.3.md) list every change.

## New since v0.16.0

- **Topic schemas are the cluster's**, no longer each node's own. Register one on any
  node, and all of them enforce it.
- **Shorter interruptions.** When a leader dies, its partitions take publishes again
  after 5 to 6 seconds, however long their logs are. At a planned restart the longest
  wait is about a second.
- **Dead letters can be dealt with**: `cronos-admin dead-letters list`, `show`, `retry`
  and `delete`.
- **Consumer groups can be deleted** with `cronos-admin consumer delete`. A group that
  nobody uses any more keeps its events on disk until then.
- **`cronos-admin consumer list` and `consumer lag`** read every partition and print
  the lag.
- **A damaged log is an error** that says where. Reading used to go on behind it
  without a word.
- **A node starts on a full disk**, as long as 64 KiB are left for each partition.

## Fixed since v0.16.0

The most important ones:

- Retention could remove events that a consumer group had not read.
- An event could be accepted twice within `--dedup-ttl` after its partition had moved to
  a node that had been restarted or replaced.
- A publish could be acknowledged and then lost, if its leader was replaced at that
  moment, made leader again, and died.
- One consumer that did not read stopped delivery to every group of its partition.
- A slow consumer had events delivered twice, and dead-lettered although it had handled
  them.
- In clusters addressed by host name, as with the Helm chart and Docker Compose, no node
  could tell which one coordinates.
- The container image held more memory after every hourly cleanup of message IDs.

## Performance

With production settings, three nodes on one cloud machine with 4 CPUs accepted and
delivered about 58,000 to 60,000 events a second in batches of 1,000. v0.16.0 reached
about the same, v0.7.0 20,000 to 23,000. This is a dated measurement, not a promise:
[the record](CLUSTER_PERFORMANCE_VALIDATION_2027-01-01.md).

## Compatibility

- **With v0.16.0:** nothing was removed from the Go client, the gRPC messages or the
  server's flags. 1.0 opens its data and its backups.
- **With v1.0.0-rc.3:** the same server and client.
- **Logs of v0.8.x and earlier** cannot be read.
- **From 1.0 on:** [the compatibility promise](COMPATIBILITY.md).

## Known limits

Those of [v1.0.0-rc.3](RELEASE_V1.0.0-RC.3.md#known-limits), and:

- Delivery is at least once. After a failover some events are delivered again.
- Transactions, partition splitting, cross-region replication and exactly-once commits
  are experimental, refused in production mode, and not covered by the promise.

## Verification

The server and the client are the source of v1.0.0-rc.3 (`c40fe05`); what came after it
changes tests, scripts and documentation. On Linux amd64:

- **Five hours of load**, three times at once, one with all disruptions, on the released
  v1.0.0-rc.3: 5.8 million events, none lost, none early.
- **Nightly acceptance tests** on `c40fe05` (run 53130245278), all six jobs: the tests
  that run as processes on one machine, three times each; network partitions, and
  restarts of memory-limited containers with a gigabyte waiting; power loss on a
  simulated disk, on ext4 and on XFS; the upgrade from the release before; a soak.
- **The upgrade from v0.16.0** (run 53309731102, and on the development machine): one
  node at a time under traffic, back to v0.16.0, and to 1.0 again, with a topic schema
  from before the upgrade; a cluster restored from backups that v0.16.0 made; and the
  same with a gigabyte on each node.
- **Compatibility with v0.16.0** of the Go client, the gRPC messages and the flags
  (`scripts/check-compatibility.sh`).

The [validation record](PRODUCTION_VALIDATION.md) has the figures, and the one nightly
run that failed on this source, when the simulated disk crashed.
