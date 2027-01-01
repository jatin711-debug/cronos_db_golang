# CronosDB v1.0.0-rc.3 (Pre-release)

Shorter pauses when a node restarts, dies or takes over, and an error where a
damaged log used to be read past. Follows
[v1.0.0-rc.2](RELEASE_V1.0.0-RC.2.md). There are no new requirements for a
rolling upgrade, and rolling back works as before.

This is a pre-release, to try out before 1.0. The Helm chart and the `:latest`
image stay on v0.16.0.

## What changes for you

- **When a leader dies, its partitions take publishes again after 5 to 6
  seconds,** however long their logs are. Five of them are `--failure-timeout`.
  Before, the new leader read the log first, about a second for half a million
  events, one partition after the other, and a dead node could go unnoticed for
  up to 5 seconds longer.
- **After a planned restart the longest wait for a publish is about a second,**
  down from up to 11. The client used to keep away from the node for ten seconds
  after it was back, and a partition could be handed to a node that did not hear
  of it.
- **Delayed events are loaded after a partition has begun to take publishes.**
  One that comes due in the first moments after a start or a takeover can be
  delivered late, never early. `cronos_partition_timers_loading` is 1 meanwhile.
- **A damaged record in a log is an error.** Subscriptions, replay, the change
  feed and recovery used to go on behind it, if its length or offset was damaged,
  without a word about the events in between. Now they fail and say where. Rebuild
  the replica from its leader, or see
  [the offline recovery tools](ADMINISTRATION.md#offline-recovery-tools).
- **A follower records message IDs as it follows.** Each replica's `dedup`
  directory therefore holds the IDs of the last `--dedup-ttl` hours, not only the
  leader's. In return only a node that leads a partition holds its filter in
  memory: about 125 MB for each partition at the default `--bloom-capacity`.
- **A node starts on a full disk** as long as 64 KiB are left for each partition,
  and otherwise says how much is free and what to delete.
- **`cronos-admin consumer list` and `consumer lag` read every partition,** and
  print the lag. They fail when a partition's leader cannot be reached, after
  printing what the others have.
- **A restarted node reads the last minute of its log at most** to learn the
  message IDs, not everything since it was started the last time. It is handed a
  partition only once it knows them, so that a planned handoff does not stop
  publishes.
- **A replaced node gets the message IDs of old events from the others.** Wait for
  `cronos_dedup_missing_offsets` to be 0 on it before you replace the next node.

## Fixed

- An event could be accepted a second time within `--dedup-ttl`, when its
  producer sent it again after the first one had been delivered and removed by
  retention, and the partition had another leader by then: one that had been
  restarted, down for longer than the event was kept, or replaced. A cluster
  whose three nodes had been replaced one after the other accepted all of them
  again. Now retention keeps an event until its message ID is on disk, followers
  do the same, and a node that never had the event asks the others for the ID.
- After a node had restarted, the client sent it nothing for ten seconds, and
  publishes to its partitions waited.
- A partition could be handed to a node that was not hearing from the cluster.
- A dead leader was noticed up to three heartbeats late, and replaced up to two
  seconds after that.
- A leader that lost its disk and was back within a second or two, before the
  others had missed it, could keep its partitions from taking publishes for 30
  seconds. The cluster was having it hand its leadership to the node it prefers,
  which a node without the log cannot do, and elected nobody meanwhile. Now it
  takes about five seconds, as when the node does not come back.
- The first publishes of a new leader could wait for a follower that was being
  filled again, for as long as that took, although another follower had the event
  at once. A new leader now connects to its followers before it takes publishes,
  and a publish counts as replicated as soon as enough replicas hold it.
- With more than 64 publishes on their way to one partition, the others were
  refused with `replication quorum not met`, although its followers kept up. That
  happened above all after a takeover, when everybody published who had waited
  for it. Now they wait for the followers like the rest, up to about 4,000 on
  one partition.
- A publish that was waiting while its leader was replaced and made leader again
  could be acknowledged before it was certain to be kept, and lost if that leader
  died in the same moment.
- For some milliseconds, about ten seconds after a cluster was started for the
  first time or after the last node of an upgrade, publishes were refused with
  the same error while the nodes changed the format of the log.
- `cronos-admin consumer list` and `consumer lag` showed partition 0 only.
- A leader that had been cut off, and came back after its successor had removed
  the events at the same offsets, could keep its own unaccepted events in its log.
  If it became leader again, such an event was reported as a duplicate when its
  producer sent it again, although it had not been stored.
- On a full disk a node that was stopped, or made leader of a partition, waited
  until there was room, and logged thousands of errors a second meanwhile.
- The image, which is built with cgo, held more memory after every hourly scan of
  its duplicate stores: 13 MiB an hour at a node with a 48 MiB block cache. The C
  library kept what the cache had freed. A node now gives it back every minute.
  The release binaries are built without cgo and did not do this.
- The status of a partition's log named -1 as its last offset right after a new
  segment had been started.

## Compatibility

- **On disk:** no format changes. The note of how far message IDs are recorded
  (`recovery.json`) has new optional fields, which older versions ignore.
- **Wire:** new optional fields between nodes: how far a node has applied the
  cluster metadata, how far a partition's log is committed, how far a replica has
  recorded its message IDs, and whether it lacks some. A node of an older version
  ignores them, and does not send them. While the leader of a partition is older,
  or the whole cluster is, a takeover reads the log as before. A new call between
  nodes, `ReplicationService.MessageIDs`, is answered by nodes of this version
  only; others are asked again every five minutes.
- **Rolling upgrade and rollback:** one node at a time, as for v1.0.0-rc.2.
  Older versions did not note which message IDs a replica lacks. After the
  upgrade each replica therefore asks the others once for those of all events
  before its log, and reads its log once.

## Known limits

- With `--min-insync-replicas=1`, the default outside production mode, a new
  leader still reads the log before it takes publishes: no entry is certain to be
  in the log of the next leader then, so that replicas cannot record the IDs.
- A replica that is elected right after it was filled reads the log as well. A
  planned handoff waits instead.
- A replica that is elected before it has the message IDs of old events can accept
  such an event again until it has them. That can be the case for seconds to
  minutes after a node was replaced or was down for long, and only if the leader
  fails in that time.
- Where the nodes use all of their CPUs, throughput is up to about 18% lower
  than with v1.0.0-rc.2, because every replica records the message IDs. See the
  [measurements](CLUSTER_PERFORMANCE_VALIDATION_2027-01-01.md).
- Dead letters that wait to be retried are forgotten when another node becomes
  the partition's leader. They stay in the queue; retry them again.

## Verification

On the source of this release (`a3c9c16`; the commits after it change only
documentation and unit tests), on Linux amd64, in nightly run 52815518586:

- The 39 acceptance tests that run as processes on one machine, three times each.
- Network partitions, and restarts of memory-limited containers with a gigabyte
  waiting, three times each.
- Power loss on a simulated disk, and on ext4 and XFS.
- The rolling upgrade from v1.0.0-rc.2 and the rollback to it, and a cluster
  restored from the backups of v1.0.0-rc.2.
- An upgrade, a refill, restarts, backups and a restore with 5 GiB on each node.
- A soak of 25 minutes with all its disruptions.

Three soaks of five hours at once, one with all disruptions, passed on an earlier
commit of this release (`a9bd293`): 5.8 million events, none lost, none early.

The packages for partitions, replication, the cluster and message IDs passed with
the race detector, and the rolling upgrade from v0.16.0 and the rollback to it
passed, on the same source.

The [validation record](PRODUCTION_VALIDATION.md) has the figures.

Not done yet, and required before v1.0.0: a soak of 24 to 72 hours with the nodes
on separate hosts, with their power cut.
