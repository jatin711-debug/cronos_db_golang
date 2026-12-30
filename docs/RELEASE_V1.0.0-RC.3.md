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
  memory: about 120 MB for each partition at the default `--bloom-capacity`.
- **A node starts on a full disk** as long as 64 KiB are left for each partition,
  and otherwise says how much is free and what to delete.
- **`cronos-admin consumer list` and `consumer lag` read every partition,** and
  print the lag. They fail when a partition's leader cannot be reached, after
  printing what the others have.

- **A restarted node reads the last minute of its log at most** to learn the
  message IDs, not everything since it was started the last time. It is handed a
  partition only once it knows them, so that a planned handoff does not stop
  publishes.

## Fixed

- An event could be accepted a second time within `--dedup-ttl`, when its
  producer sent it again after a restart or a change of leader and after the
  first one had been delivered and removed by retention.
- After a node had restarted, the client sent it nothing for ten seconds, and
  publishes to its partitions waited.
- A partition could be handed to a node that was not hearing from the cluster.
- A dead leader was noticed up to three heartbeats late, and replaced up to two
  seconds after that.
- `cronos-admin consumer list` and `consumer lag` showed partition 0 only.

## Compatibility

- **On disk:** no format changes. The note of how far message IDs are recorded has
  a new optional field, which older versions ignore.
- **Wire:** new optional fields between nodes: how far a node has applied the
  cluster metadata, how far a partition's log is committed, and how far a replica
  has recorded its message IDs. A node of an older version ignores them, and does
  not send them. While the leader of a partition is older, or the whole cluster
  is, a takeover reads the log as before.
- **Rolling upgrade and rollback:** one node at a time, as for v1.0.0-rc.2.

## Known limits

- With `--min-insync-replicas=1`, the default outside production mode, a new
  leader still reads the log before it takes publishes: no entry is certain to be
  in the log of the next leader then, so that replicas cannot record the IDs.
- A replica that is elected right after it was filled reads the log as well. A
  planned handoff waits instead.
- Dead letters that wait to be retried are forgotten when another node becomes
  the partition's leader. They stay in the queue; retry them again.
