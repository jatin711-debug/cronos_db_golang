# Compatibility

What an application or an operator can rely on between releases of 1.x. A
release that breaks one of these promises is a 2.0.

## What stays compatible

| | Promise |
|---|---|
| Go client, `pkg/client` | Code that compiles and works with 1.0 does with every later 1.x. |
| gRPC services `EventService`, `ConsumerGroupService`, `PartitionService` and `AdminService` | Methods, messages, fields and their numbers stay. New ones are added. Clients must ignore fields and enum values that they do not know. |
| Old client, new server | A 1.x client works with every later 1.x server. A newer client works with an older 1.x server, without what that server does not have. |
| Data on disk | A 1.x server opens the data and backups of every earlier 1.x release and of v0.16.0. |
| Command line flags and environment variables | Names and meanings stay. A default changes only with a note in the release. |
| Commands of `cronos-admin` | Names and options stay. The printed text may change. |
| Names and labels of the `cronos_*` metrics | Stay. New ones are added. |

A part that is to go in 2.0 is marked as deprecated first, in the documentation
and in the release notes, and works until then.

## Upgrades and rollbacks of a cluster

- **Rolling upgrade:** one node at a time, from any 1.x release or v0.16.0 to
  any later 1.x release. Publishing and delivery go on.
- **Rollback:** to the release that the cluster was upgraded from, one node at a
  time, as long as nothing was turned on that the older release does not have
  ([event lifecycle mode](RETENTION_AND_EVENT_LIFECYCLE.md), for example). A
  release that cannot be rolled back says so in the first lines of its notes.
- **Mixed versions** are for the time of an upgrade. A new feature may wait until
  every node has the new version.

## What is not covered

- Everything that needs `--experimental-features`: transactions, partition
  splitting and cross-region replication; and `--exactly-once-commits`.
- The services between nodes (`ReplicationService`, `RaftService`,
  `CrossRegionService`). The rules for upgrades above apply to them.
- `pkg/types` beyond the messages of the services named above, `pkg/utils`, and
  code that implements the generated gRPC interfaces: they gain methods.
- The files in the data directory, for anything but the server and its tools.
- The HTTP endpoints that the dashboard uses (`/api/admin/...`), and the text of
  logs and error messages. Error codes stay.
- Performance figures.

A change that is needed to close a security hole or to stop the loss of events
can break a promise. The release notes say so then.

## How it is checked

`scripts/check-compatibility.sh` compares the Go client, the messages and the
flags with an earlier release. The nightly tests upgrade a running cluster from
the last release and roll it back, under traffic and with a topic schema; restore
a cluster from the backups of the last release; and upgrade one with gigabytes on
every node
([Release Requirements](PRODUCTION_RELEASE.md)).
