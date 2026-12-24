# Closed WAL segment boundaries

A segment is preallocated, so zero bytes after the last readable record can be
either unused space or erased data. Record checksums alone cannot distinguish
the two if all records beyond that point are gone. A sparse index is also not
an authoritative boundary: it can be absent, incomplete or stale.

A segment's file is cut to its size when the segment is closed. That saves the
space and is no evidence either: versions before 1.0 left the unused space in
place, and a crash can come before the cut. When a log is opened, a closed
segment that still has such space is cut only if the next segment records its
end, as described below.

## Boundary evidence

For a newly rotated segment, the header of its successor records the closed
segment's first and last offsets and logical byte end. The successor header's
existing CRC covers these fields. The predecessor is flushed and synced before
the successor is created. The successor is written as `<offset>.log.tmp`, with
its header and preallocated space, synced, and only then renamed to
`<offset>.log`; the directory is synced on platforms that support directory
fsync. A failure before the rename leaves the log as it was, and the next
append tries again. A failure after it fences the WAL, because publication is
uncertain. Version 2 uses the same header
size and places the boundary in bytes previously reserved by version 1.
The layout is `BND1` at bytes 32–35, followed by three big-endian 64-bit
values at bytes 36–59: predecessor first offset, last offset, and logical byte
end. The existing CRC covers bytes 0–59. Every successor must contain `BND1`;
the first retained segment may omit it.

At startup and during `cronos-admin check-log`, recovery compares each recorded
boundary to the prefix recovered from the preceding segment. A mismatch is
reported as log damage, including when the successor is empty, and startup
fails closed. This does not rely on an index. Explicit offline repair cuts the
damaged segment at its last readable record and updates the successor boundary;
it discards all later records in that segment, even if some could still be read.
If readable records extend beyond the recorded boundary, offline repair refuses
to change the segment; restore a backup or rebuild the replica instead.
For a replicated partition, prefer rebuilding the replica from a healthy leader
or restoring a backup over cutting out data.

WAL checkpoints and full backups copy the successor header along with the log.
The legacy incremental backup excludes active records but copies the active
header as an empty successor when it carries the last closed segment's
boundary; a later incremental backup replaces that placeholder with the full
segment. Snapshot copies of an active segment are cuts, so events appended
after the cut are not included. The legacy incremental `BackupWAL` helper is
not a coordinated live checkpoint; do not use it concurrently with truncation or
retention. Production full backups use coordinated checkpoint cuts.

## Interrupted operations

Follower truncation deletes the segments that go from the newest to the
oldest, syncs the directory, and only then shortens the segment the cut lies
in. A crash on the way leaves a log that ends later than was asked, without a
hole, and its leader cuts it again. Before 1.0 the order was the other way
around: a crash could leave a shortened segment before a successor that records
its old boundary, which fails startup, or a log that opened with entries missing
from its middle. Rebuild a replica left like that from its leader. Repair writes and syncs the discarded
tail before updating the successor's header. A torn header update fails the
header CRC and requires recovery from a healthy replica or backup.

A `.log.tmp` file is what a crash during the creation of a segment leaves.
Opening the log removes it. Versions before 1.0 gave the file its final name
before its header was on disk, and such a crash could leave a last segment that
is empty or all zeros; startup and `check-log` then failed on its header. It is
now taken for a segment that was never finished if the whole file is empty or
zero, no index entry points into it, and the segment before it is intact and
ends at the offset before the one in the file's name. Startup removes it with a
warning; `check-log` reports it as an interrupted write. A last segment without
a header that lacks any of these still fails closed.

## Clean-start requirement and limits

From v0.9.0 the server reads and writes only version-2 WAL segments. It
rejects version-1 data and backups without modifying or migrating their WAL
segments. Older binaries reject version-2 segments. Start with new, empty data
directories and use the updated binary on every node; rolling upgrades and
mixed-version clusters are unsupported. Keep existing directories separately if
their data might be needed. Do not restore a version-1 backup into a version-2
cluster.

The currently active segment has no closed boundary; a zeroed active tail, or a
zeroed sector anywhere in the active segment without a known valid indexed record
after it, can still resemble an interrupted write, and an active segment zeroed as a whole,
its header included, one that was being created. Removing a successor (including by
retention) also removes the evidence it contains, and deletion of whole files,
simultaneous loss of data and its evidence, maliciously recomputed checksums,
and continuous detection while a node is running are outside this mechanism.
The sparse-index check can identify some additional damage but is not a proof
that the rest of a log is intact.
