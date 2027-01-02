# Power-loss and network-fault testing

The acceptance suite kills nodes, wipes their disks and cuts the network
between containers, all on one machine. Two questions need more than that:
whether a power cut loses an acknowledged event, and how a cluster does over days on
separate hosts. This page covers the tools for both and what each has shown so far.
v1.0.0 was released without the second, and without a power cut of a real disk.

## Power cuts with LazyFS

Killing a process loses nothing it wrote: the kernel still writes its page
cache to disk. A power cut loses whatever was written and not yet synced.
[LazyFS](https://github.com/dsrhaslab/lazyfs) is a FUSE filesystem that keeps
written data in its own cache until it is synced, and drops what was not
synced when it is told to. Jepsen uses it to simulate power loss, and with it
found [lost committed writes in NATS 2.12.1](https://jepsen.io/analyses/nats-2.12.1)
when several nodes lost power at once ([the LazyFS paper](https://www.vldb.org/pvldb/vol17/p3017-ramos.pdf)).

`TestPowerLoss` (`tests/acceptance/powerloss_test.go`) puts each node's data
on a LazyFS mount and runs a workload with `--fsync-mode=every_event`. Each
round kills a node, leaders first, drops its unsynced writes and starts it
again; the last round does that to all three nodes at once. Afterwards every
acknowledged event must have been delivered, none early, and the replicas'
logs must match, as in the other fault tests.

It needs Linux, FUSE that your user can mount (`/dev/fuse`), and a LazyFS
build:

```bash
git clone https://github.com/dsrhaslab/lazyfs && cd lazyfs
(cd libs/libpcache && ./build.sh) && (cd lazyfs && ./build.sh)
cd ../cronos_db_golang
CRONOS_LAZYFS_BIN=$PWD/../lazyfs/lazyfs/build/lazyfs \
  go test -tags acceptance -run '^TestPowerLoss$' -count=1 -v -timeout 40m ./tests/acceptance/
```

`CRONOS_POWERLOSS_ROUNDS` sets the single-node rounds (6). The configuration
the test writes follows LazyFS 0.2's `config/default.toml`. For another
version, pass a configuration with `CRONOS_LAZYFS_CONFIG` and put `{{FIFO}}`
where the fault FIFO path goes.

`CRONOS_POWERLOSS_FSYNC` sets the nodes' `--fsync-mode` (`every_event`).

The test runs LazyFS with one thread (`-s`). With more, this version of it can crash,
which takes the node's disk away and ends the node. The test reports that as what it
is, "LazyFS ended during the test".

**Results (2026-11-19, WSL2 Ubuntu 24.04, LazyFS at commit `3edad01`):**

| `--fsync-mode` | Runs | Outcome |
|---|---|---|
| `every_event` | 3 | Passed: every acknowledged event delivered, none twice, replica logs equal |
| `batch` (the production default) | 2 | Passed, as above |
| `periodic` | 1 | Failed, as it should: one acknowledged event was never delivered, 72 were delivered twice, and one node lost a partition. `periodic` acknowledges before it syncs, and production mode refuses it; the run shows that the test detects lost writes |

Each run cut single nodes six times, leaders first, then all three nodes at
once, under a workload of about 40 publishes per second. These are short runs
on one machine: they show that acknowledgement waits for a synced majority,
not how a long run under load behaves.

LazyFS builds without root when `cmake` and the libfuse3 headers are missing:
`cmake` from a Python virtual environment, the headers from
`apt-get download libfuse3-dev` unpacked with `dpkg -x`, named with `CPATH`
and `LIBRARY_PATH`, and `CMAKE_POLICY_VERSION_MINIMUM=3.5` for CMake 4. The
executable needs `LD_LIBRARY_PATH` pointing at `libs/libpcache/build`.
LazyFS itself has had bugs (Jepsen found one that zeroed a file extended
after a dropped write), so a failure needs a look at the node logs before it
is blamed on CronosDB.

## Power cuts of ext4 and XFS

LazyFS drops data that was not synced, but keeps files that were created,
renamed or removed without a sync of their directory. A machine that loses
power can lose those as well. With `CRONOS_POWERLOSS_FS`, `TestPowerLoss` keeps
each node's data on an ext4 or XFS filesystem of its own, on a loop device, and
cuts it with the shutdown ioctl that xfstests uses for power failures: the node
is stopped, from then on nothing reaches the device any more, neither data nor
the journal, and the next mount recovers from the journal. It needs root, and
`mkfs.ext4` or `mkfs.xfs`:

```bash
sudo env PATH="$PATH" CRONOS_POWERLOSS_FS=xfs \
  go test -tags acceptance -run '^TestPowerLoss$' -count=1 -v -timeout 40m ./tests/acceptance/
```

`CRONOS_POWERLOSS_ROUNDS` (6) and `CRONOS_POWERLOSS_ALL_ROUNDS` (3) are the
cuts of one node and of all three at once. The nightly workflow runs it on
both filesystems, with `every_event` and with `batch`.

**Results (2026-12-30, Linux 6.18, three nodes on one machine):** with
`every_event` (six cuts of one node, one of all) and `batch` (two and six)
nothing acknowledged was lost on either filesystem, and the replicas' logs were
equal. With `periodic`, which acknowledges before it syncs, 99 events were lost
on ext4 and 109 on XFS: the test finds what it is meant to find.

A real power cut is still a separate gate. Neither kind has a disk that
reorders its writes or loses those it has confirmed, so a run on the production
disks with their power pulled remains on the
[release requirements](PRODUCTION_RELEASE.md).

## Gigabytes on every node

The other tests of upgrades, lost disks and backups use a few hundred small
events. `TestDataDrill` (`tests/acceptance/data_drill_test.go`) does the same
with gigabytes on each of three nodes, one after another on one cluster, while
a producer goes on: a rolling upgrade from an earlier release, a node that lost
its disk and is filled again, a restart of every node, a backup of every node,
and the loss of the whole cluster with a restore from those backups. In the end
a consumer must get every event that was acknowledged before the backups, with
its payload and not before its time, and none of those its group had finished,
except the last of them. It reports how long each step took, and the slowest
publishes meanwhile.

```bash
CRONOS_DRILL_GIB=4 CRONOS_UPGRADE_FROM_BINARY=/path/to/an/earlier/cronos-api \
  go test -tags acceptance -run '^TestDataDrill$' -count=1 -v -timeout 3h ./tests/acceptance/
```

It needs about six times its size on the disk (`TMPDIR`). The nightly workflow
runs it with 1 GiB; `drill_gib` sets another size for a run on request.

## Network faults between hosts

`scripts/soak/netem.sh` adds faults on a Linux host, as root. Latency and
loss use `tc netem` on an interface; partitions drop traffic to and from
chosen peers with `iptables`, in a chain of its own (`CRONOS-NETEM`).
`clear` removes all of it.

```bash
sudo scripts/soak/netem.sh delay eth0 80 20     # 80 ms +/- 20 ms on everything sent
sudo scripts/soak/netem.sh loss eth0 2          # drop 2% of packets sent
sudo scripts/soak/netem.sh cut 10.0.0.1         # this host and 10.0.0.1 stop hearing each other
sudo scripts/soak/netem.sh heal 10.0.0.1
sudo scripts/soak/netem.sh clear eth0
```

Latency and loss apply to all traffic on the interface, clients included. A
cut applies on the host where it is run: run it on both hosts for a symmetric
partition, or on one only for a link that fails in one direction.

## The separate-host soak

The soak (`TestSoak`) runs its three nodes as processes of one machine. It
finds lost or early events, leaks and unbounded growth, but the nodes share
one kernel, disk, clock and power supply. The release requirements ask for 24 to
72 hours on three hosts, which has not been done yet.

With `CRONOS_SOAK_REMOTE` naming a JSON file, `TestSoak` drives a cluster
whose nodes run on other hosts. It keeps its ledger on the machine it runs
on, publishes and consumes from there, receives the change feed there, and
does its disruptions with the commands the file gives for each node: start,
kill, freeze and thaw (stop and continue the process), wipe its data, report
the bytes its data takes, and print its log. At the end it checks, as it does
locally, that every acknowledged event was delivered to each group on time
and once, and that the replicas' logs are equal.

Each host keeps its own clock. A node delivers an event when its clock reaches
the event's time, which by the clock of the machine running the soak can be a
few milliseconds before. So in this mode the soak asks every node for its time
throughout the run, as the network-partition test does, and fails only
deliveries earlier than the nodes' clocks were seen ahead of its own, and
every delivery under another time than the event was published with. The
summary gives both counts (`early_deliveries` and `early_by_local_clock`) and
the allowance (`clock_ahead_ms`). Keep the hosts' clocks synchronised (NTP or
chrony): the allowance follows whatever difference it measures.

```json
{
  "ca": "certs/ca.crt", "cert": "certs/client.crt", "key": "certs/client.key",
  "encryption_key_file": "certs/wal.key",
  "cdc_listen": "0.0.0.0:18555", "cdc_url": "http://10.0.0.9:18555/cdc",
  "nodes": [
    {"id": "node1", "grpc": "10.0.0.1:9000", "http": "10.0.0.1:8080", "cluster": "10.0.0.1:7947",
     "start": "ssh n1 sudo systemctl start cronos",
     "kill": "ssh n1 sudo systemctl kill -s KILL cronos",
     "freeze": "ssh n1 sudo systemctl kill -s STOP cronos",
     "thaw": "ssh n1 sudo systemctl kill -s CONT cronos",
     "wipe": "ssh n1 sudo sh -c 'rm -rf /var/lib/cronos/*'",
     "disk": "ssh n1 du -sb /var/lib/cronos | cut -f1",
     "logs": "ssh n1 journalctl -u cronos --no-pager -n 3000"}
  ]
}
```

The file names all three nodes. The nodes run with the settings the soak gives
local nodes: `--dev --auth-enabled=false --cluster --partition-count=4
--replication-factor=3 --min-insync-replicas=2 --fsync-mode=every_event
--encryption-enabled` with the key in `encryption_key_file`, mutual TLS
between them with certificates of the CA in `ca`, `--advertise-grpc-addr`
set to the address in `grpc`, and `CRONOS_CDC_WEBHOOK_URL` set to `cdc_url`,
where the machine running the soak listens on `cdc_listen`. `cert` and `key`
are a certificate of the same CA that the soak reads the replicas' logs with.
The soak's other settings (`CRONOS_SOAK_RATE` and the rest) apply as they do
locally, except the node memory and CPU limits, which are the hosts'.
`scripts/soak/local-remote-node.sh` runs the nodes as processes on one Linux
machine, for trying this mode before hosts are ready.

### With three hosts and ssh

`scripts/soak/ssh-nodes.sh` does all of the above: it makes the certificates,
the file and the nodes' start commands, and starts the soak on the machine it
runs on. That takes three Linux hosts which `ssh` reaches without a password, on
one private network, and a fourth machine in the same network with Go, `openssl`
and a checkout. The nodes run without authentication, on their private addresses
only.

```bash
cat > hosts <<EOF
root@203.0.113.1   10.0.0.1
root@203.0.113.2   10.0.0.2
root@203.0.113.3   10.0.0.3
EOF
CGO_ENABLED=0 go build -o cronos-api ./cmd/api      # or the binary of a release
scripts/soak/ssh-nodes.sh setup ./cronos-api hosts 10.0.0.9
REMOTE_MEMORY_BYTES=4294967296 REMOTE_GOMAXPROCS=4 scripts/soak/ssh-nodes.sh soak 24h
scripts/soak/ssh-nodes.sh status                    # as often as you like
scripts/soak/ssh-nodes.sh clean                     # at the end
```

`setup` prints each host's kernel, boot ID and disk: three different boot IDs
show that they are three machines. The nodes' data goes below `/var/tmp`; name
another disk with `CRONOS_REMOTE_DIR` at `setup`. The soak's log and reports
(`summary.json`, and the samples of memory and disk) are in `~/ssh-soak/latest`.

### Power cuts of real machines

With `CRONOS_REMOTE_POWER` naming a program at `setup`, the soak does not kill a
node, but has its host switched off, and on again before the node is started: the
loss of a leader, the loss during a catch-up, the replaced node and the loss of
the whole cluster, about seven cuts in a run. The program is called with `off` or
`on`, the node and its address, and returns when that is done:

```bash
#!/bin/bash
# The board's own controller; a power strip that can be switched does as well.
exec ipmitool -I lanplus -H "bmc-$2" -U admin -f ~/.bmc-password chassis power "$1"
```

The hosts must start by themselves when their power returns, and answer to `ssh`
within four minutes. `chassis power soft`, `shutdown` and `reboot` write
everything out first and show nothing. Switching off a virtual machine, or a
cloud instance with its provider's hard power-off, drops what its kernel had not
written, but the disk and its cache belong to a host that goes on running.

For more cuts in less time run only the disruptions with one, several times:
`CRONOS_SOAK_ONLY=1,3,6,7 scripts/soak/ssh-nodes.sh soak 60m`.

`scripts/soak/netem.sh` adds latency, loss and partitions between the hosts
while it runs, and the chart's metrics and alerts show memory, disk,
replication and delivery lateness.

`CRONOS_SOAK_ONLY`, `CRONOS_SOAK_WARMUP` and `CRONOS_SOAK_WINDOW` repeat
chosen disruptions of a long run in a short one, for example to compare two
builds on the consumer-group catch-up of the compressed soak.
