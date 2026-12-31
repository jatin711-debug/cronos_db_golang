#!/usr/bin/env bash
# Runs the soak's three nodes on hosts of their own, over ssh: the run that the
# 1.0 gate asks for (docs/FAULT_TESTING.md, "The separate-host soak"). It is
# started on a fourth machine, which publishes, consumes and keeps the ledger.
#
#   ssh-nodes.sh setup <cronos-api> <hosts file> <this machine's address>
#   ssh-nodes.sh soak [duration]      start the soak (24h; at least 20m); it goes on
#                                     without this terminal
#   ssh-nodes.sh status               how far it is, and its verdict at the end
#   ssh-nodes.sh stop                 stop the soak and the nodes
#   ssh-nodes.sh clean                the same, and remove the nodes from the hosts
#   ssh-nodes.sh <start|kill|freeze|thaw|wipe|disk|logs> <node1|node2|node3>
#
# The hosts file has a line for each of the three: how ssh reaches it, and the
# address at which the others do. The nodes listen on that address only, and
# without authentication, so take one in a private network (ports 19101-19503):
#
#   root@203.0.113.1   10.0.0.1
#   root@203.0.113.2   10.0.0.2
#   root@203.0.113.3   10.0.0.3
#
# ssh must log in without asking for a password. The hosts need Linux and bash,
# this machine Go, openssl and a checkout. The server is that of a release, or
# built with CGO_ENABLED=0 for the hosts' system.
#
# CRONOS_REMOTE_DIR is the directory for the nodes on the hosts, absolute, which
# setup and clean delete (/var/tmp/cronos-soak). It must be on the disk to test.
# CRONOS_SSH_ROOT is where this machine keeps the certificates, the settings and
# the reports ($HOME/ssh-soak). The soak's own settings (CRONOS_SOAK_RATE and
# the others in tests/acceptance/soak_test.go) and the nodes'
# (REMOTE_MEMORY_BYTES, REMOTE_SEGMENT_BYTES, REMOTE_GOMAXPROCS) come from the
# environment of "soak".
#
# With real power cuts: if CRONOS_REMOTE_POWER names a program at setup, a node
# is not killed, but its host switched off, and on again before the node is
# started. It is called as "<program> off <node1> <address>" and "... on ...",
# must return when the power is off or on, and can use a remote power switch or
# the board's own controller, for example "ipmitool -H ... chassis power off".
# "chassis power soft", "shutdown" and "reboot" are no power cuts. Neither is
# switching off a virtual machine for the disk of its host, only for the
# memory of its kernel.
set -uo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
root="${CRONOS_SSH_ROOT:-$HOME/ssh-soak}"
state="$root/state"
fail() { echo "ssh-nodes.sh: $*" >&2; exit 1; }

on() { # on <n> <command...>: runs a command on host n
  local n=$1; shift
  # shellcheck disable=SC2154  # targets comes from the settings
  ssh -n -o BatchMode=yes -o ConnectTimeout=10 -o ServerAliveInterval=15 -o StrictHostKeyChecking=accept-new "${targets[$((n - 1))]}" "$@"
}
answers() { on "$1" true 2>/dev/null; }

if [[ ${1:-} == setup ]]; then
  [[ $# -eq 4 && -x $2 && -r $3 ]] || { sed -n '6,14p' "$0" >&2; exit 2; }
  targets=() addrs=()
  while read -r target addr _; do
    [[ -z $target || $target == \#* ]] && continue
    [[ -n $addr ]] || fail "$3: no address for $target"
    targets+=("$target") addrs+=("$addr")
  done < "$3"
  [[ ${#targets[@]} -eq 3 ]] || fail "$3 names ${#targets[@]} hosts, want 3"
  dir="${CRONOS_REMOTE_DIR:-/var/tmp/cronos-soak}"
  [[ $dir =~ ^/[A-Za-z0-9._/-]+/[A-Za-z0-9._-]+$ && $dir != *..* ]] || fail "CRONOS_REMOTE_DIR=$dir: want an absolute path below a directory, without spaces"
  power="${CRONOS_REMOTE_POWER:-}"
  [[ -z $power || -x $power ]] || fail "CRONOS_REMOTE_POWER=$power is not a program"
  [[ -z $power ]] || power="$(cd "$(dirname "$power")" && pwd)/$(basename "$power")"

  mkdir -p "$root"
  CRONOS_REMOTE_ROOT="$state" CRONOS_REMOTE_ADDRS="${addrs[*]}" CRONOS_REMOTE_DRIVER="$4" \
    CRONOS_REMOTE_COMMAND="CRONOS_SSH_ROOT=$root bash $here/ssh-nodes.sh" \
    bash "$here/local-remote-node.sh" setup "$2" || fail "setup failed"
  cp "$here/local-remote-node.sh" "$state/node.sh"
  declare -p targets addrs dir power > "$root/settings"

  for n in 1 2 3; do
    # A directory that an earlier setup made is replaced, any other is refused.
    on $n "if [ -e $dir ] && [ ! -e $dir/node.sh ]; then echo '$dir exists and is not from this script' >&2; exit 1; fi
           if [ -e $dir/node.sh ]; then CRONOS_REMOTE_ROOT=$dir bash $dir/node.sh kill node$n; fi
           rm -rf $dir/node$n $dir/certs && mkdir -p $dir" || fail "node$n: cannot prepare ${targets[$((n - 1))]}"
    tar -C "$state" --exclude=ca.key --exclude=remote.json -cf - . |
      ssh -o BatchMode=yes -o ConnectTimeout=10 "${targets[$((n - 1))]}" "tar -C $dir -xf - --no-same-owner" || fail "node$n: cannot copy the files"
    on $n "cd $dir && said=\$(./cronos-api --help 2>&1); [ \$? -lt 126 ] || { echo \"\$said\" | head -3 >&2; exit 1; }
           printf 'node$n: %s, boot %s, %s free in $dir on %s\n' \"\$(uname -srm)\" \"\$(cut -c1-8 /proc/sys/kernel/random/boot_id)\" \"\$(df -h --output=avail $dir | tail -1 | tr -d ' ')\" \"\$(df --output=source,fstype $dir | tail -1 | tr -s ' ')\"" || fail "node$n: the server does not run there"
  done
  echo "ready: $0 soak 24h"
  exit 0
fi

[[ -r $root/settings ]] || fail "no settings in $root; run setup first"
# shellcheck disable=SC1091
source "$root/settings"
running() { [[ -f $root/pid ]] && kill -0 "$(cat "$root/pid")" 2>/dev/null; }

case "${1:-}" in
  soak)
    running && fail "a soak is running (pid $(cat "$root/pid")); see status"
    duration="${2:-24h}"
    [[ $duration =~ ^([0-9]+)(h|m)$ ]] || fail "duration $duration: want hours or minutes, as in 24h"
    limit=$(( BASH_REMATCH[1] + 180 )) # minutes: the end of a soak takes a while
    [[ ${BASH_REMATCH[2]} == m ]] || limit=$(( BASH_REMATCH[1] * 60 + 180 ))
    # The nodes' settings go with their start command.
    env | grep -E '^REMOTE_(MEMORY_BYTES|SEGMENT_BYTES|GOMAXPROCS)=[0-9]+$' > "$root/node-env"
    out="$root/$(date +%Y%m%d-%H%M%S)"
    mkdir -p "$out"
    ln -sfn "$out" "$root/latest"
    cd "$here/../.." || exit 1
    go test -c -tags acceptance -o "$root/acceptance.test" ./tests/acceptance || fail "the soak does not build"
    git log -1 --format='soak of commit %H' > "$out/soak.log" 2>/dev/null
    cd tests/acceptance || exit 1
    CRONOS_SOAK_REMOTE="$state/remote.json" CRONOS_SOAK_DURATION="$duration" CRONOS_SOAK_OUT="$out" \
      CRONOS_ACCEPTANCE_ARTIFACTS="$out" setsid nohup "$root/acceptance.test" -test.run '^TestSoak$' -test.v \
      -test.timeout "${limit}m" >> "$out/soak.log" 2>&1 < /dev/null &
    echo $! > "$root/pid"
    sleep 3
    running || { cat "$out/soak.log" >&2; fail "the soak ended at once"; }
    echo "started; its log and reports are in $out"
    exit 0
    ;;
  status)
    log="$root/latest/soak.log"
    [[ -r $log ]] || fail "no soak was started"
    if running; then
      echo "running since $(ps -o lstart= -p "$(cat "$root/pid")")"
      grep -E 'disruption|steady workload|publishing ends|every acknowledged' "$log" | tail -n 20
    else
      echo "not running; the end of $(readlink -f "$log"):"
      tail -n 30 "$log"
    fi
    exit 0
    ;;
  stop | clean)
    running && kill "$(cat "$root/pid")"
    rm -f "$root/pid"
    for n in 1 2 3; do
      if ! answers $n; then echo "node$n does not answer; nothing done there" >&2; continue; fi
      on $n "[ ! -e $dir/node.sh ] || CRONOS_REMOTE_ROOT=$dir bash $dir/node.sh kill node$n"
      [[ $1 == stop ]] || on $n "[ ! -e $dir/node.sh ] || rm -rf $dir"
    done
    exit 0
    ;;
esac

action=${1:?usage: see the head of this file} node=${2:?usage: see the head of this file}
[[ $node =~ ^node[123]$ ]] || fail "no node $node"
n=${node#node} addr="${addrs[$((n - 1))]}"

switch_on() { # returns when the host answers
  [[ -n $power ]] && ! answers "$n" || return 0
  "$power" on "$node" "$addr" || fail "$node: cannot switch the power on"
  for _ in $(seq 1 60); do answers "$n" && return 0; sleep 4; done
  fail "$node does not answer after its power was switched on"
}

case "$action" in
  kill)
    if [[ -n $power ]]; then
      "$power" off "$node" "$addr" || fail "$node: cannot switch the power off"
      for _ in $(seq 1 6); do answers "$n" || exit 0; sleep 2; done
      fail "$node still answers after its power was switched off"
    fi
    ;;
  start | wipe) switch_on ;;
  disk) # of a host that is switched off, what it was the last time
    if size=$(on "$n" "CRONOS_REMOTE_ROOT=$dir bash $dir/node.sh disk $node" 2>/dev/null); then
      echo "$size" > "$root/disk-$node"
    fi
    cat "$root/disk-$node" 2>/dev/null || echo 0
    exit 0
    ;;
  freeze | thaw | logs) ;;
  *) fail "unknown action $action" ;;
esac
on "$n" "$(tr '\n' ' ' < "$root/node-env" 2>/dev/null) CRONOS_REMOTE_ROOT=$dir bash $dir/node.sh $action $node"
