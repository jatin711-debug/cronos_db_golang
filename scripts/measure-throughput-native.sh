#!/usr/bin/env bash
# Measures the throughput of three nodes that run as processes on this Linux
# machine. It is the counterpart of measure-throughput-native.ps1, with the same
# settings, and of compare-cluster-throughput.ps1:
#
#   scripts/measure-throughput-native.sh [-b server] [-o directory] [-m production|publish]
#                                        [-s seconds] [-p plan] [-r replicas]
#
# production  RF=3, min-insync-replicas=2, batch fsync, deduplication, TLS, mTLS,
#             JWT and encryption at rest. One consumer group runs all the time, and a
#             trial is valid only if every accepted event was delivered. Each node
#             has 2 CPUs (GOMAXPROCS) and a budget of 384 MiB.
# publish     --dev without TLS, authentication or encryption, periodic fsync and no
#             consumer. Counts accepted publishes only. -r 1 is RF=1 without
#             deduplication, -r 3 is RF=3 with min-insync-replicas=2 and with it.
#
# Without -b the server is built from this checkout. To compare two versions, run
# them in turn on the same machine, several times: the three nodes and the load
# generator share its CPUs and its disk, and single runs differ a lot.
set -euo pipefail
repo=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
server='' out='' mode=production seconds=15 replicas=1
plan=1:1,1:4,100:1,100:4,100:8,1000:1,1000:4,1000:8,1000:16
while getopts b:o:m:s:p:r: option; do
  case $option in
    b) server=$(realpath "$OPTARG") ;;
    o) out=$OPTARG ;;
    m) mode=$OPTARG ;;
    s) seconds=$OPTARG ;;
    p) plan=$OPTARG ;;
    r) replicas=$OPTARG ;;
    *) exit 2 ;;
  esac
done
out=${out:-$repo/build/throughput/linux-$(date +%Y%m%d-%H%M%S)}
mkdir -p "$out" "$repo/build/throughput"
out=$(realpath "$out")
private=$out/private
export CGO_ENABLED=0
tools=$repo/build/throughput
(cd "$repo" && go build -o "$tools/throughput" ./tools/throughput && go build -tags clustertest -o "$tools/cluster-loadtest" cluster_loadtest.go)
if [ -z "$server" ]; then
  server=$tools/cronos-api
  (cd "$repo" && go build -o "$server" ./cmd/api)
fi

pids=()
stop() {
  trap - EXIT
  for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null || true; done
  # One that goes on would take its CPU from every later measurement.
  for _ in $(seq 60); do
    if ! kill -0 "${pids[@]}" 2>/dev/null; then break; fi
    sleep 0.5
  done
  for pid in "${pids[@]}"; do
    if kill -KILL "$pid" 2>/dev/null; then echo "a node did not stop within 30 s and was killed" >&2; fi
    wait "$pid" 2>/dev/null || true
  done
  rm -rf "$private" "$out"/node?-data
}
trap stop EXIT
trap 'exit 1' INT TERM

base=$((20000 + RANDOM % 8000))
port() { echo $((base + $1 * 10 + $2)); } # node, 1 gRPC 2 HTTP 3 gossip 4 cluster 5 Raft
seeds=127.0.0.1:$(port 1 3),127.0.0.1:$(port 2 3),127.0.0.1:$(port 3 3)
scheme=http
common=(--cluster --cluster-expected-nodes=3 "--cluster-seeds=$seeds")
case $mode in
  production)
    scheme=https
    mkdir -m 700 "$private"
    "$tools/throughput" -mode=init "-dir=$private" -names=node1,node2,node3
    CRONOS_AUTH_JWT_SECRET=$(sed -n 's/^CRONOS_AUTH_JWT_SECRET=//p' "$private/server.env")
    export CRONOS_AUTH_JWT_SECRET
    common+=(--partition-count=3 --replication-factor=3 --min-insync-replicas=2 --fsync-mode=batch --flush-interval=2
      --segment-size=16777216 --bloom-capacity=1000000 --compaction-interval=2s --backup-interval=0
      --max-memory-percent=65 --memory-check-interval=250 --max-ready-queue=30000 --max-in-flight=10000
      --memory-limit=$((384 << 20)) --tls-enabled --http-tls-enabled --auth-enabled "--auth-policy-file=$private/policy.json"
      --replication-tls-enabled --encryption-enabled "--encryption-key-file=$private/master.key")
    for prefix in tls replication-tls; do
      common+=("--$prefix-ca-file=$private/ca.crt" "--$prefix-cert-file=$private/tls.crt" "--$prefix-key-file=$private/tls.key")
    done
    # Servers before v0.7.0 do not know this one.
    if "$server" -h 2>&1 | grep -q scheduler-memory; then common+=(--scheduler-memory=33554432); fi
    limits=(GOMAXPROCS=2 GOMEMLIMIT=150MiB)
    ;;
  publish)
    partitions=32 segment=134217728 in_sync=1
    if [ "$replicas" = 3 ]; then partitions=16 segment=33554432 in_sync=2; fi
    common+=(--dev --auth-enabled=false --tracing-enabled=false --fsync-mode=periodic --flush-interval=100
      "--partition-count=$partitions" "--replication-factor=$replicas" "--min-insync-replicas=$in_sync" "--segment-size=$segment")
    limits=(GOMAXPROCS="$(nproc)")
    ;;
  *) echo "unknown mode $mode" >&2; exit 2 ;;
esac

for n in 1 2 3; do
  args=("--node-id=node$n" "--data-dir=$out/node$n-data" "--raft-dir=$out/node$n-data/raft"
    "--grpc-addr=127.0.0.1:$(port $n 1)" "--http-addr=127.0.0.1:$(port $n 2)" "--cluster-gossip-addr=127.0.0.1:$(port $n 3)"
    "--cluster-grpc-addr=127.0.0.1:$(port $n 4)" "--cluster-raft-addr=127.0.0.1:$(port $n 5)")
  if [ $n = 1 ]; then args+=(--cluster-bootstrap); fi
  mkdir -p "$out/node$n-data"
  env "${limits[@]}" "$server" "${common[@]}" "${args[@]}" > "$out/node$n.log" 2>&1 &
  pids+=($!)
done
unset CRONOS_AUTH_JWT_SECRET
ready=0
for _ in $(seq 100); do
  ready=0
  for n in 1 2 3; do
    if curl -fsSk -m 2 "$scheme://127.0.0.1:$(port $n 2)/health/ready" > /dev/null 2>&1; then ready=$((ready + 1)); fi
  done
  if [ $ready = 3 ]; then break; fi
  sleep 1
done
if [ $ready != 3 ]; then echo "the cluster did not become ready; see $out" >&2; exit 1; fi
sleep 5

status=0
if [ "$mode" = production ]; then
  GOMAXPROCS=2 GOMEMLIMIT=96MiB "$tools/throughput" "-dir=$private" "-seconds=$seconds" -max-events=500000 -payload=256 "-plan=$plan" \
    "-nodes=node1=127.0.0.1:$(port 1 1),node2=127.0.0.1:$(port 2 1),node3=127.0.0.1:$(port 3 1)" > "$out/trials.jsonl" 2> "$out/client.log" || status=$?
  if [ -f "$private/results.json" ]; then cp "$private/results.json" "$out/"; fi
else
  load=(-publishers=32 -events=50000 -allow-duplicate=true)
  if [ "$replicas" = 3 ]; then load=(-publishers=16 -events=5000 -allow-duplicate=false); fi
  for n in 1 2 3; do load+=("-node$n-grpc=127.0.0.1:$(port $n 1)" "-node$n-http=127.0.0.1:$(port $n 2)"); done
  "$tools/cluster-loadtest" -nodes=3 -payload=256 -delay=0 -topic=cluster-loadtest -round-robin=true -batch -batch-size=4000 \
    "-partition-count=$partitions" "${load[@]}" > "$out/loadtest.txt" 2> "$out/client.log" || status=$?
  grep -E 'Duration:|Total Published:|Total Errors:|Throughput:' "$out/loadtest.txt" || true
fi
# What each node used in all. CPU time per event differs less between runs than the
# rate does on a machine that the nodes share.
ticks=$(getconf CLK_TCK)
for n in 1 2 3; do
  proc=/proc/${pids[n - 1]}
  if [ -r "$proc/stat" ]; then
    echo "node$n $(awk '/^VmHWM/ {printf "%.0f MiB", $2 / 1024}' "$proc/status"), $(sed 's/.*) //' "$proc/stat" | awk -v t="$ticks" '{printf "%.1f", ($12 + $13) / t}') s of CPU"
  else
    echo "node$n exited"
  fi
done | tee "$out/resources.txt"
echo "results: $out"
exit $status
