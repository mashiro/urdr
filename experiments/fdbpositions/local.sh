#!/bin/bash
# Run from experiments/fdbpositions with a local Docker Desktop daemon.
set -euo pipefail
export GOPROXY=off GOSUMDB=off GONOPROXY=none GOTOOLCHAIN=local GOTELEMETRY=off
cache=$(go env GOMODCACHE)
out=$PWD/.local
mkdir -p "$out"
log=raw/$1.monitor
set -C
exec 3>"$log"
space() {
  df -Pk . | awk 'NR==2 {print "hostKiB", $4; exit ($4<13631488)}' >&3
  memory_pressure -Q | awk '/percentage/ {print $NF; exit ($NF+0<15)}' >&3
}
space
id=$(docker create --pull=never --network none --init --memory=1536m --cpus=2 \
  -v "$(cd ../.. && pwd):/repo:ro" -v "$out:/repo/experiments/fdbpositions/.local" \
  -v "$cache:/go/pkg/mod:ro" -w /repo/experiments/fdbpositions \
  -e GOPROXY -e GONOPROXY -e GOSUMDB -e GOTOOLCHAIN -e GOTELEMETRY \
  -e GOMAXPROCS=2 -e GOCACHE=/tmp/go-cache urdr-fdb748 sleep infinity)
trap 'docker rm -fv "$id" >/dev/null' EXIT
docker start "$id" >/dev/null
sample() {
  date -u +%FT%TZ >&3
  space || return 1
  docker exec "$id" bash -ec '
    awk "/MemAvailable/ {print \$2; exit (\$2<1048576)}" /proc/meminfo
    awk "/full/ {print \$2; split(\$2,a,\"=\"); exit (a[2]+0>=5)}" /proc/pressure/memory
    df -Pk / | awk "NR==2 {print \$4; exit (\$4<13631488)}"
    cat /sys/fs/cgroup/memory.current
  ' >&3
}
sample
if [[ $1 == build* ]]; then
  docker exec "$id" bash -ec 'go version; bash offline.sh "$1"' bash "${2:-build}" &
else
  output="raw/$1.jsonl"
  if [[ ${4:-false} == probe || ${4:-false} == trust ]]; then output="raw/$1.txt"; fi
  docker exec "$id" bash -ec '
    echo bench:positions@127.0.0.1:4500 >/tmp/fdb.cluster
    fdbserver -C /tmp/fdb.cluster -p 127.0.0.1:4500 -i 0000000000000001 \
      -d /data -L /tmp -m 960MiB -M 128MB --cache-memory 128MiB >&2 &
    sleep 2
    fdbcli -C /tmp/fdb.cluster --timeout 15 --exec "configure new single ssd" >&2
    if [[ $3 == trust ]]; then
      exec .local/probe -owned -test.run "^TestTrust$" -test.timeout 3m -test.v
    fi
    if [[ $3 == probe ]]; then
      exec .local/probe -owned -test.run "^TestDelivery$" -test.timeout 3m -test.v
    fi
    exec .local/positions -owned="$3" -cluster /tmp/fdb.cluster -workers "$2" -pairs 4 -commands "$1"
  ' bash "${2:-0}" "${3:-16}" "${4:-false}" >"$output" 2>"raw/$1.log" &
fi
pid=$!
while kill -0 "$pid" 2>/dev/null; do
  sample || { echo 'pressure or sampling failure' >&3; exit 1; }
  sleep 3
done
wait "$pid"
