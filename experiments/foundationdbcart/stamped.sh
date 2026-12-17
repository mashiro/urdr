#!/bin/bash
# One disposable local comparison arm. Hold the shared load lock throughout.
set -euo pipefail
cd "$(dirname "$0")"
direct=0
burst=0
server_memory=2GiB
container_memory=3500m
case ${1:-} in
  direct-built|burst-built)
    direct=1
    if [[ $1 == burst-built ]]; then burst=1; fi
    stamped=1
    server_memory=4GiB
    container_memory=5g
    FDB_FIRST_WRITE=1 FDB_COMPACT=1 FDB_PULL_WINDOW=1 FDB_SQL_SET=1
    FDB_SUBSCRIBER_WORKERS=2 FDB_PULL_GATE=1 FDB_DEFER=0
    FDB_INDEX=0 FDB_STAGED=${FDB_STAGED:-0} FDB_PACE=0
    [[ $FDB_STAGED =~ ^[01]$ ]] || exit 2
    FDB_ENGINE=${FDB_ENGINE:-ssd-rocksdb-v1}
    FDB_WIDE_PULL=${FDB_WIDE_PULL:-1}
    ;;
  dense) stamped=0 ;;
  stamped|sql-test|build|stamped-built) stamped=1 ;;
  *) echo 'usage: bash stamped.sh dense|stamped|sql-test|build|stamped-built|direct-built|burst-built' >&2; exit 2 ;;
esac
case ${FDB_ENGINE:-ssd} in
  ssd|ssd-rocksdb-v1) ;;
  *) echo 'expected FDB_ENGINE=ssd or ssd-rocksdb-v1' >&2; exit 2 ;;
esac
[[ ${FDB_WIDE_PULL:-0} =~ ^[01]$ ]] || exit 2
[[ ${FDB_WRITE_SAMPLE:-0} == 0 || ( ${FDB_WRITE_SAMPLE:-0} =~ ^[12]$ && $1 == direct-built ) ]] || exit 2
[[ ${FDB_BOUNDED_OFFER:-0} =~ ^(0|1|192|320)$ ]] || exit 2
[[ ${FDB_RANGE_AUDIT:-0} == 0 || ( ${FDB_RANGE_AUDIT:-0} == 1 && $direct == 1 ) ]] || exit 2
[[ ${FDB_HEAD_PROBE:-0} == 0 || ( ${FDB_HEAD_PROBE:-0} == 1 && ${FDB_RANGE_AUDIT:-0} == 1 ) ]] || exit 2
[[ ${FDB_EXACT_AUDIT:-0} == 0 || ( ${FDB_EXACT_AUDIT:-0} == 1 && ${FDB_RANGE_AUDIT:-0} == 1 ) ]] || exit 2
[[ ${FDB_SHARD_READ:-0} == 0 || ( ${FDB_SHARD_READ:-0} == 1 && ${FDB_RANGE_AUDIT:-0} == 1 ) ]] || exit 2
[[ ${FDB_COMPARE_AUDIT:-0} == 0 || ( ${FDB_COMPARE_AUDIT:-0} == 1 && ${FDB_RANGE_AUDIT:-0} == 1 && $1 == direct-built ) ]] || exit 2
[[ ${FDB_STATEMENT:-0} == 0 || ( ${FDB_STATEMENT:-0} == 1 && $direct == 1 ) ]] || exit 2
[[ ${FDB_SPLIT:-0} == 0 || ( ${FDB_SPLIT:-0} == 1 && $direct == 1 ) ]] || exit 2
block_cache_mib=0
if [[ ${FDB_SPLIT:-0} == 1 && $FDB_ENGINE == ssd-rocksdb-v1 ]]; then
  # The engine default of 4 GiB exceeds the split storage process limit.
  block_cache_mib=1024
fi
block_cache_mib=${FDB_BLOCK_CACHE_MIB:-$block_cache_mib}
if [[ $block_cache_mib != 0 ]]; then
  [[ $direct == 1 && $FDB_ENGINE == ssd-rocksdb-v1 && $block_cache_mib =~ ^[1-9][0-9]{0,3}$ ]] || exit 2
fi
if [[ ${FDB_WHOLE_KEY:-0} != 0 ]]; then
  [[ $FDB_WHOLE_KEY == 1 && $direct == 1 && $FDB_ENGINE == ssd-rocksdb-v1 ]] || exit 2
fi
if [[ $1 == direct-built ]]; then
  [[ ${RATE:-1280} =~ ^[1-9][0-9]{0,3}(,[1-9][0-9]{0,3}){0,2}$ ]] || exit 2
  IFS=, read -ra rates <<<"${RATE:-1280}"
  for rate in "${rates[@]}"; do (( rate <= 8192 )) || exit 2; done
else
  [[ ${RATE:-1280} =~ ^[1-9][0-9]*$ ]] || exit 2
fi
[[ ${FDB_DEFER:-0} =~ ^[01]$ ]] || exit 2
out="$PWD/.local/dense"
if [[ $1 != stamped-built && $direct == 0 ]]; then
  bash dense.sh build
  docker run --rm --network none --pull=never --memory=2g --cpus=3 \
    -v "$(cd ../.. && pwd):/repo:ro" -v "$out:/out" -v "$(go env GOMODCACHE):/go/pkg/mod:ro" \
    -w /repo/experiments/foundationdbcart -e GOPROXY=off -e GOSUMDB=off \
    -e GOCACHE=/out/cache -e GOTOOLCHAIN=local -e GOMAXPROCS=3 urdr-fdb748 bash -ec '
    go test -modfile=/out/go.mod -mod=readonly -tags=densesystem -c -o /out/systemtest ./_dense
    go build -o /out/offer ./_offer'
fi
if [[ $1 == build ]]; then exit 0; fi
writer_bin=systemtest
if [[ ${FDB_FIRST_WRITE:-0} == 1 ]]; then
  [[ ( $1 == stamped-built || $direct == 1 ) && -x "$out/systemtest-first" ]] || {
    echo 'Build the first-write variant and use stamped-built' >&2
    exit 2
  }
  writer_bin=systemtest-first
fi
if [[ -n ${FDB_PG_SHARED_BUFFERS_MIB:-} ]]; then
  [[ $direct == 1 && $FDB_PG_SHARED_BUFFERS_MIB =~ ^[1-9][0-9]*$ ]] || exit 2
fi
buffers=128MB
cache=256MiB
heap=off
if [[ ${FDB_COMPACT:-0} == 1 ]]; then
  buffers=${FDB_PG_SHARED_BUFFERS_MIB:-32}MB
  cache=64MiB
  if [[ ${FDB_LARGE_CACHE:-0} == 1 ]]; then cache=192MiB; fi
  heap=128MiB
fi
if [[ $direct == 1 ]]; then cache=512MiB; fi
pg=$(docker run --rm -d --network none --pull=never --memory=900m --cpus=1.5 \
  -e POSTGRES_HOST_AUTH_METHOD=trust postgres:19.0 -c "shared_buffers=$buffers")
trap 'docker stop -t 5 "$pg" >/dev/null' EXIT
if [[ $1 == sql-test ]]; then
  for _ in {1..30}; do
    if docker exec "$pg" pg_isready -h 127.0.0.1 -U postgres >/dev/null; then break; fi
    sleep 1
  done
  docker run --rm --network "container:$pg" --pull=never --memory=1g --cpus=2 \
    -v "$out:/out:ro" -e SYSTEM_SQL=postgres -e PGHOST=127.0.0.1 \
    -e PGUSER=postgres -e PGDATABASE=postgres -e ROLE=set-test \
    urdr-fdb748 /out/systemtest -test.run '^TestSQLSet$' -test.v
  exit
fi
docker run -i --rm --init --network "container:$pg" --pull=never --memory="$container_memory" --cpus=5 \
  -e FDB_ENGINE="${FDB_ENGINE:-ssd}" -e FDB_WIDE_PULL="${FDB_WIDE_PULL:-0}" \
  -e FDB_HEAD_PROBE="${FDB_HEAD_PROBE:-0}" -e FDB_RANGE_AUDIT="${FDB_RANGE_AUDIT:-0}" -e FDB_SPLIT="${FDB_SPLIT:-0}" \
  -e FDB_BLOCK_CACHE_MIB="$block_cache_mib" \
  -e FDB_COMPARE_AUDIT="${FDB_COMPARE_AUDIT:-0}" \
  -e FDB_STATEMENT="${FDB_STATEMENT:-0}" -e FDB_SHARD_READ="${FDB_SHARD_READ:-0}" -e FDB_EXACT_AUDIT="${FDB_EXACT_AUDIT:-0}" -e FDB_WHOLE_KEY="${FDB_WHOLE_KEY:-0}" \
  -e FDB_WRITE_SAMPLE="${FDB_WRITE_SAMPLE:-0}" -e FDB_BOUNDED_OFFER="${FDB_BOUNDED_OFFER:-0}" -e DIRECT="$direct" -e BURST="$burst" -e SERVER_MEMORY="$server_memory" \
  -v "$out:/out:ro" -w /tmp -e GOMAXPROCS=2 -e FDB_STAMPED="$stamped" \
  -e FDB_SUBSCRIBER_WORKERS="${FDB_SUBSCRIBER_WORKERS:-1}" -e SYSTEM_RATES="${RATE:-1280}" \
  -e FDB_SQL_SET="${FDB_SQL_SET:-0}" -e FDB_PULL_WINDOW="${FDB_PULL_WINDOW:-0}" \
  -e FDB_PULL_GATE="${FDB_PULL_GATE:-0}" -e FDB_WRITER_POOL="${FDB_WRITER_POOL:-0}" \
  -e FDB_PACE="${FDB_PACE:-0}" -e FDB_REUSE="${FDB_REUSE:-0}" -e FDB_WRITER_LIMIT="${FDB_WRITER_LIMIT:-0}" \
  -e FDB_INDEX="${FDB_INDEX:-0}" -e FDB_STAGED="${FDB_STAGED:-0}" -e FDB_CACHE="$cache" -e GOMEMLIMIT="$heap" \
  -e WRITER_BIN="$writer_bin" -e FDB_FIRST_WRITE="${FDB_FIRST_WRITE:-0}" \
  -e FDB_DEFER="${FDB_DEFER:-0}" -e FDB_SAMPLE="${FDB_SAMPLE:-0}" \
  urdr-fdb748 timeout 370 bash -euo pipefail <<'RUN'
# Fail the disposable arm if the shared VM starts stalling.
(
  while true; do
    if ! awk '
      /^MemAvailable:/ {avail=$2}
      /^full / {split($2,a,"="); psi=a[2]}
      END {
        print "MEMORY",avail,psi
        exit !(avail >= 1048576 && psi != "" && psi+0 < 5)
      }' /proc/meminfo /proc/pressure/memory; then
      echo "shared VM pressure stop" >&2
      kill -TERM "$$"
      exit 1
    fi
    sleep 3
  done
) &
export SYSTEM_SQL=postgres PGUSER=postgres PGHOST=127.0.0.1 PGDATABASE=postgres
export OTEL_SDK_DISABLED=true SYSTEM_TRIAL=earlythree
export GENERATOR_IP=127.0.0.1 AUDIT_ADDR=127.0.0.1:8700
echo trial:io@127.0.0.1:4500 >/tmp/fdb.cluster
storage_args=()
if [[ $FDB_SPLIT == 1 ]]; then
  SERVER_MEMORY=2500MiB
  storage_args=(-c storage)
fi
# RocksDB has a separate block cache from fdbserver's --cache-memory.
if [[ $FDB_BLOCK_CACHE_MIB != 0 ]]; then
  storage_args+=(--knob_rocksdb_block_cache_size "$((FDB_BLOCK_CACHE_MIB * 1024 * 1024))")
fi
if [[ $FDB_WHOLE_KEY == 1 ]]; then
  storage_args+=(--knob_rocksdb_bloom_whole_key_filtering 1)
fi
fdbserver -C /tmp/fdb.cluster -p 127.0.0.1:4500 -i 0000000000000001 \
  "${storage_args[@]}" \
  -d /tmp/data -L /tmp -m "$SERVER_MEMORY" -M 256MB --cache-memory "$FDB_CACHE" &
storage=$!
if [[ $FDB_SPLIT == 1 ]]; then
  fdbserver -C /tmp/fdb.cluster -p 127.0.0.1:4501 -i 0000000000000001 -c transaction \
    -d /tmp/txn -L /tmp -m 1500MiB -M 256MB --cache-memory 128MiB &
  transaction=$!
fi
sleep 3
fdbcli -C /tmp/fdb.cluster --timeout 20 --exec "configure new single $FDB_ENGINE"
ROLE=schema /out/systemtest -test.run '^TestSystemHosts$'
ROLE=seed /out/systemtest -test.run '^TestCapacityRun$'
if [[ $FDB_WHOLE_KEY == 1 ]]; then
  find /tmp/data -name 'OPTIONS-*' -exec grep -h '^[[:space:]]*whole_key_filtering=' {} + | sort -u | grep -x '[[:space:]]*whole_key_filtering=true'
fi
if [[ $FDB_STAMPED == 1 ]]; then
  /out/gateway -domain shop -source shop-1 -audit-log &
  auditor=$!
fi
for slot in 0 1; do
  args=(-listen "127.0.0.1:$((8401+slot))" -domain shop -source shop-1)
  if [[ $FDB_STAMPED == 0 ]]; then args+=(-write-slot "$slot"); fi
  if [[ $FDB_PULL_WINDOW == 1 ]]; then args+=(-pull-window); fi
  /out/gateway "${args[@]}" &
  gateways[slot]=$!
done
export SYSTEM_URL=http://127.0.0.1:8401,http://127.0.0.1:8402
writer_test=TestSystemRole
if [[ $DIRECT == 1 ]]; then
  writer_test=TestDirectWriter
  "/out/$WRITER_BIN" -test.list '^TestDirectWriter$' | grep -qx TestDirectWriter
fi
ROLE=writer ADDR=127.0.0.1:8080 "/out/$WRITER_BIN" -test.run "^${writer_test}$" &
writer=$!
subscribe() {
  ROLE=subscriber ADDR=127.0.0.1:8600 exec /out/systemtest -test.run '^TestSystemRole$'
}
if [[ $FDB_DEFER == 0 ]]; then
  subscribe &
  subscriber=$!
fi
sleep 40
if [[ $FDB_SAMPLE == 1 ]]; then
  (
    roles=("$storage" "${gateways[@]}" "$writer")
    if [[ $FDB_DEFER == 0 ]]; then roles+=("$subscriber"); fi
    if [[ $FDB_SPLIT == 1 ]]; then roles+=("$transaction"); fi
    files=()
    for pid in "${roles[@]}"; do files+=("/proc/$pid/stat"); done
    while true; do
      awk -v at="$(date +%s%3N)" '
        BEGIN {printf "CPU %s",at}
        FILENAME ~ /snmp/ {if ($1=="Tcp:" && $2!="RtoAlgorithm") printf " opens=%s retrans=%s",$6,$13; next}
        FILENAME ~ /cpu.stat/ {if ($1=="usage_usec" || $1=="nr_periods" || $1=="nr_throttled") printf " %s=%s",$1,$2; next}
        {printf " %d",$14+$15}
        END {print ""}' /proc/net/snmp /sys/fs/cgroup/cpu.stat "${files[@]}"
      sleep 5
    done
  ) &
fi
if [[ $BURST == 1 ]]; then
  ROLE=burst /out/systemtest -test.run '^TestCapacityBurst$' -test.v | tee /tmp/burst.log
  grep -q '^BURST ' /tmp/burst.log
else
  if [[ $FDB_DEFER == 1 ]]; then
    ( /out/offer && subscribe ) &
    subscriber=$!
  else
    (
      IFS=, read -ra rates <<<"$SYSTEM_RATES"
      for rate in "${rates[@]}"; do /out/offer; done
    ) &
  fi
  # The collector retains every receipt for the final audit.
  if [[ $SYSTEM_RATES == *,* ]]; then export GOMEMLIMIT=512MiB; fi
  ROLE=capacity /out/systemtest -test.run '^TestCapacityRun$' -test.v
fi
kill -TERM "$subscriber"
wait "$subscriber"
if [[ $FDB_STAMPED == 1 ]]; then kill -0 "$auditor"; fi
if [[ $FDB_SPLIT == 1 ]]; then kill -0 "$storage" "$transaction"; fi
if [[ $FDB_COMPARE_AUDIT == 1 ]]; then
  kill -TERM "$auditor"
  wait "$auditor" || [[ $? == 143 ]]
  ROLE=audit-compare GOMEMLIMIT=128MiB /out/systemtest -test.run "^TestAuditComparison$" -test.v | tee /tmp/scan.log
  grep -q "^--- PASS: TestAuditComparison" /tmp/scan.log
fi
RUN
