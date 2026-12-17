#!/bin/bash
# Run under fleet-lock after dense.sh build has prepared the offline module.
set -euo pipefail
cd "$(dirname "$0")"
out=$PWD/.local/dense
test -f "$out/go.mod"
tmp=$(mktemp -d "$out/hybrid.XXXXXX")

cleanup() {
  if [[ -d "$tmp/sync" ]]; then
    rmdir "$tmp/sync/freeze" 2>/dev/null || true
    rmdir "$tmp/sync"/{ready,drained}{0,1} 2>/dev/null || true
    rmdir "$tmp/sync"
  fi
  rm -f "$tmp/pause.sh" "$tmp/fdb.sh" "$tmp/race" "$tmp/compare" "$tmp/cluster_client.go" "$tmp/overlay.json"
  rmdir "$tmp"
}
trap cleanup EXIT
overlay=
case ${HYBRID_SWEEP:-0} in
  0) ;;
  1|hold|wide) HYBRID_LONG=1 ;;
  *) exit 2 ;;
esac
if [[ ${HYBRID_FOLD:-0} == 1 ]]; then overlay="fold"; fi
case ${HYBRID_PROPOSE:-0} in
  0) ;;
  1|all) [[ -z $overlay && ${HYBRID_APP:-0} == 1 ]] || exit 2; overlay=propose ;;
  *) exit 2 ;;
esac
if [[ ${HYBRID_ROLES:-0} == 1 ]]; then [[ -n ${HYBRID_CPU:-} ]] || exit 2; fi
case ${HYBRID_GATEWAYS:-0} in
  0) ;;
  1|2) [[ -n ${HYBRID_CPU:-} ]] || exit 2 ;;
  *) exit 2 ;;
esac
if [[ ${HYBRID_COMPACT_SQL:-0} == 1 ]]; then [[ ${HYBRID_JOINED:-0} == 1 ]] || exit 2; fi
if [[ ${HYBRID_HINT:-0} == 1 ]]; then [[ ${HYBRID_DECISION_INDEX:-0} == 1 ]] || exit 2; fi
if [[ ${HYBRID_WIDER:-0} == 1 ]]; then [[ ${HYBRID_JOINED:-0} == 1 ]] || exit 2; fi
case ${HYBRID_WORKING_SET:-256} in 256) ;; 4096) [[ ${HYBRID_SWEEP:-} == wide && ${HYBRID_JOINED:-0} == 1 ]] || exit 2 ;; *) exit 2 ;; esac
case ${HYBRID_PRESSURE:-} in "") ;; flush|recent|summary|full-summary|cold|parallel|preprobe) [[ ${HYBRID_DECISION_INDEX:-0} == 1 ]] || exit 2 ;; *) exit 2 ;; esac
if [[ ${HYBRID_ADVANCE:-0} == 1 ]]; then [[ ${HYBRID_JOINED:-0} == 1 ]] || exit 2; fi
if [[ ${HYBRID_DECISION_INDEX:-0} == 1 ]]; then [[ ${HYBRID_SHORT_KEYS:-0} == 1 && ${HYBRID_COMMAND_FIRST:-0} == 0 && ${HYBRID_JOINED:-0} == 1 ]] || exit 2; fi
if [[ ${HYBRID_SHORT_KEYS:-0} == 1 ]]; then [[ ${HYBRID_SMALL_HEAD:-0} == 1 ]] || exit 2; fi
if [[ ${HYBRID_OPAQUE:-0} == 1 ]]; then [[ ${HYBRID_INGRESS:-0} == 1 ]] || exit 2; fi
if [[ ${HYBRID_COMMAND_FIRST:-0} == 1 ]]; then [[ ${HYBRID_SMALL_HEAD:-0} == 1 ]] || exit 2; fi
if [[ ${HYBRID_ASSIGNED:-0} == 1 ]]; then [[ ${HYBRID_PACKET:-0} == 1 ]] || exit 2; fi
if [[ ${HYBRID_JOINED:-0} == 1 ]]; then [[ ${HYBRID_INGRESS:-0} == 1 ]] || exit 2; fi
if [[ ${HYBRID_INGRESS:-0} == 1 ]]; then [[ ${HYBRID_PACKET:-0} == 1 ]] || exit 2; fi
if [[ ${HYBRID_PACKET:-0} == 1 ]]; then [[ ${HYBRID_VECTOR:-0} == 1 ]] || exit 2; fi
if [[ ${HYBRID_VECTOR:-0} == 1 ]]; then [[ $overlay == propose && ${HYBRID_GATEWAYS:-0} == 2 ]] || exit 2; fi
case ${FDB_WHOLE_KEY:-0} in 0|1) ;; *) exit 2 ;; esac
case ${HYBRID_CPU:-} in
  '') ;;
  3|5) HYBRID_TRANSPORT=cpu ;;
  *) exit 2 ;;
esac
case ${HYBRID_TRANSPORT:-} in
  '') ;;
  local|group|split|cpu) [[ $overlay == propose && ( ${HYBRID_SWEEP:-} == hold || ${HYBRID_SWEEP:-} == wide ) ]] || exit 2 ;;
  *) exit 2 ;;
esac
case ${HYBRID_DURATION:-} in
  "") ;;
  extended|medium|sustained|minute|steady) [[ $overlay == propose && ${HYBRID_SWEEP:-} == wide && -n ${HYBRID_CPU:-} ]] || exit 2 ;;
  *) exit 2 ;;
esac
case ${HYBRID_COPY_WRITERS:-} in
  "") ;;
  1|2) [[ ${HYBRID_JOINED:-0} == 1 && ${HYBRID_BULK:-0} == 1 && ${HYBRID_ADVANCE:-0} == 1 ]] || exit 2 ;;
  *) exit 2 ;;
esac
case ${HYBRID_QUORUM:-0} in
  0) ;;
  1) [[ ${HYBRID_REMOTE:-0} == 1 && ${HYBRID_PACE:-} =~ ^(solo|pair|6144)$ && ${HYBRID_OUTAGE:-0} == 0 && ${FDB_WHOLE_KEY:-0} == 0 ]] || exit 2 ;;
  *) exit 2 ;;
esac
case ${HYBRID_REMOTE:-0} in
  0) ;;
  1) [[ ${HYBRID_BRIDGE:-0} == 1 && ${HYBRID_HINT:-0} == 1 &&
        ${HYBRID_HEAD_CACHE:-0} == 0 && -z ${HYBRID_PRESSURE:-} &&
        ${HYBRID_SMALL_HEAD:-0} == 1 && ${HYBRID_SHORT_KEYS:-0} == 1 &&
        ${HYBRID_DECISION_INDEX:-0} == 1 && ${HYBRID_PACKET:-0} == 1 ]] || exit 2 ;;
  *) exit 2 ;;
esac
case ${HYBRID_OUTAGE:-0} in
  0) ;;
  1) [[ ${HYBRID_BRIDGE:-0} == 1 && ${HYBRID_PACE:-} == pair ]] || exit 2 ;;
  *) exit 2 ;;
esac
case ${HYBRID_BRIDGE:-0} in
  0) ;;
  1) [[ ${HYBRID_PACE:-} =~ ^(solo|pair|hot|6144)$ ]] || exit 2 ;;
  *) exit 2 ;;
esac
if [[ ${HYBRID_DURATION:-} == steady && ${HYBRID_PACE:-} != 6144 ]]; then exit 2; fi
case ${HYBRID_PACE:-0} in
  6144)
    [[ ${HYBRID_QUORUM:-0} == 1 && ${HYBRID_MODEL:-} == binary &&
       ${HYBRID_DURATION:-} == steady && ${HYBRID_CELLS:-} == 2 ]] || exit 2 ;;
  solo|pair|hot)
    [[ ${HYBRID_MODEL:-} == binary && ( ${HYBRID_DURATION:-} == extended || ${HYBRID_DURATION:-} == sustained ) ]] || exit 2
    if [[ $HYBRID_PACE == solo ]]; then
      [[ ${HYBRID_CELLS:-} == 1 ]] || exit 2
    else
      [[ ${HYBRID_CELLS:-} == 2 ]] || exit 2
    fi ;;
  0) ;;
  1) [[ ${HYBRID_CELLS:-} == 1 && ${HYBRID_MODEL:-} == binary && ${HYBRID_DURATION:-} == sustained ]] || exit 2 ;;
  *) exit 2 ;;
esac
case ${HYBRID_MIXED_HEAD:-0} in
  0) ;;
  1) [[ ${HYBRID_HEAD_CACHE:-0} == 1 ]] || exit 2 ;;
  *) exit 2 ;;
esac
case ${HYBRID_STRIPES:-0} in
  0) ;;
  1) [[ ${HYBRID_HEAD_CACHE:-0} == 1 ]] || exit 2 ;;
  *) exit 2 ;;
esac
case ${HYBRID_HEAD_CACHE:-0} in
  0) ;;
  1) [[ ${HYBRID_HINT:-0} == 1 && ${HYBRID_JOINED:-0} == 1 ]] || exit 2 ;;
  *) exit 2 ;;
esac
case ${HYBRID_PROFILE:-0} in
  0) ;;
  1) [[ ${HYBRID_CELLS:-} == 1 && ${HYBRID_JOINED:-0} == 1 ]] || exit 2 ;;
  *) exit 2 ;;
esac
case ${HYBRID_MODEL:-} in
  "") ;;
  total|lines|binary) [[ ${HYBRID_JOINED:-0} == 1 ]] || exit 2 ;;
  *) exit 2 ;;
esac
case ${HYBRID_CELLS:-} in
  "") ;;
  1|2)
    [[ ${HYBRID_CPU:-} == 5 && ${HYBRID_ROLES:-} == 1 && ${HYBRID_JOINED:-} == 1 &&
       ${HYBRID_SWEEP:-} == wide && ${HYBRID_WORKING_SET:-256} == 256 &&
       ${HYBRID_ADVANCE:-} == 1 && ${HYBRID_GATEWAYS:-} == 2 &&
       -n ${HYBRID_DURATION:-} ]] || exit 2 ;;
  *) exit 2 ;;
esac
if [[ -n $overlay ]]; then
  cp ../../cluster_client.go "$tmp/"
  patch -d "$tmp" -p1 -F0 <"raw/hybrid-$overlay.patch"
  echo '{"Replace":{"/repo/cluster_client.go":"/bin-test/cluster_client.go"}}' >"$tmp/overlay.json"
fi
docker run --rm --network none --pull=never --memory=2g --cpus=3 \
  -v "$(cd ../.. && pwd):/repo:ro" -v "$out:/out" -v "$tmp:/bin-test" \
  -v "$(go env GOMODCACHE):/go/pkg/mod:ro" -w /repo/experiments/foundationdbcart \
  -e GOPROXY=off -e GOSUMDB=off -e GOCACHE=/out/cache -e GOMAXPROCS=3 \
  -e OVERLAY="$overlay" -e GOTOOLCHAIN=local urdr-fdb748 bash -ec '
  flags=(-modfile=/out/go.mod -mod=readonly -tags=densesystem)
  if [[ -e /bin-test/overlay.json ]]; then flags+=(-overlay=/bin-test/overlay.json -tags=densesystem,hybrid"$OVERLAY"); fi
  go vet "${flags[@]}" ./_dense
  go test "${flags[@]}" -race -c -o /bin-test/race ./_dense
  go test "${flags[@]}" -c -o /bin-test/compare ./_dense'

cp hybrid-pause.sh "$tmp/pause.sh"
cp hybrid-fdb.sh "$tmp/fdb.sh"
run_cell() (
  pg="" fdb="" app="" net=none
  peers=()
  cluster_dir=
  # shellcheck disable=SC2329 # Invoked by the EXIT trap.
  cleanup_cell() {
    local failed=0
    if [[ -n $app ]]; then
      docker logs "$app" || failed=1
      docker rm -f "$app" >/dev/null || failed=1
    fi
    if [[ -n $pg ]]; then docker stop -t 5 "$pg" >/dev/null || failed=1; fi
    if [[ -n $fdb ]]; then docker stop -t 5 "$fdb" >/dev/null || failed=1; fi
    if (( ${#peers[@]} )); then docker stop -t 5 "${peers[@]}" >/dev/null || failed=1; fi
    if [[ -n $cluster_dir ]]; then
      rm -f "$cluster_dir/new-cluster" "$cluster_dir/cluster" || failed=1
      rmdir "$cluster_dir" || failed=1
    fi
    if [[ $net != none ]]; then docker network rm "$net" >/dev/null || failed=1; fi
    if (( failed )); then exit 1; fi
  }
  trap cleanup_cell EXIT
  memory=3g cpu=${HYBRID_CPU:-3} pg_memory=900m pg_cpu=1.5 buffers=128MB
  extra=(-e HYBRID_CELL_TRIAL=)
  case ${HYBRID_CELLS:-} in
    1|2)
      memory=4g
      extra=(-e HYBRID_CELL_TRIAL=1)
      if [[ $HYBRID_CELLS == 2 || ${HYBRID_PACE:-} == solo ]]; then
        memory=2g cpu=2.5 pg_memory=450m pg_cpu=0.75 buffers=64MB
      fi
      if [[ $HYBRID_CELLS == 2 ]]; then
        extra+=(-e HYBRID_CELL="$1" -v "$tmp/sync:/sync")
      fi ;;
  esac
  if [[ ${HYBRID_PROFILE:-0} == 1 ]]; then
    profile=$(mktemp -d "$out/profile.XXXXXX")
    echo "PROFILE $profile"
    extra+=(-v "$profile:/profiles" -e HYBRID_PROFILE=1)
  fi
  if [[ ${HYBRID_BRIDGE:-0} == 1 ]]; then
    net=$(docker network create --internal "urdr-${tmp##*/}-${1:-solo}")
    outage=0
    if [[ ${HYBRID_OUTAGE:-0} == 1 && ${1:-} == 0 ]]; then
      outage=1
      extra+=(-e HYBRID_OUTAGE=1)
    fi
    if [[ ${HYBRID_QUORUM:-0} == 1 ]]; then
      source hybrid-quorum.sh
      cluster_dir=$(mktemp -d "$tmp/cluster.XXXXXX")
      start_quorum "$net" "$cluster_dir" "$HYBRID_CELLS"
      host=$(cat "$cluster_dir/cluster")
      extra+=(-e HYBRID_CLUSTER="$host")
    else
      fdb=$(docker run -e HYBRID_OUTAGE="$outage" --rm -d --network "$net" --pull=never --memory=1280m --cpus=1.05 \
        -v "$tmp:/out:ro" -w /tmp -e HYBRID_ROLES=1 -e FDB_WHOLE_KEY="${FDB_WHOLE_KEY:-0}" \
        urdr-fdb748 timeout 660 bash -ec '
          HYBRID_FDB_HOST=$(hostname -i); export HYBRID_FDB_HOST
          source /out/fdb.sh
          echo "$HYBRID_FDB_HOST $FDB_PID $TXN_PID" >/tmp/roles
          if [[ $HYBRID_OUTAGE == 1 ]]; then
            source /out/pause.sh
            until [[ -d /out/sync/freeze ]]; do sleep 0.05; done
            hold_pair "$FDB_PID" "$TXN_PID" >/tmp/outage
          fi
          wait -n')
      # Share only the PID namespace for per-process CPU and IO samples.
      # The client connects over the cell-private network.
      roles=$(docker exec "$fdb" bash -ec 'for i in {1..100}; do
        if [[ -s /tmp/roles ]]; then cat /tmp/roles; exit; fi
        sleep 0.1
      done; exit 1')
      read -r host storage txn <<<"$roles"
      [[ $host =~ ^[0-9.]+$ && $storage =~ ^[0-9]+$ && $txn =~ ^[0-9]+$ ]] || exit 1
      extra+=(--pid "container:$fdb" -e HYBRID_FDB_HOST="$host" -e FDB_PID="$storage" -e TXN_PID="$txn")
    fi
    memory=768m cpu=1.45
    if [[ ${HYBRID_REMOTE:-0} == 1 ]]; then
      domain="TestHybridBoundary/0-shop-${1:-0}"
      app=$(docker run -d --network "$net" --pull=never \
        --memory=320m --cpus=1.25 -v "$tmp:/out:ro" -w /tmp -e GOMAXPROCS=3 \
        -e HYBRID_DOMAIN="$domain" -e HYBRID_SOURCE="source-$domain" -e HYBRID_SHARDS=2 \
        -e HYBRID_FDB_HOST="$host" -e FDB_STAMPED=1 -e FDB_HYBRID=1 -e FDB_HEAD_PROBE=1 \
        -e FDB_RANGE_AUDIT=1 -e FDB_SMALL_HEAD=1 -e FDB_SHORT_KEYS=1 -e FDB_WIDE_PULL=1 \
        -e FDB_DECISION_INDEX=1 -e HYBRID_HINT=1 -e HYBRID_PACKET=1 -e HYBRID_LINES=1 \
        -e HYBRID_BINARY=1 -e HYBRID_ROTATE=1 urdr-fdb748 timeout 260 bash -ec '
          if [[ $HYBRID_FDB_HOST == trial:* ]]; then
            echo "$HYBRID_FDB_HOST" >/tmp/fdb.cluster
          else
            echo "trial:first@$HYBRID_FDB_HOST:4500" >/tmp/fdb.cluster
          fi
          HYBRID_LISTEN=$(hostname -i); export HYBRID_LISTEN
          exec /out/compare -test.run "^TestHybridAppChild$" -test.timeout=250s')
      service=$(docker exec "$app" hostname -i)
      [[ $service =~ ^[0-9.]+$ && $service != "$host" ]] || exit 1
      extra+=(-e HYBRID_SERVICE="$service")
      memory=448m cpu=0.85
    fi
  fi
pg=$(docker run --rm -d --network "$net" --pull=never --memory="$pg_memory" --cpus="$pg_cpu" \
  -e POSTGRES_HOST_AUTH_METHOD=trust postgres:19.0 -c listen_addresses=127.0.0.1 -c shared_buffers="$buffers")
docker run --rm --network "container:$pg" --pull=never --memory="$memory" --cpus="$cpu" "${extra[@]}" -e HYBRID_COMPACT_SQL="${HYBRID_COMPACT_SQL:-0}" -e HYBRID_SQL_STATS="${HYBRID_SQL_STATS:-0}" -e HYBRID_PACE="${HYBRID_PACE:-0}" -e HYBRID_MIXED_HEAD="${HYBRID_MIXED_HEAD:-0}" -e HYBRID_STRIPES="${HYBRID_STRIPES:-0}" -e HYBRID_HEAD_CACHE="${HYBRID_HEAD_CACHE:-0}" -e HYBRID_HINT="${HYBRID_HINT:-0}" -e HYBRID_WIDER="${HYBRID_WIDER:-0}" -e HYBRID_WORKING_SET="${HYBRID_WORKING_SET:-256}" -e HYBRID_COPY_WRITERS="${HYBRID_COPY_WRITERS:-}" -e HYBRID_MODEL="${HYBRID_MODEL:-}" -e HYBRID_MEMORY="${HYBRID_MEMORY:-0}" -e HYBRID_PRESSURE="${HYBRID_PRESSURE:-}" -e HYBRID_ADVANCE="${HYBRID_ADVANCE:-0}" -e HYBRID_DECISION_INDEX="${HYBRID_DECISION_INDEX:-0}" -e HYBRID_SHORT_KEYS="${HYBRID_SHORT_KEYS:-0}" -e HYBRID_OPAQUE="${HYBRID_OPAQUE:-0}" -e HYBRID_COMMAND_FIRST="${HYBRID_COMMAND_FIRST:-0}" -e HYBRID_ASSIGNED="${HYBRID_ASSIGNED:-0}" -e HYBRID_JOINED="${HYBRID_JOINED:-0}" -e HYBRID_INGRESS="${HYBRID_INGRESS:-0}" -e HYBRID_PACKET="${HYBRID_PACKET:-0}" -e HYBRID_VECTOR="${HYBRID_VECTOR:-0}" -e HYBRID_SMALL_HEAD="${HYBRID_SMALL_HEAD:-0}" -e FDB_WHOLE_KEY="${FDB_WHOLE_KEY:-0}" -e HYBRID_DURATION="${HYBRID_DURATION:-}" -e HYBRID_GATEWAYS="${HYBRID_GATEWAYS:-0}" -e HYBRID_ROLES="${HYBRID_ROLES:-0}" -e HYBRID_CPU="${HYBRID_CPU:-}" \
  -e HYBRID_TRANSPORT="${HYBRID_TRANSPORT:-}" -e HYBRID_LANES="${HYBRID_LANES:-0}" -e HYBRID_SWEEP="${HYBRID_SWEEP:-0}" -e ROLE=writer -e FDB_WRITER_POOL="${HYBRID_POOL:-0}" -e FDB_REUSE=1 \
  -e HYBRID_FOLD="${HYBRID_FOLD:-0}" -e HYBRID_LONG="${HYBRID_LONG:-0}" \
  -e HYBRID_PROPOSE="${HYBRID_PROPOSE:-0}" -e HYBRID_BULK="${HYBRID_BULK:-0}" \
  -e HYBRID_APP="${HYBRID_APP:-0}" -e HYBRID_RECENT="${HYBRID_RECENT:-0}" \
  -e SYSTEM_SQL=postgres -e PGHOST=127.0.0.1 -e PGUSER=postgres -e PGDATABASE=postgres \
  -v "$tmp:/out:ro" -w /tmp urdr-fdb748 timeout 600 bash -ec '
  if [[ -n ${HYBRID_CLUSTER:-} ]]; then
    echo "$HYBRID_CLUSTER" >/tmp/fdb.cluster
  elif [[ -n ${HYBRID_FDB_HOST:-} ]]; then
    echo "trial:first@$HYBRID_FDB_HOST:4500" >/tmp/fdb.cluster
  else
    source /out/fdb.sh
  fi
  test "$(getconf CLK_TCK)" = 100
  sleep 3
  if [[ -n ${HYBRID_CLUSTER:-} ]]; then
    fdbcli -C /tmp/fdb.cluster --timeout 20 --exec "configure new double ssd-rocksdb-v1 logs=3"
  else
    fdbcli -C /tmp/fdb.cluster --timeout 20 --exec "configure new single ssd-rocksdb-v1"
  fi
  /out/race -test.run "^Test(Hybrid.*|StampedPage)$" -test.v -test.timeout=60s
  pattern="^TestHybrid(Compare|Boundary)$"
  if [[ -n $HYBRID_CPU ]]; then pattern="^TestHybridBoundary$/^0$"; export GOMAXPROCS=3; fi
  if [[ -n $HYBRID_MODEL ]]; then export HYBRID_ROTATE=1; fi
  if [[ $HYBRID_MODEL == lines || $HYBRID_MODEL == binary ]]; then export HYBRID_LINES=1; fi
  if [[ $HYBRID_MODEL == binary ]]; then export HYBRID_BINARY=1; fi
  if [[ ${HYBRID_PROFILE:-0} == 1 ]]; then export HYBRID_PROFILE_DIR=/profiles; fi
  HYBRID_COMPARE=1 /out/compare -test.run "$pattern" -test.v -test.timeout=520s'
  if [[ -n $app ]]; then [[ $(docker wait "$app") == 0 ]] || exit 1; fi
  if [[ ${outage:-0} == 1 ]]; then docker exec "$fdb" cat /tmp/outage; fi
)

if [[ ${HYBRID_CELLS:-} == 2 ]]; then
  mkdir "$tmp/sync"
  run_cell 0 >"$tmp/left" 2>&1 & left=$!
  run_cell 1 >"$tmp/right" 2>&1 & right=$!
  result=0
  wait "$left" || result=1
  wait "$right" || result=1
  if [[ ${HYBRID_OUTAGE:-0} == 1 && $result == 0 ]]; then
    HYBRID_LOGS="$tmp" go test -v -count=1 _dense/hybrid_outage_test.go || result=1
  fi
  for log in left right; do
    echo "CELL $log"
    cat "$tmp/$log"
    rm "$tmp/$log"
  done
  exit "$result"
fi
run_cell
