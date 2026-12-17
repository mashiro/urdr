# Sourced inside dense-profile.sh under the host lock.
pg=$(docker run -d --init --network none --pull=never --memory=512m --cpus=1 \
  -v "$socket:/var/run/postgresql" -e POSTGRES_HOST_AUTH_METHOD=trust postgres:19.0 sleep infinity)

start_servers(){
  docker exec -d "$pg" bash -ec 'exec docker-entrypoint.sh postgres >>/tmp/history.log 2>&1'
  docker exec -d "$id" bash -ec '
    echo dense:trial@127.0.0.1:4500 >/tmp/fdb.cluster
    echo $$ >/tmp/server.pid
    exec fdbserver -C /tmp/fdb.cluster -p 127.0.0.1:4500 -i 0000000000000001 -d /data -L /tmp -m 960MiB -M 128MB --cache-memory 128MiB'
  sleep 2
  for _ in {1..30}; do
    if docker exec "$pg" pg_isready -h 127.0.0.1 -U postgres >/dev/null; then break; fi
    sleep 1
  done
  docker exec "$pg" pg_isready -h 127.0.0.1 -U postgres
  docker exec "$id" fdbcli -C /tmp/fdb.cluster --timeout 20 --exec "$1"
}

stop_servers(){
  docker exec -u postgres "$pg" bash -ec 'pg_ctl -D "$PGDATA" -m fast -w stop'
  docker exec "$id" bash -ec '
    pid=$(cat /tmp/server.pid)
    kill -TERM "$pid"
    for i in {1..100}; do
      if ! kill -0 "$pid" 2>/dev/null; then exit 0; fi
      sleep .1
    done
    exit 1'
}

save(){
  docker exec "$pg" bash -ec 'cp -a "$PGDATA" "/var/lib/postgresql/$1"' _ "$1"
  docker exec "$id" cp -a /data "/$1"
}

restore(){
  docker exec "$pg" bash -ec 'rm -rf "$PGDATA"; cp -a "/var/lib/postgresql/$1" "$PGDATA"' _ "$1"
  docker exec "$id" bash -ec 'rm -rf /data; cp -a "/$1" /data' _ "$1"
}

trial(){
  local warm=
  if [[ ${HISTORY_MODE:-} == settled && $1 != seed ]]; then warm=50s; fi
  local enabled=${trace:-} replicas= lane= mode= width=
  if [[ ${SUBSCRIBER_PAIRS:-0} == 1 && $1 != seed ]]; then
    enabled=1
    replicas=$((1+trace))
    if [[ ${LANE_PAIRS:-0} == 1 ]]; then
      replicas=1
      lane=$trace
      echo "LANE_PROBE $lane"
    fi
    if [[ ${WAKE_PAIRS:-0} == 1 ]]; then
      replicas=1
      mode=$trace
      echo "WAKE_MODE $mode"
    fi
    if [[ ${PULL_PAIRS:-0} == 1 ]]; then
      replicas=1
      width=$((1+trace%2))
      if ((trace >= 2)); then mode=0; fi
      echo "PAIR_MODE $width"
    fi
    echo "REPLICAS $replicas"
  fi
  docker exec -e PAIR_MODE="$width" -e WAKE_MODE="$mode" -e LANE_PROBE="$lane" -e SUBSCRIBERS="$replicas" -e EVENT_TRACE="$enabled" -e DD_WARM_AT="$warm" -e PROFILE=history -e CASE="$1" "$id" /out/test -test.v -test.run='^TestHistory' -test.timeout=240s
}

history_run(){
  docker exec "$id" sha256sum /out/test
  docker exec "$id" getconf CLK_TCK
  start_servers "configure new single ssd"
  stop_servers
  save F
  start_servers "status minimal"
  if [[ ${HISTORY_STATUS_ONLY:-0} == 1 ]]; then
    docker exec "$id" fdbcli -C /tmp/fdb.cluster --timeout 20 --exec "status details"
    sleep 18
    docker exec "$id" fdbcli -C /tmp/fdb.cluster --timeout 20 --exec "status details"
    stop_servers
    return
  fi
  trial seed
  stop_servers
  save R
  if [[ ${HISTORY_MODE:-} == survey ]]; then
    source ./survey.sh
    survey
    return
  fi
  local order="F R R F R F F R" trace=
  if [[ ${EVENT_PAIRS:-0} == 1 ]]; then
    [[ $HISTORY_MODE == settled ]] || return 1
    order="F0 F1 R0 R1 R1 R0 F1 F0 R0 R1 F0 F1 F1 F0 R1 R0"
  fi
  if [[ ${WAKE_PAIRS:-0} == 1 ]]; then
    order="F0 F1 F2 F3 R3 R2 R1 R0 R0 R1 R2 R3 F3 F2 F1 F0"
  fi
  if [[ ${PULL_PAIRS:-0} == 1 ]]; then
    order="F0 F1 R3 R2 R0 R1 F3 F2 F2 F3 R1 R0 R2 R3 F1 F0"
  fi
  for pair in $order; do
    group=${pair:0:1}
    trace=${pair:1}
    echo "GROUP $group${trace:+ $trace}"
    restore "$group"
    start_servers "status minimal"
    if [[ ${HISTORY_MODE:-} != settled ]]; then sleep 5; fi
    trial "$group"
    stop_servers
  done
  echo COMPLETE
}
history_run >"$log.log" 2>&1 &
monitor $!
sample
