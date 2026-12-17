#!/bin/bash
# Invoke through lock.py from this directory.
set -euo pipefail
: "${LOAD_LOCK:?use lock.py}"
export GOPROXY=off GONOPROXY=none GOSUMDB=off GOTOOLCHAIN=local GOTELEMETRY=off
out=$PWD/.local/profile
mkdir -p "$out"
log=raw/profile-$1
set -C
exec 3>"$log.monitor"
space() {
  df -Pk . | awk 'NR==2 {print "hostKiB", $4; exit ($4<13631488)}' >&3 || return 1
  memory_pressure -Q | awk '/percentage/ {print $NF; exit ($NF+0<15)}' >&3
}
space
mod=github.com/apple/foundationdb/bindings/go
version=v0.0.0-20260924201714-3ce230b69616
cache=$(go env GOMODCACHE)
test -f "$cache/$mod@$version/go.mod"
cp ../../go.{mod,sum} "$out/"
go mod edit -modfile="$out/go.mod" -require="$mod@$version" -replace="$mod=/out/binding"
python3 - "$cache/$mod@$version" "$out" <<'PY'
from pathlib import Path
import shutil,sys,json
src,out=map(Path,sys.argv[1:])
dest=out/'binding'
if not dest.exists():
    shutil.copytree(src,dest)
db=Path('src/fdb/database.go')
s=(src/db).read_text()
hook='err = tr.Commit().Get()'
assert s.count(hook)==1
(dest/db).chmod(0o644)
(dest/db).write_text(s.replace(hook,hook+'\n if Profile != nil { Profile(ret,err) }')+'\nvar Profile func(interface{},error)\n')
delivery=Path('_dense/delivery.go')
s=delivery.read_text()
for needle,code in [('issue := func(first, limit int) {','if probe != nil { probe(name,first,(limit-first)*2) }'),('j := (start + i) % g.shards','if probe != nil { probe(name,0,0) }')]:
    assert s.count(needle)==1
    s=s.replace(needle,needle+'\n'+code)
(out/'delivery.go').write_text(s+'\nvar probe func(string,int,int)\n')
gateway=Path('_dense/gateway.go')
s=gateway.read_text()
for needle,extra in [
    ('type gateway struct {','traceAttempt func(string,*v.CommitDecisionResponse,int64)'),
    ('func(tx fdb.Transaction) (*v.CommitDecisionResponse, error) {','var began int64; if g.traceAttempt != nil { began=time.Now().UnixNano() }'),
    ('tx.Set(key, raw)','if g.traceAttempt != nil { g.traceAttempt(id,out,began) }')]:
    assert s.count(needle)==1
    s=s.replace(needle,needle+'\n'+extra+'\n')
(out/'gateway.go').write_text(s)
replace={'/repo/experiments/foundationdbcart/'+str(f):'/out/'+f.name for f in (delivery,gateway)}
(out/'overlay.json').write_text(json.dumps({'Replace':replace}))
PY
if [[ ${SUBSCRIBER_PAIRS:-0} == 1 ]]; then
  python3 -B subscriber_overlay.py "$out"
fi
socket=$(docker volume create)
pg=
id=
cleanup(){
  if [[ -n $id ]]; then docker rm -fv "$id" >/dev/null; fi
  if [[ -n $pg ]]; then docker rm -fv "$pg" >/dev/null; fi
  docker volume rm "$socket" >/dev/null
  echo "removed containers $id $pg and socket volume $socket"
}
trap cleanup EXIT
cpu=(--cpus=2)
if [[ ${2:-} == variance && ${SHORT_PERIOD:-0} == 1 ]]; then
  cpu=(--cpu-period=20000 --cpu-quota=40000)
fi
id=$(docker run -d --pull=never --network none --init --memory=2g "${cpu[@]}" \
  -v "$socket:/var/run/postgresql" -v "$(cd ../.. && pwd):/repo:ro" -v "$out:/out" -w /repo \
  -v "$cache:/go/pkg/mod:ro" -e GOPROXY -e GONOPROXY -e GOSUMDB -e GOTOOLCHAIN -e GOTELEMETRY \
  -e GOMAXPROCS=2 -e GOCACHE=/out/cache urdr-fdb748 sleep infinity)
sample(){
  date -u +%FT%TZ >&3
  space || return 1
  docker exec "$id" bash -ec '
    awk "/MemAvailable/ {print \$2; exit (\$2<1048576)}" /proc/meminfo
    awk "/full/ {print \$2; split(\$2,a,\"=\"); exit (a[2]+0>=5)}" /proc/pressure/memory
    df -Pk / | awk "NR==2 {print \$4; exit (\$4<13631488)}"
    cat /sys/fs/cgroup/memory.current
  ' >&3
  if [[ -n ${HISTORY_MODE:-} ]]; then
    docker exec "$id" cat /sys/fs/cgroup/cpu.stat /proc/pressure/{cpu,io,memory} >&3
  fi
  if [[ -n $pg ]]; then
    docker exec "$pg" cat /sys/fs/cgroup/memory.current /sys/fs/cgroup/cpu.stat >&3
  fi
}
monitor(){
  local pid=$1
  while kill -0 "$pid" 2>/dev/null; do
    sample
    sleep 3
  done
  wait "$pid"
}
sample
docker exec -e PROFILE="${2:-full}" "$id" bash -ec '
  pkg=./experiments/foundationdbcart/_dense
  go version
  if [[ $PROFILE == batch-race ]]; then
    go vet -modfile=/out/go.mod "$pkg"
    go test -race -modfile=/out/go.mod -c -o /out/test "$pkg"
    go build -modfile=/out/go.mod -o /out/gateway "$pkg"
    exit
  fi
  flags=()
  if [[ $PROFILE == subscriber-race ]]; then flags+=(-race); fi
  if [[ $PROFILE == adaptive-race ]]; then flags+=(-race); fi
  go test "${flags[@]}" -tags=denseprofile -overlay=/out/overlay.json -modfile=/out/go.mod -c -o /out/test "$pkg"
  go vet -tags=denseprofile -overlay=/out/overlay.json -modfile=/out/go.mod "$pkg"
  go build -tags=denseprofile -overlay=/out/overlay.json -modfile=/out/go.mod -o /out/gateway "$pkg"' &
monitor $!
if [[ ${2:-} == build ]]; then exit; fi
if [[ ${2:-} == history ]]; then
  source ./history.sh
  exit
fi
pg=$(docker run -d --network none --pull=never --memory=512m --cpus=1 -v "$socket:/var/run/postgresql" -e POSTGRES_HOST_AUTH_METHOD=trust postgres:19.0)
for _ in {1..30}; do
  if docker exec "$pg" pg_isready -h 127.0.0.1 -U postgres >/dev/null; then break; fi
  sleep 1
done
docker exec "$pg" pg_isready -h 127.0.0.1 -U postgres
docker exec -e PROFILE="${2:-full}" "$id" bash -ec '
  echo dense:trial@127.0.0.1:4500 >/tmp/fdb.cluster
  fdbserver -C /tmp/fdb.cluster -p 127.0.0.1:4500 -i 0000000000000001 -d /data -L /tmp -m 960MiB -M 128MB --cache-memory 128MiB &
  sleep 2
  fdbcli -C /tmp/fdb.cluster --timeout 15 --exec "configure new single ssd"
  if [[ $PROFILE == batch-race ]]; then
    /out/test -test.v -test.run="^TestBatch" -test.timeout=90s
    exit
  fi
  if [[ $PROFILE == subscriber-race ]]; then
    /out/test -test.v -test.run="^Test(App|Grant|Order|Race|ConcurrentGrants|SelectedLaneConflict|LaneConflicts|Subscriber.*)$" -test.timeout=100s
  elif [[ $PROFILE == variance ]]; then
    /out/test -test.v -test.run="^TestVariance" -test.timeout=600s
  elif [[ $PROFILE == adaptive-unit || $PROFILE == adaptive-race ]]; then
    /out/test -test.v -test.run="^TestAdaptive"
  elif [[ $PROFILE == adaptive* ]]; then
    /out/test -test.v -test.timeout=1800s
  else
    /out/test -test.v -test.timeout=480s
  fi' >"$log.log" 2>&1 &
monitor $!
sample
