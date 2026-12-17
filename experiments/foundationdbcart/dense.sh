#!/bin/bash
# Build the unmodified Connect protocol with the trial's cached FDB binding.
set -euo pipefail
cd "$(dirname "$0")"
export GOPROXY=off GONOPROXY=none GOSUMDB=off GOTOOLCHAIN=local GOTELEMETRY=off
check_space() {
  df -Pk . | awk 'NR == 2 {print "Available KiB:", $4; exit ($4 < 12582912)}'
  if command -v memory_pressure >/dev/null; then memory_pressure -Q; fi
}
check_space
out=$PWD/.local/dense
mkdir -p "$out"
mod=github.com/apple/foundationdb/bindings/go
version=v0.0.0-20260924201714-3ce230b69616
cache=$(go env GOPATH)/pkg/mod
test -f "$cache/$mod@$version/go.mod"
cp ../../go.{mod,sum} "$out/"
go mod edit -modfile="$out/go.mod" -require="$mod@$version" -replace="$mod=/go/pkg/mod/$mod@$version"
docker run --rm --pull=never --network none --memory=2g --cpus=3 \
  -v "$(cd ../.. && pwd):/repo:ro" -v "$out:/out" -v "$cache:/go/pkg/mod:ro" -w /repo \
  -e GOPROXY -e GONOPROXY -e GOSUMDB -e GOTOOLCHAIN -e GOTELEMETRY \
  -e GOMAXPROCS=3 -e GOCACHE=/out/cache urdr-fdb748 bash -ec '
  pkg=./experiments/foundationdbcart/_dense
  go vet -modfile=/out/go.mod "$pkg"
  go test -modfile=/out/go.mod -c -o /out/test "$pkg"
  go build -modfile=/out/go.mod -o /out/gateway "$pkg"'
if [[ ${1:-} == build ]]; then exit; fi
check_space
socket=$(docker volume create)
pg=
cleanup() {
  if [[ -n "$pg" ]]; then docker rm -fv "$pg" >/dev/null; fi
  docker volume rm "$socket" >/dev/null
}
trap cleanup EXIT
pg=$(docker run -d --network none --pull=never --memory=512m --cpus=1 \
  -v "$socket:/var/run/postgresql" -e POSTGRES_HOST_AUTH_METHOD=trust postgres:19.0)
for _ in {1..30}; do
  if docker exec "$pg" pg_isready -h 127.0.0.1 -U postgres >/dev/null; then break; fi
  sleep 1
done
docker exec "$pg" pg_isready -h 127.0.0.1 -U postgres
docker run --rm --pull=never --network none --init --memory=1536m --cpus=2 \
  -v "$socket:/var/run/postgresql" -v "$out:/out:ro" urdr-fdb748 bash -ec '
  cat /proc/pressure/memory
  echo dense:trial@127.0.0.1:4500 >/tmp/fdb.cluster
  fdbserver -C /tmp/fdb.cluster -p 127.0.0.1:4500 -i 0000000000000001 \
    -d /data -L /tmp -m 960MiB -M 128MB --cache-memory 128MiB &
  sleep 2
  fdbcli -C /tmp/fdb.cluster --timeout 15 --exec "configure new single ssd"
  /out/test -test.v -test.timeout=90s
  cat /proc/pressure/memory'
