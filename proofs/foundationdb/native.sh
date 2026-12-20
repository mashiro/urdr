#!/bin/sh
set -eu
cd "$(dirname "$0")/../.."
: "${OUT:?absolute scratch directory}"
. ./tools/fleet/fdb-release.sh
: "${FDB_ARM:?absolute directory of cached arm64 assets}"
client=foundationdb-clients_${fdb_version}-1_aarch64.deb
(cd "$FDB_ARM"; shasum -a 256 -c <<HASH
$fdb_server_arm64  fdbserver.aarch64
$fdb_client_arm64  $client
HASH
)
sock=$(docker volume create)
pg=
cleanup() {
  if [ -n "$pg" ]; then docker rm -f "$pg" >/dev/null; fi
  docker volume rm "$sock" >/dev/null
}
trap cleanup EXIT
pg=$(docker run -d --pull=never --network none -e POSTGRES_HOST_AUTH_METHOD=trust -v "$sock:/var/run/postgresql" postgres:19.0)
docker run --rm --platform linux/arm64 -v "$FDB_ARM:/assets:ro" -e client="$client" --network none --pull=never --cpus=2 --memory=3g \
 -v "$sock:/var/run/postgresql" -v "$PWD:/repo:ro" -v "$OUT:/out" -v "$(go env GOMODCACHE):/go/pkg/mod:ro" \
 -w /repo -e GOFLAGS="${GOFLAGS:-}" -e GOPROXY=off -e GOSUMDB=off -e GOCACHE=/out/cache -e GOMAXPROCS=2 golang:1.27.5 sh -ec '
dpkg-deb -x "/assets/$client" /
ldconfig
install /assets/fdbserver.aarch64 /usr/bin/fdbserver
fdbserver --version
fdbcli --version
go list -mod=readonly -deps . ./store/postgres >/out/default-deps
if grep -F github.com/apple/foundationdb /out/default-deps; then exit 1; fi
go list -mod=readonly -tags=fdb -deps . ./internal/fdbcell ./store/foundationdb >/out/deps
if grep -F github.com/jackc/pgx /out/deps; then exit 1; fi
go test -mod=readonly -tags=fdb -c -o /out/cell.test ./internal/fdbcell
go test -mod=readonly -tags=fdb -c -o /out/client.test .
go test -mod=readonly -tags=fdb -c -o /out/embedded.test ./tests
go test -mod=readonly -tags=fdb -c -o /out/tasks.test ./store/foundationdb
go test -mod=readonly -tags=fdb -c -o /out/fdbload.test ./tools/fleet/fdbload
for port in 4500 4501; do
  echo cell:c$port@127.0.0.1:$port >/tmp/$port.cluster
  fdbserver -C /tmp/$port.cluster -p 127.0.0.1:$port -d /tmp/data$port -L /tmp -m 1GiB -M 128MB --cache-memory 64MiB &
  fdbcli -C /tmp/$port.cluster --timeout 20 --exec "configure new single ssd"
done
cp /tmp/4500.cluster /tmp/fdb.cluster
ROLE=native PGHOST=/var/run/postgresql PGUSER=postgres PGDATABASE=postgres /out/fdbload.test -test.v -test.timeout=110s
/out/embedded.test -test.v -test.run "^TestEmbeddedFDB$" -test.timeout=90s
/out/tasks.test -test.v -test.timeout=60s
/out/cell.test -test.v -test.timeout=60s
/out/client.test -test.v -test.run "^TestCellClient$" -test.timeout=60s'
