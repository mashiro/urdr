#!/bin/bash
# Invoke under the shared lock with a cached Linux amd64 toolchain.
set -euo pipefail
: "${FDB_AMD:?cached amd64 assets}"
cd "$(dirname "$0")/../.."
. ./tools/fleet/fdb-release.sh
out=$PWD/bin/fleet-linux
mkdir -p "$out"
(cd "$FDB_AMD"; shasum -a 256 -c <<HASH
$fdb_server_amd64  fdbserver.x86_64
$fdb_client_amd64  foundationdb-clients_${fdb_version}-1_amd64.deb
HASH
)
docker run --rm --platform linux/amd64 --network none --pull=never --memory=2g --cpus=2 \
  -v "$PWD:/repo:ro" -v "$out:/out" -v "$FDB_AMD:/assets:ro" \
  -v "$out/cache:/root/.cache/go-build" -v "$(go env GOMODCACHE):/go/pkg/mod:ro" -w /repo -e GOPROXY=off -e GOSUMDB=off \
  -e fdb_version="$fdb_version" -e GOWORK=off -e GOTOOLCHAIN=local -e GOMAXPROCS=2 -e GOTELEMETRY=off golang:1.27.5 bash -ec '
dpkg-deb -x /assets/foundationdb-clients_${fdb_version}-1_amd64.deb / && ldconfig
flags=(-trimpath -p=1 -tags=fdb -mod=readonly)
pkg=./tools/fleet/capacity
go build "${flags[@]}" -o /out/gateway "$pkg"
go test "${flags[@]}" -c -o /out/systemtest "$pkg"
/out/systemtest -test.run "^Test(CapacityK6Receipts|CapacityOwners|CapacityPlan)$" -test.v
ldd /out/systemtest
'
