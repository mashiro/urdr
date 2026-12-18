#!/bin/bash
# Invoke under the shared lock with a cached Linux amd64 toolchain.
set -euo pipefail
: "${FDB_AMD:?cached 7.4.8 assets}"
case ${FDB_STREAM_KEYS:-0} in
  0) tags= ;;
  1) tags=streamkeys ;;
  *) echo 'FDB_STREAM_KEYS must be 0 or 1' >&2; exit 1 ;;
esac
cd "$(dirname "$0")/../.."
out=$PWD/bin/fleet-linux
mkdir -p "$out"
(cd "$FDB_AMD"; shasum -a 256 -c <<'HASH'
ab61eba47af65c960ccf1aa0f317af1790bf1c601cbd3d6659237bdce8c69120  fdbserver.x86_64
4a97efef549c583c3938266cfa71a17199421be5747c2cf0a4cca65b8e64fb63  foundationdb-clients_7.4.8-1_amd64.deb
HASH
)
cp go.{mod,sum} "$out/"
mod=github.com/apple/foundationdb/bindings/go
binding=$mod@v0.0.0-20260924201714-3ce230b69616
go mod edit -modfile="$out/go.mod" -require="$binding" -replace="$mod=/go/pkg/mod/$binding"
docker run --rm --platform linux/amd64 --network none --pull=never --memory=2g --cpus=2 \
  -v "$PWD:/repo:ro" -v "$out:/out" -v "$FDB_AMD:/assets:ro" \
  -v "$out/cache:/root/.cache/go-build" -v "$(go env GOMODCACHE):/go/pkg/mod:ro" -w /repo -e GOPROXY=off -e GOSUMDB=off \
  -e TAGS="$tags" -e GOWORK=off -e GOTOOLCHAIN=local -e GOMAXPROCS=2 -e GOTELEMETRY=off golang:1.27.5 bash -ec '
dpkg-deb -x /assets/foundationdb-clients_7.4.8-1_amd64.deb / && ldconfig
flags=(-trimpath -p=1 -modfile=/out/go.mod -mod=readonly)
pkg=./experiments/foundationdbcart/_dense
go build "${flags[@]}" -tags="$TAGS" -o /out/gateway "$pkg"
go test "${flags[@]}" -tags="densesystem${TAGS:+,$TAGS}" -c -o /out/systemtest "$pkg"
/out/systemtest -test.run "^Test(StreamKeys|AuditKey|CapacityK6Receipts|CapacityOwners|CapacityPlan|SustainTiming|MockAudit)$" -test.v
ldd /out/systemtest
'
