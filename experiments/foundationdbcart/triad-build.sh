#!/bin/bash
# Invoke under the shared lock with a cached Linux amd64 toolchain.
set -euo pipefail
: "${FDB_AMD:?cached 7.4.8 assets}"
out=$PWD/.local/triad
mkdir -p "$out"
(cd "$FDB_AMD"; shasum -a 256 -c <<'HASH'
ab61eba47af65c960ccf1aa0f317af1790bf1c601cbd3d6659237bdce8c69120  fdbserver.x86_64
4a97efef549c583c3938266cfa71a17199421be5747c2cf0a4cca65b8e64fb63  foundationdb-clients_7.4.8-1_amd64.deb
HASH
)
cp ../../go.{mod,sum} "$out/"
mod=github.com/apple/foundationdb/bindings/go
binding=$mod@v0.0.0-20260924201714-3ce230b69616
go mod edit -modfile="$out/go.mod" -require="$binding" -replace="$mod=/go/pkg/mod/$binding"
sed 's/"uniform", "shard", "hot", "batch"/"uniform", "shard"/' ../fdbpositions/_driver/fdb.go >"$out/driver.go"
grep -F 'range []string{"uniform", "shard"}' "$out/driver.go"
echo '{"Replace":{"/repo/experiments/fdbpositions/_trial/fdb.go":"/out/driver.go"}}' >"$out/overlay.json"
docker run --rm --platform linux/amd64 --network none --pull=never --memory=2g --cpus=2 \
  -v "$(cd ../.. && pwd):/repo:ro" -v "$out:/out" -v "$FDB_AMD:/assets:ro" \
  -v "$(go env GOMODCACHE):/go/pkg/mod:ro" -w /repo -e GOPROXY=off -e GOSUMDB=off \
  -e GOWORK=off -e GOTOOLCHAIN=local -e GOMAXPROCS=2 -e GOTELEMETRY=off golang:1.27.5 bash -ec '
dpkg-deb -x /assets/foundationdb-clients_7.4.8-1_amd64.deb / && ldconfig
flags=(-trimpath -p=1 -modfile=/out/go.mod -mod=readonly)
pkg=./experiments/foundationdbcart/_dense
go build "${flags[@]}" -overlay=/out/overlay.json -o /out/positions ./experiments/fdbpositions/_trial
go build "${flags[@]}" -o /out/gateway "$pkg"
go test "${flags[@]}" -tags=densesystem -c -o /out/systemtest "$pkg"
/out/systemtest -test.run "^Test(SystemPlan|SustainTiming|Supervisor|MockAudit|SustainGate|NoPostLossSuccess)$" -test.v
ldd /out/systemtest
'
