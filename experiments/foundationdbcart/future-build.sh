#!/bin/bash
# Run after local-build.sh. Do not touch the cached binding.
set -euo pipefail
export GOPROXY=off GONOPROXY=none GOSUMDB=off GOTOOLCHAIN=local GOTELEMETRY=off
mod=github.com/apple/foundationdb/bindings/go
src="$(go env GOPATH)/pkg/mod/$mod@v0.0.0-20260924201714-3ce230b69616"
mkdir -p .local/binding
cp -R "$src/src" "$src/go.mod" .local/binding/
chmod -R u+w .local/binding
patch -d .local/binding/src/fdb -p0 <future.patch
cp .local/go.mod .local/future.mod
cp .local/go.sum .local/future.sum
go mod edit -modfile=.local/future.mod -replace="$mod=/out/binding"
docker run --pull=never --network none --rm \
  -v "$(cd ../.. && pwd):/repo:ro" -v "$PWD/.local:/out" \
  -v "$(go env GOPATH)/pkg/mod:/go/pkg/mod:ro" -w /repo \
  -e GOPROXY=off -e GOSUMDB=off -e GOTOOLCHAIN=local \
  -e GOMAXPROCS=4 -e GOCACHE=/out/cache urdr-fdb748 bash -ec '
go test -overlay=/out/overlay.json -modfile=/out/go.mod -c -o /out/original ./experiments/foundationdbcart/_trial
go test -tags=futureprobe -overlay=/out/overlay.json -modfile=/out/future.mod -c -o /out/probed ./experiments/foundationdbcart/_trial'
