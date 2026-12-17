#!/bin/bash
# Use only the installed toolchain, cached modules and local image.
set -euo pipefail
export GOPROXY=off GONOPROXY=none GOSUMDB=off GOTOOLCHAIN=local GOTELEMETRY=off
mkdir -p .local
out=.local
if [[ ${1:-} == --windows || ${1:-} == --gateway || ${1:-} == --control || ${1:-} == --reads || ${1:-} == --optimistic ]]; then
  out=$(mktemp -d .local/windows-XXXXXXXX)
  echo "Windows build directory: $out"
fi
cp ../../go.{mod,sum} "$out/"
go mod edit -modfile="$out/go.mod" \
  -require=github.com/apple/foundationdb/bindings/go@v0.0.0-20260924201714-3ce230b69616
if [[ ${1:-} == --gateway ]]; then
  mod=github.com/apple/foundationdb/bindings/go
  src="$mod@v0.0.0-20260924201714-3ce230b69616"
  test -f "$(go env GOPATH)/pkg/mod/$src/go.mod"
  go mod edit -modfile="$out/go.mod" -replace="$mod=/go/pkg/mod/$src"
else
  go mod download -modfile="$out/go.mod" github.com/apple/foundationdb/bindings/go
fi
bash overlay.sh "$out"
if [[ ${1:-} == --windows ]]; then
  python3 -B -c 'import sys, pathlib, app_windows; app_windows.instrument(pathlib.Path(sys.argv[1]))' "$out"
elif [[ ${1:-} == --gateway ]]; then
  python3 -B -c 'import sys, pathlib, gateway_arrivals; gateway_arrivals.instrument(pathlib.Path(sys.argv[1]))' "$out"
elif [[ ${1:-} == --optimistic ]]; then
  python3 -B -c 'import sys, pathlib, optimistic; optimistic.overlay(pathlib.Path(sys.argv[1]))' "$out"
elif [[ ${1:-} == --reads ]]; then
  python3 -B -c 'import sys, pathlib, read_pages; read_pages.overlay(pathlib.Path(sys.argv[1]))' "$out"
fi
docker run --pull=never --network none --rm \
  -v "$(cd ../.. && pwd):/repo:ro" -v "$PWD/$out:/out" \
  -v "$(go env GOPATH)/pkg/mod:/go/pkg/mod:ro" -w /repo \
  -e GOPROXY=off -e GOSUMDB=off -e GOTOOLCHAIN=local \
  -e GOMAXPROCS=4 -e GOCACHE=/out/cache urdr-fdb748 bash -ec '
go test -overlay=/out/overlay.json -modfile=/out/go.mod -c -o /out/check ./experiments/foundationdbcart/_trial
go build -overlay=/out/overlay.json -modfile=/out/go.mod -o /out/cart ./experiments/foundationdbcart/_trial'
