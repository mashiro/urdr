#!/bin/bash
# Run once after future-build.sh in a fresh private build directory.
set -euo pipefail
export GOPROXY=off GOSUMDB=off GOTOOLCHAIN=local GOTELEMETRY=off
cp _trial/local_test.go .local/
cp .local/binding/src/fdb/database.go .local/
patch -d .local -p0 <server.patch
cp .local/database.go .local/binding/src/fdb/
python3 - <<'PY'
import json
overlay = json.load(open(".local/overlay.json"))
overlay["Replace"]["/repo/experiments/foundationdbcart/_trial/local_test.go"] = "/out/local_test.go"
with open(".local/server.json", "w") as f:
    json.dump(overlay, f)
PY
docker run --pull=never --network none --rm \
  -v "$(cd ../.. && pwd):/repo:ro" -v "$PWD/.local:/out" \
  -v "$(go env GOPATH)/pkg/mod:/go/pkg/mod:ro" -w /repo \
  -e GOPROXY=off -e GOSUMDB=off -e GOTOOLCHAIN=local \
  -e GOMAXPROCS=4 -e GOCACHE=/out/cache urdr-fdb748 bash -ec '
gcc -O2 -Wall -Werror -fPIC -shared experiments/foundationdbcart/server_sync.c -ldl -o /out/sync.so
go test -tags=futureprobe -overlay=/out/server.json -modfile=/out/future.mod -c -o /out/server ./experiments/foundationdbcart/_trial'
