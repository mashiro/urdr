#!/bin/bash
set -eu
mkdir -p .local
bash overlay.sh .local
for f in foundationdb-clients_7.4.8-1_aarch64.deb fdbserver.aarch64; do
  test -f .local/$f || curl -fLsS https://github.com/apple/foundationdb/releases/download/7.4.8/$f -o .local/$f
done
shasum -a 256 -c artifacts.sha256
docker build -t urdr-fdb748 .
cp ../../go.{mod,sum} .local/
go mod edit -modfile=.local/go.mod -require=github.com/apple/foundationdb/bindings/go@v0.0.0-20260924201714-3ce230b69616
go mod download -modfile=.local/go.mod github.com/apple/foundationdb/bindings/go
docker run --rm -v "$(cd ../.. && pwd):/repo:ro" -v "$PWD/.local:/out" -v "$(go env GOPATH)/pkg/mod:/go/pkg/mod:ro" -v urdr-fdb-build:/root/.cache/go-build -w /repo -e GOMAXPROCS=3 urdr-fdb748 bash -ec '
go test -overlay=/out/overlay.json -modfile=/out/go.mod -c -o /out/check ./experiments/foundationdbcart/_trial
go build -overlay=/out/overlay.json -modfile=/out/go.mod -o /out/cart ./experiments/foundationdbcart/_trial'
