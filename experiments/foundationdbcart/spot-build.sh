#!/bin/bash
set -euo pipefail
mkdir -p .local/amd
bash overlay.sh .local/amd
cd .local/amd
for f in foundationdb-clients_7.4.8-1_amd64.deb fdbserver.x86_64; do
    test -f "$f" || curl -fLsS "https://github.com/apple/foundationdb/releases/download/7.4.8/$f" -o "$f"
done
shasum -a 256 -c <<'HASH'
ab61eba47af65c960ccf1aa0f317af1790bf1c601cbd3d6659237bdce8c69120  fdbserver.x86_64
4a97efef549c583c3938266cfa71a17199421be5747c2cf0a4cca65b8e64fb63  foundationdb-clients_7.4.8-1_amd64.deb
HASH
cp ../../../../go.{mod,sum} .
go mod edit -modfile=go.mod -require=github.com/apple/foundationdb/bindings/go@v0.0.0-20260924201714-3ce230b69616
go mod download github.com/apple/foundationdb/bindings/go
docker run --platform linux/amd64 --rm -v "$(cd ../../../.. && pwd):/repo:ro" -v "$PWD:/out" -v "$(go env GOPATH)/pkg/mod:/go/pkg/mod:ro" -v urdr-fdb-amd-build:/root/.cache/go-build -w /repo -e GOMAXPROCS=5 golang:1.27.5 bash -ec '
dpkg-deb -x /out/*.deb / && ldconfig
go test -trimpath -overlay=/out/overlay.json -modfile=/out/go.mod -run TestReplicaMode ./experiments/foundationdbcart/_trial
go build -overlay=/out/overlay.json -modfile=/out/go.mod -trimpath -o /out/cart ./experiments/foundationdbcart/_trial
ldd /out/cart'
