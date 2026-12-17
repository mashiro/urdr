#!/bin/bash
# Build an isolated variant of the App. Keep the normal binary and source intact.
set -euo pipefail
cd "$(dirname "$0")"
out="$PWD/.local/dense"
tmp=$(mktemp -d "$out/proposal.XXXXXXXX")
trap 'rm -rf "$tmp"' EXIT
cp ../../cluster_client.go "$tmp/cluster_client.go"
patch -s -F 0 "$tmp/cluster_client.go" <first-write.patch
echo '{"Replace":{"/repo/cluster_client.go":"/proposal/cluster_client.go"}}' >"$tmp/overlay.json"
docker run --rm --network none --pull=never --memory=2g --cpus=3 \
  -v "$(cd ../.. && pwd):/repo:ro" -v "$tmp:/proposal:ro" \
  -v "$out:/out" -v "$(go env GOMODCACHE):/go/pkg/mod:ro" \
  -w /repo/experiments/foundationdbcart -e GOPROXY=off -e GOSUMDB=off \
  -e GOCACHE=/out/cache -e GOTOOLCHAIN=local -e GOMAXPROCS=3 urdr-fdb748 bash -ec '
    flags=(-overlay=/proposal/overlay.json -modfile=/out/go.mod -mod=readonly -tags=densesystem,firstwrite)
    go test "${flags[@]}" -c -o /out/systemtest-first ./_dense
    go test -race "${flags[@]}" -c -o /out/first-race ./_dense'
docker run --rm --network none --pull=never --memory=2g --cpus=3 \
  -v "$out:/out:ro" -w /tmp urdr-fdb748 timeout 100 bash -ec '
    echo trial:first@127.0.0.1:4500 >/tmp/fdb.cluster
    fdbserver -C /tmp/fdb.cluster -p 127.0.0.1:4500 -i 0000000000000001 \
      -d /tmp/data -L /tmp -m 1GiB -M 256MB --cache-memory 128MiB &
    sleep 3
    fdbcli -C /tmp/fdb.cluster --timeout 20 --exec "configure new single ssd"
    /out/first-race -test.run "^Test(Stamped.*|CombinedRead)$" -test.v -test.timeout=80s'
