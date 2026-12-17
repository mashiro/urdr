#!/bin/bash
# Run under the shared load lock after stamped.sh build.
set -euo pipefail
cd "$(dirname "$0")"
out=$PWD/.local/dense
test -x "$out/systemtest"
docker run --rm --network none --pull=never --memory=1500m --cpus=2 \
  -v "$out:/out:ro" -w /tmp -e GOMAXPROCS=2 -e FDB_READ_TRIAL=1 \
  urdr-fdb748 timeout 120 bash -ec '
    echo trial:reads@127.0.0.1:4500 >/tmp/fdb.cluster
    fdbserver -C /tmp/fdb.cluster -p 127.0.0.1:4500 -i 0000000000000001 \
      -d /tmp/data -L /tmp -m 1GiB -M 256MB --cache-memory 64MiB &
    sleep 3
    fdbcli -C /tmp/fdb.cluster --timeout 20 --exec "configure new single ssd"
    /out/systemtest -test.run "^TestIndexReads$" -test.v -test.timeout=100s'
