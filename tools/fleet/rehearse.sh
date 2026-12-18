#!/bin/bash
# Rehearses the FoundationDB workload on one machine: every host's agent
# runs in one container on its own loopback address, with real fdbserver,
# PostgreSQL and workload processes. It checks how the agents start,
# reconfigure and stop the stages, never performance. Invoke under the
# shared lock with cached images and the arm64 FoundationDB assets.
set -euo pipefail
if [[ ${1:-} != inside ]]; then
    : "${OUT:?absolute scratch directory}" "${FDB_ARM:?absolute directory of cached arm64 assets}"
    cd "$(dirname "$0")/../.."
    # shellcheck source=tools/fleet/fdb-release.sh
    . ./tools/fleet/fdb-release.sh
    client=foundationdb-clients_${fdb_version}-1_aarch64.deb
    (cd "$FDB_ARM"; shasum -a 256 -c <<HASH
$fdb_server_arm64  fdbserver.aarch64
$fdb_client_arm64  $client
HASH
    )
    for name in node internal/stub; do
        GOOS=linux GOARCH=arm64 CGO_ENABLED=0 go build -trimpath -o "$OUT/$(basename "$name")" "./tools/fleet/$name"
    done
    # The Go binding links the C client.
    docker run --rm --platform linux/arm64 --network none --pull=never --cpus=2 --memory=3g \
        -v "$FDB_ARM:/assets:ro" -e client="$client" -v "$PWD:/repo:ro" -v "$OUT:/out" -v "$(go env GOMODCACHE):/go/pkg/mod:ro" \
        -w /repo -e GOPROXY=off -e GOSUMDB=off -e GOCACHE=/out/cache golang:1.27.5 sh -ec '
dpkg-deb -x "/assets/$client" / && ldconfig
go build -mod=readonly -tags=fdb -o /out/fdbload ./tools/fleet/fdbload'
    rm -rf "$OUT/evidence"
    mkdir "$OUT/evidence"
    docker run --rm --platform linux/arm64 --network none --pull=never --cpus=6 --memory=6g --user postgres \
        -v "$FDB_ARM:/assets:ro" -e client="$client" -v "$PWD/tools/fleet:/fleet:ro" -v "$OUT:/out" \
        postgres:19.0 bash /fleet/rehearse.sh inside
    FLEET_REHEARSAL=$OUT/evidence go test -count=1 -run '^TestRehearsal$' ./tools/fleet
    exit
fi

# Ranks in the order of rehearse.json: three log hosts, two storage
# hosts, two Apps, the driver and the SQL host with the receiver.
hosts=9 driver=7 receiver=8
root=/tmp/rehearsal
mkdir -p $root/bin $root/client
dpkg-deb -x "/assets/$client" $root/client
install /out/stub $root/bin/otelop
export LD_LIBRARY_PATH=$root/client/usr/lib PATH=$root/bin:$root/client/usr/bin:$PATH
stop=$(($(date +%s) + 2400))
ips=()
for ((i = 0; i < hosts; i++)); do ips+=("127.0.0.$((i + 1))"); done
for ((i = 0; i < hosts; i++)); do
    dir=$root/$i
    mkdir $dir
    install /out/node $dir/agent
    install /out/stub $dir/otelcol
    install /out/fdbload $dir/fdbload
    install /assets/fdbserver.aarch64 $dir/fdbserver
    cp /fleet/rehearse.json $dir/fdb.json
    echo rehearsal >$dir/password
    (cd $dir && PGDATA=$dir/pg PGHOST=/tmp PGUSER=postgres exec ./agent $i $stop "${ips[@]}" >agent.log 2>&1) &
done

# await DIR FILE SECONDS fails when the file does not appear in time or
# any host fails first.
await() {
    for ((t = 0; t < $3 * 5; t++)); do
        if [[ -e $1/$2 ]]; then return 0; fi
        if compgen -G "$root/*/failed" >/dev/null; then return 1; fi
        sleep .2
    done
    return 1
}
status=0
await $root/$driver complete 1500 || status=1
# The controller's order: what writes before what it writes to, and the
# receiver's host last.
for rank in $driver 5 6 0 1 2 3 4; do
    touch "$root/$rank/finish"
    await "$root/$rank" drained 60 || status=1
done
touch $root/$receiver/finish
await $root/$receiver drained 60 || status=1
touch $root/$receiver/seal
await $root/$receiver "done" 60 || status=1
cp $root/$receiver/otelop.duckdb /out/evidence/telemetry.json || status=1
wait || status=1
for ((i = 0; i < hosts; i++)); do
    (cd $root/$i && ./agent export) >/out/evidence/$i.gz || status=1
    if ((status != 0)); then
        mkdir -p /out/evidence/$i
        cp $root/$i/*.log $root/$i/driver /out/evidence/$i/ 2>/dev/null || true
    fi
done
test ! -e $root/$driver/failed || status=1
exit $status
