# Embedded FoundationDB checks

TestTasks runs generated starter commands on independent Apps, forces
a conflicting rename, reopens the store, resends the request and checks
observer positions. TestNative exercises the [Fleet workload](../../tools/fleet/README.md#foundationdb-workload)
over HTTP with a separate PostgreSQL receipt database and repeated stages.

## Run against native storage

Cache Linux arm64 images `golang:1.27.5` and `postgres:19.0` and the
modules in go.sum. Set LOAD_LOCK to the existing shared host lock.
Set FDB_ARM to the absolute directory containing
`foundationdb-clients_8.0.1-1_aarch64.deb` and `fdbserver.aarch64`
from [8.0.1](https://github.com/apple/foundationdb/releases/tag/8.0.1).
The runner checks both SHA-256 digests against the
[shared release pins](../../tools/fleet/fdb-release.sh) and installs
the client, headers, CLI and server inside the disposable container.

    export OUT=$(mktemp -d)
    go run ./tools/fleet/lock sh proofs/foundationdb/native.sh

To run all native tests with the race detector and standard pointer checks, use

    go run ./tools/fleet/lock env GOFLAGS=-race sh proofs/foundationdb/native.sh

The runner builds three test binaries offline. It checks that the core
and adapter have no pgx dependency, then runs one disposable FoundationDB
server on loopback. Only the workload needs PostgreSQL over a private
socket. The shared App scenarios and Store contract run on fresh domains.
Reservation tests seed layout 17 tuples directly and race incompatible
shard counts. Docker removes the services and socket volume on exit.

## Historical models

[Domain](Domain.tla), [Cells](Cells.tla) and [Stamps](Stamps.tla) remain
bounded checks of earlier designs. The [model runner](../README.md)
includes their positive cases and fault controls. They do not verify
store-v1, which uses dense counters and store-wide command IDs. The old
stamp extraction checks and gateway are available at `e820e48`.
