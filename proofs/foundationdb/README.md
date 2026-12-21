# Two fixed cells

[Domain](Domain.tla) · [Cells](Cells.tla) · [Stamps](Stamps.tla) · [Results](../results.md) · [Model runner](../README.md)

The [public client](../../docs/FOUNDATIONDB.md) binds a set of stream
types and an initial shard count per domain. The [historical pair](../../docs/FDB_HISTORY.md)
motivated the local commit and replay tests. TestCellClient uses
ExecuteSpeculative. TestNative runs the [Fleet workload](../../tools/fleet/README.md#foundationdb-workload)
with an App, SQL receipts, a real subscriber, the warm-up gate and the
receipt audit on a new and a reused cluster.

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

The runner builds four test binaries offline, verifies that the gateway
and core have no pgx dependency and runs two single-process FDB databases
on loopback. The history replica and Fleet test driver use pgx. PostgreSQL is reached over
a private socket. Docker removes the services and socket volume on exit.
The native run is separate from the portable model runner.

## Run tests against a local cluster

`mise run test:cells foundationdb` needs none of this. To run the tests
with the host's Go, install the [client](../../docs/FOUNDATIONDB.md) and
start disposable 8.0.1 clusters.

- `go test ./run/... ./cluster` creates new domains. Set
  `URDR_TEST_FDB_CLUSTER_FILE` to any disposable cluster file.
- The tests in `store/foundationdb`, `internal/fdbcell` and the root
  package use fixed domains. They need two fresh databases at
  `/tmp/4500.cluster` and `/tmp/4501.cluster`, and
  `URDR_TEST_FDB_CLUSTER_FILE=/tmp/4500.cluster`.

The macOS client package has no server. Run the release's Linux
`fdbserver` in a container with the public address `127.0.0.1:<port>` and
`-l 0.0.0.0:<port>`, and publish it on the host's loopback at the same
port. Write the cluster file (`cell:c4500@127.0.0.1:4500`) and run
`configure new single ssd` with the Mac's `fdbcli`. `TestRecovery`,
`TestSourceScope` and `TestTypedPacket` in `internal/fdbcell` need
PostgreSQL on the Unix socket `/var/run/postgresql`, which macOS lacks.
Run them in the container.

## What corresponds to the code

| Safety check | Go path and witness |
| --- | --- |
| Cells.Bind and Pinned | Open atomically binds domain, layout 18, stream types, source and shard count to one database. TestCells rejects both directions of reassignment. |
| Decisions.Read, Commit and Resolve | TestCellClient runs the generated command with loadcart.State.Add and binary snapshots. executeRemote proposes a cached prefix once, refreshes on conflict, and recovers the original version and token after a dropped successful reply. TestCells races two writers at one expected version. TestConcurrentReplay sends eight identical commands and checks one fresh result, then reads across two sealed blocks. |
| Stamps.Read, Conflict and Commit | Client admits up to eight requests in 250 microseconds. commitPacket groups distinct streams within the byte and 256-event limits. commitStampedGroup reads heads with conflicts, checks the complete decision prefix and recalculates ordinals on retry. TestPacket checks a shared ten-byte stamp, final ordinals 1 and 4, independent fallback, replay and payload mismatch. |
| Stamps.Consume and Resume | stampedPage resumes after the full stamp and ordinal. Audit checks the directory and shard cut. TestRecovery verifies all 256 rows on redelivery, then version 257 through ACK and advance. |
| Cells.Persist, Recover and Ack, Grants.Fenced | CopyAndAdvance saves before ACK. history.Replica.Save retries duplicate COPY through byte-checked upserts. TestRecovery drops the ACK, opens a fresh gateway, advances the lease clock and checks stale grants, conflicting copies and Passed. TestSourceScope rejects a foreign grant and position with equal stream IDs and separate SQL source scopes. |

Domain models cart and task with a common ID and command ID on one,
two or three shards. The extracted Go tests compare route vectors,
packet admission and decision prefixes. The id fault shares an outcome,
resize changes the route after commit and cursor advances unrelated
shards. TestDomain exercises both handlers in one App on real storage.
TestTypedPacket checks mixed transaction ordinals, SQL copies and ACK
after reopening. TestShardBoundary exercises shards 0 and 255.

Cells bounds each database to two appends and one outstanding page.
Recovery abstracts loss of volatile state followed by lease expiry. The
model assumes distinct configured sources for active writers. Rebind
breaks Pinned in three states. Scope allows the first cell's receipt for
row one to advance the second cell with no local receipt. Both are
injected faults. A separate real boundary is reproducible in
TestIndependentBindings. Two independent databases accept the same
domain, source and first write if configured identically. There is no
global fence. The handoff model describes a different protocol. Live
migration would need an external freeze, verified copy and routing cutover.

Stamps-normal uses overlapping groups {1,2} and {2,3} on one shard with
zero to two events per decision. Stamps-single competes on one stream.
Blind omits a conflict retry, reset reuses an ordinal and stampOnly skips
a sibling. The portable stamps.sh extracts the current functions by name
and uses synthetic bytes and a two-field Versionstamp substitute. The
native tests exercise actual FDB transactions separately.

These are bounded safety checks. They do not demonstrate quorum recovery,
a process or host crash, failover, eventual progress, or sustained rates.
A hot stream still contends on its head. A failed cell has no automatic
replacement. New cells can take new domains. A shared SQL host can delay
copies for both cells. A successful Passed reflects an acknowledged
position. SQL and FDB commit separately. Redelivery is possible and callers must preserve the save-before-ACK
order. Neither the PostgreSQL cursor regression nor the cached conversion
regression is a finding on this cart path.

## Local checks on the integrated path

The original twelve native tests passed with Go race instrumentation before the Fleet placement check was added. TestTasks forces a stale head and a lost reply through the public task binding. TestAuditRenewal advances the clock past expiry before Pull and Passed. In a disposable
copy, bypassing the layout mismatch check made TestCells fail with
`source rebound`. Resetting the base and final ordinal per packet member
made TestPacket report 1 and 2 instead of 1 and 4 for a shared stamp.
These mutations were confined to the copy. The [portable results](../results.md)
record TLC state counts separately.
