# FoundationDB cart trial

For the continuous seven-host experiment see [EC2 Fleet and SSM](../../tools/fleet/CAPACITY_FLEET.md).

See the [experiment index](../README.md) for the public layout 17 client,
the separate two-shop trial and the scope of each result.

## Original overlay build

These historical instructions target urdr a235b9c (#219) with the trial
sources. The current module already includes the FoundationDB binding. [SCALING.md](SCALING.md) describes the
trial-only combined command lookup and the scaling controls. The builds
use `overlay.sh` to patch disposable copies of the client and protocol
with `command.patch`, regenerate the protobuf messages with Buf and
supply them via Go's build overlay. Use the build scripts for both
gateway and App. The underscore directory keeps the C dependency
out of ordinary Go builds. Build from this directory with Docker Desktop on
Apple Silicon, mise Go 1.27.5 and k6 2.4.0 on PATH. The build uses the root
module cache read-only in Docker and adds the pinned binding to a temporary
copy of the root modfile. On a new checkout populate the cache first.

```sh
(cd ../.. && go mod download)
export LOAD_LOCK=/absolute/shared/path/load.lock
python3 lock.py bash build.sh
python3 lock.py python3 run.py 3 test >raw/contract.log 2>&1
bash bench.sh 1-1 1-2 3-1 3-2 4-1 4-2
for case in await fault expand trace; do
  python3 lock.py python3 "$case.py" >"raw/$case.log" 2>&1
done
```

Use the same persistent lock file as other benchmarks. The host Python
parent holds flock during its subprocess including cleanup. Each invocation
creates a random network with allocated subnet, ephemeral loopback ports
and disposable named volumes. Only the optional trace case assumes an
existing local otelop receiver on 4318. All other runs disable the SDK.
Use a trusted development machine. The RPCs lack authentication and the
PostgreSQL password is a disposable test value.

## Scope and design

* The App uses urdr.Connect, generated LoadService bindings, the cart fold,
  decision and query handlers from tests/load/server.go, ObserveBatch and
  token waits. For CreateCart with an ID and no cart, the App supplies the
  first 128 bits of SHA-256(command ID) as hex before invoking the generated
  command. Remote commands with IDs require a routing key. The k6 script
  is unmodified. Its inputs follow VU, iteration and item index with no
  random draws. Wall-clock command ID suffixes vary between runs.
* ClusterService is implemented directly. A normal transaction reads both
  (stream, command ID) and stream head, including absent keys. It checks
  command name and payload digest on replay and compares expected version
  on new decisions. It writes head, history, outcome and a delivery index
  together. A rejection writes just the checked outcome. Conflict retries
  re-read both keys. Ambiguous responses can be recovered with the same
  ID and payload. Reads pin history to a through-version.
* A single accepted event per transaction lets the ten-byte Versionstamp
  uniquely order delivery without a contended sequence allocator.
  SetVersionstampedKey appends the feed entry. SetVersionstampedValue puts
  the identical stamp on history and outcome. The App sees an opaque scoped
  position with stamp as source and shard:stream-version as local part.
  Only the whole position is unique. The 64 shard labels do **not** imply
  64 independent contiguous logs. This differs from urdr's native
  per-shard sequence and stable database identity contracts.
* One trusted subscriber consumes up to 512 events at a time. SQL commits
  unique receipts (including creates), per-SKU increments derived only
  from fresh receipts, and a monotonic stamp plus count in one statement.
  FDB Ack follows that commit. A crash in between repeats delivery.
  Passed compares the opaque token with the FDB watermark, so a successful
  wait includes the SQL transaction as long as the projection has not
  subsequently been restored or lost. Restoring SQL independently requires
  rewinding the FDB watermark or rebuilding. There is no distributed commit.
* Only the cart workload is implemented. No multi-event commands, separate
  grant leases, untrusted grant validation, multiple subscribers, cell
  routing, cross-stream writes, full store.Store, retention, migration or
  general replay API. No handling for arbitrary message sizes or prolonged
  outages. One hot cart still serializes on its head. The increasing feed
  tail, one consumer, one App, one gateway and one SQL writer can all limit
  throughput. Adding a node does not partition these resources.
* Each fdbserver has its own zone and volume on the **same** Docker VM.
  The HA cases use double and three coordinators. One failed zone leaves
  two for replication and two coordinator votes. Triple needs three live
  zones to write, so three machines cannot continue after one failure in
  triple. Five machines and five coordinators can cover two losses with
  triple. See [FoundationDB configuration](https://apple.github.io/foundationdb/configuration.html).
  The SQL destination and application processes are outside this HA claim.
  No physical host, region or independent cell failure was simulated.

See [RESULTS.md](RESULTS.md) for the measurements and limitations.
The current expansion script includes a post-exclusion health check.
Its output is raw/expand-healthy.log. The earlier run stopped after
checking continued writes and is retained as raw/expand.log. Logs from
preflight failures have local home paths and trailing spaces removed.
