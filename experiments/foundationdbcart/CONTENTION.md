# Append and grant interference

## Pre-run plan

Pause a stamped Pull after it reads the last committed event and before
its grant commits. Append another event to the same shard via a second
Gateway. Require the original grant to succeed in one attempt and the
next Pull to return the later event. A mutation inside the selected
interval must still invalidate the grant.

Use the [local controls](LOCAL_LIMITS.md) with two workers, eight-shard
prefetch, pipelined receipts and the default writer connection pool.
Compare the old and new paths in A B B A order at 1,280/s on fresh
databases. Measure total FDB conflicts per 1,000 successful requests,
HTTP throughput and tails, ACK/s, peak unacknowledged events and drain.
Require no missed arrivals or audit errors. A repeatable reduction
requires fewer conflicts in both pairs. Claim a latency win only if
p95 improves and p99 regresses by at most 10% in both pairs. Do not
infer a saturation threshold from a fixed offer.

## Mechanism selected before treatment

The append interleaving already succeeds in one attempt. Preserve the
normal range read and all existing conflict checks. A second interleaving
puts two Pulls on the same available lane. The loser retries because the
first grant changes that lane. Test one in-flight Pull RPC at a time
for the single subscriber using the two-Gateway HTTP client. Allow
callbacks, ACKs and writes to overlap. Keep independent clients and
Gateway arbitration unchanged. This cannot exclude other processes.

The first baseline was launched with existing settings. Compare against
two gated arms and the repeated baseline. All use the same local
configuration and sampler. FDB status counts conflicts across all
clients and refreshes asynchronously. They do not identify a specific
transaction or prove write starvation.

## Startup and safeguards

During the initial trial, the first subscriber made no progress even
though both Gateway readiness endpoints eventually returned 200. A
replacement subscriber with the same name drained the entire backlog
and the 129,536 receipts passed the audit. The original peer transport
permanently excluded an endpoint after a transport error. The exact
initial failure was not logged. A regression test reproduces loss of
both peers and recovery. Failed endpoints now become eligible on a
future call after one second. The transport never resends the failed
request itself. Both arms include this change.

Exclude the recovered pilot. The next launch hit the VM memory pressure
guard before the offer. Separate compilation from measurement, pin all
three executables by hash and keep the runtime memory stop throughout.

## Reproduction

Use the cached images and shared lock in [the local setup](LOCAL_LIMITS.md).
From this directory, hold the lock through the last container teardown.
Use a fresh directory for output. The built mode runs the existing
executables, so rebuild before starting a comparison.

```bash
set -eu
bash stamped.sh build
shasum -a 256 .local/dense/{gateway,systemtest,offer} > binaries.sha256
python3 -B -c 'import rotation; rotation.watch()'
export FDB_SAMPLE=1 RATE=1280 FDB_PULL_WINDOW=1 FDB_SQL_SET=1
export FDB_SUBSCRIBER_WORKERS=2 FDB_WRITER_POOL=0 FDB_DEFER=0
for arm in freeA gateA gateB freeB; do
  shasum -a 256 -c binaries.sha256
  export FDB_PULL_GATE=0
  if [[ $arm == gate* ]]; then export FDB_PULL_GATE=1; fi
  bash stamped.sh stamped-built >"$arm.log" 2>&1
  grep -q '^PROJECTION [0-9]* 64000 ' "$arm.log"
done
```

## Follow-up fixed after the first gated trial

The first gated run had 381 measured HTTP errors, all with durable
effects, and 4,766 late dispatches. Reject that comparison even though
its conflict count fell. Network namespace opens/request increased
from 0.26 to 1.34. Finish the reverse pair. For a second block enable
the existing writer pool in *both* arms. Use the same 1,280/s schedule
and acceptance rules. Require fewer opens than the original runs
before crediting the pool. Keep both blocks, including failed trials.

Use the same loop with `FDB_WRITER_POOL=1` and arm names freeP, gateP,
gateQ and freeQ for the second block. Run names starting with gate
serialize Pull through response headers. The slot is per subscriber
client across both Gateway addresses. Failure, cancellation and normal
completion release it. A delayed Pull can hold up the next one.
Other clients still rely on the database grant. An outstanding handler
can outlive the grant, so receipts remain required.

## Results

Recorded samples (`raw/contention-local.jsonl`) use the window, CPU,
memory and audit conventions in [Local limits](LOCAL_LIMITS.md).
Conflicts are FDB counter differences at nominal 10 and 49 seconds.
HTTP p95 and p99 use milliseconds from scheduled arrival. Slow counts
dispatch over 50 ms in the measured cohort. Opens are private network
namespace TCP active opens per offered request. CPU is average cores
inside the shared load container. PSI is peak sampled full memory
pressure avg10 in percent.

| Run | Conflicts | HTTP/s | ACK/s | p95 | p99 | Errors | Slow | Peak unacked | Opens | CPU | PSI |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| freeA | 386 | 1279.925 | 1279.59 | 16.468 | 32.125 | 0 | 0 | 432 | 0.261 | 1.795 | 0 |
| gateA | 4 | 1270.425 | 1256.314 | 2027.437 | 2923.968 | 381 | 4766 | 17954 | 1.338 | 2.783 | 0.67 |
| gateB | 0 | 1279.95 | 1278.023 | 21.093 | 44.812 | 0 | 0 | 430 | 0.328 | 1.955 | 0.38 |
| freeB | 252 | 1279.875 | 1282.487 | 27.718 | 57.093 | 0 | 0 | 570 | 0.367 | 2.146 | 0.18 |
| freeP | 341 | 1279.825 | 1283.78 | 38 | 74.156 | 0 | 3 | 909 | 0.003 | 2.37 | 0.62 |
| gateP | 3 | 1279.925 | 1277.806 | 28.968 | 58.125 | 0 | 0 | 597 | 0.004 | 2.106 | 0.27 |
| gateQ | 3 | 1279.85 | 1279.795 | 42.625 | 75.781 | 0 | 0 | 856 | 0.005 | 2.397 | 0.3 |
| freeQ | 204 | 1279.775 | 1283.03 | 36.281 | 61.968 | 0 | 0 | 904 | 0.003 | 2.278 | 0.36 |

Both pooled pairs reduced conflicts, from 341 to 3 and 204 to 3.
Together that is 545 to 6 (98.9% fewer). For 102,400 successful
measured requests per treatment the approximate rates are 5.32 and
0.059 conflicts per thousand, respectively. The FDB sample interval
is slightly shorter than the HTTP measurement. Peak unacknowledged
counts fell in both pairs. CPU and latency varied with order.
Pooled p95 fell 23.8% in the first pair and rose 17.5% in the second.
Reject a general latency win. The fixed arrival rate does not measure
maximum capacity. Across all four pooled trials the generator observed
no HTTP errors and every audit passed. Active opens fell below 0.006
per request in all pooled runs. This comparison across consecutive
blocks is descriptive because time and pool setting are confounded.

The unpooled gateA trial also had 948 slow dispatches in warmup. Its
381 HTTP errors remained unconfirmed by the caller. All were found
in durable storage and in SQL. The other seven trials had no HTTP
errors. Each trial finished with 129,536 receipts, 259,072 units and
matching ACKs, including the seed. No audit found missing or invalid
events. An HTTP error still counts as failure even if the effect exists.

Keep the gate opt-in. It addresses competition between workers in
one subscriber client. It does not isolate FDB CPU, storage or network
capacity. The append interleaving disproves a mandatory conflict for
that particular write and Pull overlap. It does not rule out contention
under other interleavings. No multi-host throughput result follows.

## Regression checks

Run the densesystem test binary with the race detector and a fresh
local FDB. TestStampedAppendDuringPull, TestStampedPageMutationDuringPull
and TestStampedSelectedLaneConflict cover append, deletion and a
competing grant. TestPullGate covers cancellation and ACK bypass.
TestGatewayPeers and TestGatewayPeersRecover cover failover, request
integrity and recovery after every endpoint failed.

The [follow-up capacity sweep](SATURATION.md) keeps the gate enabled
and tests a separate change to the first write of a cart.
