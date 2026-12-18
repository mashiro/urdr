# Dense FoundationDB Gateway (layout A)

This opt-in experiment implements all six existing
[ClusterService RPCs](../../proto/urdr/v1/cluster.proto) for one stream
type in one domain. It follows [the design](../../docs/FDB_DESIGN.md)
at 8b34b61. The application uses the normal `urdr.Connect` client.
PostgreSQL remains the built-in event store. The older cart experiment
and its private protocol remain available for their original tests.

See [DENSE_BATCH](DENSE_BATCH.md) for the opt-in per-shard write queue,
its admission limits and the comparison with direct commits.

See [STAMPED](STAMPED.md) for the separate commit-ordered layout and its
App comparison with the default shard writers.

## Offline reproduction

From this directory on a local Docker host, use cached arm64 images
`urdr-fdb748` (b2c50fa27daf) and `postgres:19.0` (4ea94de574c1),
Go 1.27.5 and the populated Go module cache including FDB binding
3ce230b69616. Allow at least 12 GiB free throughout and monitor host
memory pressure. No image pulls, dependency downloads or published ports
are required. Use a reserved test window.

```sh
bash dense.sh
```

The script reuses the trial's private modfile and local binding replacement
approach in `.local/dense`. The repository and module cache mount read-only.
It vets and builds the explicit underscore package without any client or
proto overlay. All containers use network none. A fresh single SSD FDB
7.4.8 runs on loopback in the test container (2 CPUs, 1536 MiB).
A PostgreSQL 19 container (1 CPU, 512 MiB) shares only its Unix socket
with that container. The script removes its containers and volumes.
Build outputs and Go cache remain in the ignored directory.

For a Gateway binary alone use `bash dense.sh build`. In an isolated
urdr-fdb748 environment with that output mounted at /out and a configured
test database at /tmp/fdb.cluster, run these in separate processes.

```sh
/out/gateway -domain shop -type cart -source shop-1 -listen 127.0.0.1:8401
/out/gateway -domain shop -type cart -source shop-1 -listen 127.0.0.1:8402
```

Point Apps at either URL, for example
`urdr.Connect("http://127.0.0.1:8401", nil)`. Use only trusted clients.
Readiness indicates startup completed. It does not probe ongoing FDB health.
A new domain enrolls on first open. Give each database a unique source
and keep it with backups. Never open writable clones of the same source.

## Persisted format and comparison controls

All keys use FDB tuple packing. Opening checks both
`("dense","layout",domain) -> (layout,type,source,shards)` and
`("dense","source",source) -> domain bytes` in a transaction. A different
type, source, shard count or domain for the same source fails. Width
defaults to 64 and is limited to 1–256. The layout binds the stream type,
so the remaining keys share prefix `("dense",domain,source)`. The default
remains layout 1. Its tuple suffixes are shown below.

| Tuple suffix | Value |
| --- | --- |
| `("head",id)` | Stream version, 8 bytes big endian |
| `("counter",j)` | Last allocated shard sequence, same encoding |
| `("history",id,v)` | Serialized ClusterRecord including original position |
| `("log",j,q)` | Same bytes as history |
| `("outcome",id,wireCommandID)` | Tuple of command name, SHA-256 of wire payload and serialized CommitDecisionResponse |
| `("lane",subscriber,j)` | JSON checkpoint, generation and optional active grant |

With the optional Go build tag `streamkeys`, layout 3 uses
`("stream",id,"head")`, `("stream",id,"history",v)` and
`("stream",id,"outcome",wireCommandID)`. This places a new stream’s head,
history and command outcomes next to each other to reduce page writes.
Long histories can still span pages and storage teams. A hot stream still
contends on its head. Delivery retains the independent ordered shard log.
The guarded ownership experiment keeps its own layout 2 and family ranges.
A layout mismatch fails the opening check. Use a fresh database for the
trial. Reusing old data would require an offline re-key and verification
of all three families before changing the layout marker.

Absent numbers start at zero. The first event has sequence 1.
`j = store.Shard({Type:type, ID:id}, shards)`. Positions use
`store.ScopePosition(source, store.EventKey{Shard:j, Seq:q}.String())`.
A successful append returns the final position. Empty successes and
rejections retain the checked version with an empty token. The App prefixes
explicit IDs with `app/` and sends the deterministic request hash excluding
the ID as payload. Keep route, command, request and ID stable on retry.
An automatically generated ID covers internal retries only.

CommitDecision issues ordinary Get futures for head, outcome and (only
for a nonempty append) counter in that order **before waiting**. It checks
the saved outcome before enforcing expected version. The same transaction
allocates one consecutive range, writes both record copies, head, counter
and outcome, and waits for commit. Empty and rejected decisions only write
the outcome. A changed name or fingerprint returns InvalidArgument. A stale
new decision returns Aborted. FDB can repeat the callback. Exhausted FDB
errors surface as Unavailable. Lookup or retry under the same identity,
since absence cannot rule out an in-flight write. History pins its upper
version on page one. The App reconstructs a replay at the saved version.
The standard client uses separate lookup and serial history RPCs. The
old combined lookup requires a private wire extension.

For comparison, use the same wire payload, command mix, transaction limits,
read order, retry budget and durability. IDs, names and cases are limited
to 512 bytes, payload to 64 KiB, command to 1 MiB and 256 events,
encoded record and outcome each to 64 KiB, versions and sequences to
signed 63-bit positive range. The FDB client sets a 5 s timeout and
20 retries. Context is checked between attempts. A canceled RPC can
still commit. History and Pull pages hold up to 32 records each.

## Delivery

A new name implicitly starts at zero. Names are permanent. A local
per-name cursor starts at a random shard and rotates past a successful
grant. Every Pull issues snapshot probes for all counters and lanes,
then reads the selected lane with conflict tracking and checks it again.
It reads a consecutive log prefix and matching history copies on that
read version. The transaction stores an opaque JSON grant with source,
subscriber, shard, generation, random nonce, previous checkpoint, inclusive
end and expiry. A second Gateway may ACK the entire exact grant. It must
match the stored bytes, generation and checkpoint and recheck the prefix.
ACK advances only to the stored end and clears the active grant. A lost
ACK reply can be resolved with Passed or another Pull. Passed validates
every canonical scoped token component against the actual log, history
and that subscriber's checkpoint. An empty dependency is handled by the
App before calling Passed.

The lease lasts 10 seconds. ACK closes 250 ms early and replacement opens
250 ms late, assuming synchronized Gateway clocks within that budget.
The check occurs inside each attempt and cannot bound commit wall time.
Expired work restarts from the checkpoint and may include newer events.
The App must commit idempotent effects before ACK. The test projection
uses additive units and a unique receipt per (projection, scoped position)
in the same SQL transaction. Duplicate receipts must match cart, version
and deterministic event bytes. Ordered effects would need additional
version guards. A successful wait means durable ACK, with no atomic
commit across SQL and FDB.

## Local observations and gates for B

The final local run passed go vet and all 14 top-level tests on disposable
databases. The existing Go store package tests also passed offline.
Use the same checks before scoring a sparse implementation, substituting
its documented order and membership rules for dense sequence arithmetic.

- TestApp launches two Gateway OS processes and uses generated AddItem
  commands, typed ObserveBatch handlers and Reactor.Await. A proxy returns
  Unavailable after the first durable write. Only one commit reaches that
  Gateway. Another Gateway replays the original token and state after a
  subsequent write. Version-zero empty success and rejection survive a
  later append. A changed request fails.
- A separate App process exits with code 42 after its SQL commit and
  before ACK. Its checkpoint stays behind. The healthy subscriber drains
  while the stopped one remains behind. A new App on the other endpoint
  consumes the expired grant. It sees one duplicate, the healthy one zero.
  Both end with four matching receipts and eight units. The audit compares
  every history position and payload, three heads and counters, four log
  and history rows each, six outcomes including the two without events,
  six exact checkpoints, no live grants and no remaining batches.
- TestRace and TestOrder use two in-process HTTP endpoints. Matching ID
  races produce one replay. Changed payloads and stale writers fail.
  Sixteen streams each append ten events concurrently across two shards.
  Each log drains as 1 through 80 in stream order. A two-component wait
  passes after both drain. TestAtomic checks a failed second event leaves
  no partial keys, plus fixed pages and stale empty and rejected decisions.
- TestCommitUnknown injects FDB error 1021 after a real successful commit.
  The binding runs the callback twice. The replay returns sequence 3 and
  the next writer receives 4. This exercises the retry path without a
  real network partition.
- Forced interleavings commit a competing write between the first read
  and commit. A selected-lane race and same-shard counter race each
  require two attempts. An ACK on an unselected lane originally required
  two attempts and now takes one with snapshot probes. Three subscribers
  each get one grant when two Gateways compete for each name. With only
  two busy shards out of 64, consecutive serial turns visit both.
- TestGrant rejects foreign, edited, expired, replaced and repeated grants
  plus malformed, unscoped, foreign and future positions. TestGap removes
  an interior log or history key after grant and requires DataLoss without
  advancement. TestMissingTail also deletes the counter after grant and
  checks both ACK and Pull fail closed. Any missing, extra or mismatched audit row fails the run.

## Limits

One FDB process, one Docker host and a small additive projection exercise
process recovery only. No throughput, latency, sustained fairness, HA,
movement, clock-skew tolerance or host-loss claim. The synthetic races
control transaction ordering and do not estimate a production retry rate.
One hot stream serializes at its head. Unrelated writers on its shard also
contend for the counter. Shards share FDB capacity and availability. A
stalled projection retains work and all history consumes shared space.
A Gateway can be added without remapping. Changing width needs a fenced
migration preserving original positions and outcome identities.

Only permanent, trusted subscriber names are supported. The local rotation
map grows with names. The default server has no authentication, authorization,
admission control, tail-only start, name reuse, renewal, failure policy, pause, skip,
deletion, repair, migration or general Store implementation. Do not mutate
keys out of band. Prefix checks detect holes on the requested range and
do not audit arbitrary corruption of older acknowledged data. The wire
has no claim, multi-stream or inline SQL operation. Neither the full
repository check (can install dependencies and start other services) nor
the historical load campaigns ran here.

## Local write cost of layout 3

The hypothesis was that the three randomly placed writes per new cart dirty
fewer pages if they share the same stream prefix. A write to the ordered
log and a counter update are still required. The number of logical records
and the transaction boundary are unchanged.

Compare the family-first implementation at c1f782e (A) and layout 3 (B)
on fresh databases in ABBA order. Use the cached arm64 images above,
three loopback addresses with separate transaction and storage processes,
`configure new double ssd logs=3`, two Gateways, the system proxy,
one writer and one subscriber. Give the FDB and application container
five CPUs and 3500 MiB, with two Go processors per process. Give PostgreSQL
19 a separate 1.5 CPUs and 900 MiB with fsync and synchronous commit on.
These processes share a single Docker host and disk.

Build A with `-tags=densesystem` for the system test. For B add
the `streamkeys` tag to both the system test and Gateway. Use TestSystemHosts for
schema and proxy, TestSystemRole for writer and subscriber, and
TestCapacityRun for seed and capacity. Seed 65,536 carts. Use the default
FDB shard sizes, a 256 MiB cache per server and 14 seconds of settling.
A local Go HTTP client followed the capacity receipt protocol with one
POST to `/add/{id}` per scheduled slot, three-second timeouts, the same
scattered cart IDs and no retries. Offer 256/s for 50 seconds including
10 seconds of warmup. Check every receipt, SQL total and final ACK.
Telemetry was off.

Sum the six FDB processes' Linux `/proc/PID/io` write_bytes deltas from
before the driver starts through ten seconds after the final audit.
Divide by all successful requests including warmup. Also compare writes
from the container's cgroup v2 io.stat wios delta over that interval.
Both include background work. PostgreSQL runs in another cgroup.
The local block counts cannot be converted directly to EBS IOPS.

| Order | New requests OK / offered | FDB KiB per OK | Container writes per OK | p95 / p99 (ms) |
| --- | ---: | ---: | ---: | ---: |
| A | 12,800 / 12,800 | 133.98 | 33.57 | 28.41 / 55.16 |
| B | 12,800 / 12,800 | 95.94 | 24.14 | 30.41 / 63.91 |
| B | 12,800 / 12,800 | 100.74 | 25.39 | 20.56 / 39.59 |
| A | 12,799 / 12,800 | 131.49 | 33.00 | 370.03 / 610.91 |

A repeat in BA order after the last A failed one request gave 12,800
successes per arm. B used 96.33 KiB and 24.22 writes per success, A used
136.51 KiB and 34.30 writes. Both audits matched 78,336 receipts and ACKs.
B p95/p99 was 58.47/138.44 ms versus 39.97/83.16 ms on A. A had ten slow
dispatches. The two pairs with equal success counts both exceeded the 15%
write reduction target, but p99 also regressed by over 15% in both pairs.
Keep layout 3 opt-in.

The first pair reduced FDB write bytes by 28.4%. Storage processes wrote
1,506 MB versus 988 MB and transaction processes wrote 250 MB versus
270 MB. The last A had a request error with no durable effect and 50
slow dispatches. Its pair missed the zero-error criterion and its 23.4%
difference is descriptive only. All four SQL and ACK audits reconciled.
The tests include background movement and cannot establish a latency win.

An earlier exploratory 768/s run with small shards and 14 seconds of
settling overloaded the local setup. A had 5,200 request errors during
measurement. B had 24,243 and failed to drain 6,045 outstanding ACKs.
Exclude both from write comparisons. The cause of that stall is unresolved.

A separate 512/s check used the Fleet shard knobs, 512 MiB caches and
70 seconds of settling in BA order. Neither arm showed in-flight data
movement in the three samples. B completed 25,600 requests at 70.93 KiB
per success, 17.78 container writes per success and 151.67 ms p99.
All 91,136 receipts including seed matched the ACK total. A completed
25,563 at 100.92 KiB, 25.27 writes and 1,457.19 ms p99. Of its 37 errors,
five committed and 32 had no durable effect. The SQL and ACK totals
matched at 91,104. These unequal results are descriptive only.

## Local gateway route comparison

BenchmarkGatewayRoute in the ownerfake suite sends generated AddItem
commands over loopback HTTP through the existing reverse proxy or directly
to two gateway handlers. Each operation resets the transaction double for
a fresh cart. Run from this directory with cached dependencies using
`bash owner-test.sh -bench '^BenchmarkGatewayRoute$' -benchtime=64x`.
Use the first suite for the unmodified command client. The later suites
exercise separate overlays. This benchmark includes the client and all
HTTP handlers in one process. It omits FDB storage, SQL and the load driver.

Two 64-operation samples per route on an Apple M3 with GOMAXPROCS=2,
before skipping empty history ranges, allocated 161,370–163,462 bytes
and 816–818 objects per command via the proxy, versus 42,444–42,459
bytes and 566 objects directly. The host was heavily contended. These
counts do not establish a CPU, throughput or tail-latency improvement.
The [current Fleet route](../../tools/fleet/CAPACITY_FLEET.md) assigns each write shard
to one Gateway. The direct comparison above rotated individual RPCs.

On an unguarded layout the gateway can answer a validated empty history
from the head alone. This skips one range call in the Go binding. It
does not eliminate the history RPC. For ACK, start the lane and snapshot
tail reads together, validate the grant before consuming the tail and
still verify both persisted copies of every event before advancing.

## Shard writer contention

Run `TestShardWriter` in the dense test binary against a fresh FDB
database. It forces two Gateways to read the same counter for distinct
carts and observes a retry. With write slots enabled, 22 concurrent
commands for that shard and their replays must leave a contiguous
prefix with no retry. Pull and ACK use different Gateways. After the
assigned Gateway stops, the other slot must still accept its own carts.

For an offline load comparison, use one FDB 7.4.8 process configured
with `new single ssd`, two Gateways and the Go HTTP generator described
above. Run the writer, subscriber, audit and FDB on one Docker host with
five CPUs and 3500 MiB shared between them and the generator. Give
PostgreSQL 19 another 1.5 CPUs and 900 MiB. Disable telemetry. Start each
run with 65,536 seeded carts, allow 40 seconds to settle, then offer 1,280
fresh carts/s for 10 seconds of warmup and 40 seconds of measurement.
Use both URLs in `SYSTEM_URL` in rank order. Compare direct RPC rotation
at `29aabad` with `-write-slot 0` and `-write-slot 1` on the respective
Gateways. Count all cluster transaction conflicts by subtracting the
cumulative FDB status counters at scheduled seconds 10 and 49.

HTTP/s counts commands scheduled during measurement that returned a
success token before the window ended, divided by 40 seconds. Successful
latencies include dispatch delay. ACK/s measures the change in the sum of
the 64 subscriber checkpoints between the first and last in-window
samples divided by their actual elapsed seconds. Catch-up from warmup
can push ACK/s above the offered rate.

| Run | Conflicts | HTTP/s | ACK/s | p95 ms | p99 ms | Peak unacked |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Rotation 1 | 8,989 | 1279.55 | 1291.22 | 46.09 | 276.81 | 1687 |
| Slots 1 | 0 | 1279.90 | 1281.22 | 23.63 | 42.81 | 938 |
| Slots 2 | 1 | 1279.95 | 1279.87 | 16.78 | 31.41 | 373 |
| Rotation 2 | 2,851 | 1279.95 | 1277.71 | 21.72 | 50.75 | 597 |

All four runs confirmed 129,536 receipts including the seed, matched
SQL totals and drained to zero outstanding ACKs. Rotation 2 had 17 slow
dispatches. Slots 1 preceded an internal refactor to pass queued jobs
directly into the transaction. The cluster metric cannot identify the
key behind the single conflict in Slots 2. The change reduced retries
at this fixed rate. These trials cannot establish maximum throughput,
a stable latency improvement factor or performance on replicated EBS.

## Lookup with the first history page

Use the same single-process FDB setup and workload as the shard writer
comparison. Keep the two write slots in all runs. Compare separate reads
at `9040974` with the combined page in reverse order on the second pair.
`TestCombinedRead` counts RPCs against a real Gateway. For fresh keyed
carts the client needs one lookup and one commit. A miss can return up
to 32 history records after the requested prefix. A saved result pins
reconstruction to its original version. A lost successful reply must
cause no second commit.

The FDB columns use cumulative cluster counters at seconds 10 and 49
divided by the nominal 39-second interval. They include the subscriber
and monitoring. Gateway CPU sums both processes over the sampled
interval in units of one CPU core.

| Run | HTTP/s | ACK/s | p95 ms | p99 ms | FDB starts/s | FDB reads/s | Gateway CPU |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Separate 1 | 1279.90 | 1273.95 | 37.38 | 310.16 | 4140 | 24073 | 0.97 |
| Combined 1 | 1279.93 | 1279.70 | 14.09 | 26.94 | 2911 | 28103 | 0.77 |
| Combined 2 | 1279.95 | 1278.37 | 15.47 | 30.50 | 2911 | 28140 | 0.77 |
| Separate 2 | 1279.95 | 1278.65 | 19.22 | 35.91 | 4220 | 27975 | 0.93 |

All runs confirmed 129,536 receipts including the seed, matched SQL
totals, drained the ACK backlog and had zero HTTP errors. Separate 1
had 269 slow dispatches and growing backlog. Avoid using its tail as
a representative baseline. In the reverse pair the combined path
started about one fewer FDB transaction per command with similar total
key reads. These fixed-rate runs do not establish saturation throughput
or replicated storage performance.
