# Online addition on one Docker VM

Both fourth processes took live roles. Neither stored data or served
storage queries during observation. All four durable audits passed,
including one run with missed arrivals and another with a gateway
undercount. This trial establishes no independent-host speedup.

## Predictions recorded before the load

[expand.py](expand.py) pauses arrivals and later excludes a server.
[Spot](SPOT_RESULTS.md) saw automatic movement with over a million
events and simultaneous role changes. This small trial should recruit
storage but may have too few partitions to move useful data. Predict
no confirmed redistribution within 40 seconds of starting db4. Reject
that prediction per run if the distributor reports movement and db4
gains stored bytes and serves reads. Require three consecutive healthy
samples with unchanged roles, full replication and empty queues after
movement to call placement provisionally settled. Recruitment alone,
or counters reset during recovery, cannot establish a transfer.

Use the [shared two-slot gateway](GATEWAY_PROCS.md) below its previous
200/s test point. Expect all 150 starts/s and serial checks, p99 schedule
lag at most 20 ms and no lost effects. Reject on any miss, failed check,
threshold breach, replay mismatch or [split audit](AUDIT_SCALE.md)
discrepancy. Expect transient disruption from role changes. Call an
AddItem p99 penalty repeatable only if middle/pre growth exceeds the
paired control's growth by at least 20% in both orders.

A 55 s control pilot first reported healthy distribution at 32.17 s.
I moved the planned intervention from 15 to 40 s for all four measured
runs so initial distributor startup could finish under real traffic.

## Local reproduction

Run from `experiments/foundationdbcart` at d7345d8 plus this experiment
on a local Unix-socket Docker Desktop engine. The VM had 8 CPUs and
8,319,705,088 bytes of RAM. Cached arm64 image IDs began with
`b2c50fa27daf` (urdr-fdb748), `4ea94de574c1` (postgres:19.0) and
`d41bb79cd8de` (grafana/k6:2.4.0). Require installed Python 3.15,
Go 1.27.5, buf 1.76.0, the cached Go modules including the pinned FDB
binding and those existing images. Stop if anything is absent. Use a
fresh worktree and at least 16 GiB free for build and trial headroom.

```sh
python3 -B -m unittest online_test
python3 -B online_report.py raw/online   # replay the retained measurements
BUF_DISABLE_VERSION_CHECK=1 bash local-build.sh --gateway
# Set build to the unique directory printed by the build.
build=$(echo .local/windows-*)
out=$(mktemp -d .local/online-XXXXXXXX)
for arm in control1 join1 join2 control2; do
  python3 -B -u online.py "$build" "${arm%?}" >"$out/$arm.log" 2>&1 || {
    rc=$?
    test "$rc" = 99 || grep -q '^ValueError: event count mismatch' "$out/$arm.log" || break
  }
done
python3 -B online_report.py "$out"
```

The offline build uses Docker network none. Each run uses a fresh
internal bridge, no port publishing, no pulls and no telemetry.
`local_commit` installs the internal-network wrapper on `run.docker`.
The runner removes the disposable cluster, SQL volumes and network in
a finally block. Check free space, VM MemAvailable and memory PSI every
few seconds. The existing guard stops below 12 GiB free, below 512 MiB
available or at 10% memory full avg10. The build output is private to
the worktree. Retain logs before removing that output.

Each FDB process has a 2 CPU quota, 1 GiB limit, 128 MiB cache, its own
machine ID and data volume. The three original coordinators stay on
.3/.4/.5, with db4 on .16. All addresses are on the same VM and disk.
FDB double, SSD-2 data and logs, PostgreSQL fsync and synchronous_commit
on. Two API processes share one gateway (2 CPU, GOMAXPROCS=2) and one
subscriber projects to SQL. No App or gateway restart, manual moves,
exclusions, injected faults, bulk fill or post-load wait for balancing.

## Reading the measurements

One k6 scenario runs 80 s at 150 iterations/s with 64 preallocated VUs,
command IDs and the original serial cart.js function. Every VU creates
a cart as needed, adds one item, then checks both reads, switching carts
after ten adds. A 25 ms allowance permits the last tick. Extra ticks
return without touching the cart. Phase tags use scheduled slot numbers.
The middle period begins with the db4 start request or equivalent control
time. Late means elapsed time only. The arrival counter and threshold
on dropped iterations check for missing work. Successful AddItem checks
divided by scheduled seconds count any completions during graceful stop.

The SQL lag is RecordedMicros (inside the write callback) to SQL receipt
insertion, including commit and delivery time up to that statement.
Order receipts by decoded FDB stamp and cut at cumulative AddItem counts
6,000 and 9,750, excluding the replay cart. This approximates the slot
windows since concurrent writes can finish out of order and creates at
a boundary can fall in the previous window. Gateway retries count repeated
FDB transaction callbacks. Conflicts count version mismatches. SQL and
gateway snapshots are sequential, so their difference is not an atomic
backlog. Storage arrays in the logs contain stored bytes, cumulative
queries, mutation bytes and role ID. All sizes and rates are sampled.

## Results

Retained samples and summaries (`raw/online/`) are in execution order
control1, join1, join2, control2. The first pair rejected the arrival
prediction. Do not use it to estimate a latency penalty. At about 59 s
in join1 the executor ran out of VUs. There were 30 dropped ticks,
including the effect of the allowance, and 26 fewer starts than planned.
The warning occurred during the middle window. Since iterationInTest
counts starts, the deficit appears at the end of the slot series and
the lag relative to the original schedule persists. The final slots
therefore do not measure 200 ms of timer jitter. Peak sampled interval
CPU some PSI reached 38.36% between 57.89 and 60.59 s. The original
services and k6 had no cgroup throttling in that run. The VM also ran
other workloads. There is no isolation of the cause of that spike.

Phase windows are 0–40, 40–65 and 65–80 s. PSI is the percent of
elapsed VM time under CPU some / I/O full / memory full pressure,
differenced at samples around 1, 40, 65 and 79 s. Latencies are ms.

|Run and phase|Starts|Adds/s|AddItem p95/p99|Start lag p99|SQL lag p95/p99|PSI %|
|---|---:|---:|---:|---:|---:|---:|
|control1 pre|6000|150.00|7.077/12.515|2.333|31.535/33.646|3.544/2.181/0.279|
|control1 middle|3750|150.00|5.5/8.496|2.667|30.714/32.356|3.193/1.222/0.362|
|control1 late|2250|150.00|5.645/11.724|3|30.953/32.813|3.119/1.603/0.263|
|join1 pre|6000|150.00|6.83/13.338|2.667|31.726/33.974|3.504/2.29/0.308|
|join1 middle|3750|150.00|111.34/312.108|205.667|112.999/309.126|16.671/3.722/0.856|
|join1 late|2224|148.27|67.333/118.798|209.333|65.442/135.586|18.637/3.234/0.89|
|join2 pre|6000|150.00|16.982/49.104|4.333|32.887/48.462|7.323/3.251/0.454|
|join2 middle|3750|150.00|22.877/70.341|5.333|33.798/74.138|7.119/3.288/0.503|
|join2 late|2250|150.00|7.788/12.946|3.667|31.84/33.493|4.004/1.481/0.234|
|control2 pre|6000|150.00|9.689/20.11|2|31.886/34.255|5.218/1.756/0.274|
|control2 middle|3750|150.00|7.011/13.366|2|31.542/33.678|4.196/1.424/0.288|
|control2 late|2250|150.00|7.425/21.357|2.333|31.613/34.801|3.786/1.701/0.375|

Every started cycle completed. All phases had zero failed checks, HTTP
errors and version conflicts. Each run created 640/384/192 carts by
window. Only join1 missed starts or crossed k6 thresholds (exit 99).
The reverse pair met the schedule. Its middle/pre p99 ratio was 115.5%
higher for join2 than control2, with markedly different pre-period
latency. The two-order criterion remains unproven. Minimum sampled
available VM memory was 2,889 MiB and free host disk was 24,844 MiB.

All four cross-App replays and durable audits passed. Including replay,
the controls and join2 had 13,219 events each and join1 had 13,193.
All sampled clusters reported full replication and tolerance of one
zone loss for availability and data. Both controls passed the stability
rule, with .3 and .4 each growing from 1,902,984 to 4,526,208 bytes
in control1 and 2,203,231 to 5,206,952 in control2. Neither control
nor join1 recorded a callback retry or a gateway count discrepancy.

## Placement and durability

The two live additions started at 40.002 and 40.004 s. Both showed a
fourth process without roles at the next sample, then a storage role
by 42.17 and 42.25 s. Generation changed from 4 to 6 in both. In join1
db4 also took commit proxy, consistency scan, data distributor, master
and ratekeeper. In join2 it took commit proxy, log, consistency scan,
data distributor and ratekeeper, with the last three subsequently
moving to .4. The coordinator set stayed unchanged.

At the last pre-add sample the two active replicas on .3/.4 each held
2,035,479 bytes in join1 and 2,108,233 in join2. They ended with
4,672,962 and 4,994,708 bytes per replica respectively. The .5 storage
role stayed empty. Both new storage roles ended with **zero stored
bytes, zero queries and 54 mutation bytes**. Every available distributor
sample showed one partition and zero queued, in-flight and total written
bytes. For most of the interval after addition these fields were absent.
Join1 returned to healthy at 79.32 s, only one sample. Join2 was still
initializing at 79.24 s. Neither met the three-sample stability rule.
Role changes were real. Automatic redistribution remains unconfirmed.
We cannot exclude unobserved movement between samples or after cutoff.
An explicit exclusion would exercise evacuation under another policy.

The gateway recorded one transaction callback retry by 42.25 s in join2.
Its load counter was 13,215 against 13,216 successful writes. After
replay it read 13,218 against 13,219 durable events. The strict gateway
comparison failed and exited 1. The log omits local stack paths.
[CommitDecision](_trial/service.go) returns an existing outcome without
a new stamp and only increments events for a fresh non-rejected stamp.
A retry finding its own committed outcome could explain this discrepancy.
The aggregate counters cannot identify the retried transaction. Use the
durable comparison for correctness. A counter-based drain could mislead.

The replay creates on api0, adds on api0, adds again on api1, then
reissues the first AddItem ID on api1. It requires the same token and
response, two units through both APIs and exactly three additional
events. TestLocalDurable drains the feed, compares history, heads,
outcomes, receipts and totals in 64 scratch partitions, and rechecks
the cursor and tail. These checks cover the effects present at drain.
They do not prove absence of duplicate delivery or fault isolation on
independent hosts.
