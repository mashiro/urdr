# Live addition with a partitioned cart history

**Existing cart keys moved automatically to db4.** With six partitions,
the first observed movement to db4 came after the previous cutoff.
Four of nine sampled keys gained a replica there. Both arms passed
the durable audit. The control had a noisy lead-in, so the result
supports live relocation without establishing a speed advantage.

## Plan before measurement

[The small run](ONLINE_REBALANCE.md) left one partition and only 40 s
after addition. The [Spot run](SPOT_RESULTS.md) had 30 partitions at
434.7 MB and took 71.4 s to observe a settled sample. The earlier local
status probe reported a 20 MB average partition size with one partition
even at zero logical bytes. Treat these as clues, not a split threshold.

In [_trial/service.go](_trial/service.go), cart IDs spread the tuple
keys for history (e), heads (h) and decisions (o). The L feed grows at
the versionstamp tail. Item payloads occur twice, in history and feed.
Preload 4,096 real API carts with eight 2,048-byte SKU writes each.
That is 64 MiB of deliberately wide SKU payloads, roughly 128 MiB in
the two FDB copies plus record overhead. There is no unrelated filler.
The SQL receipt adds a third copy to scratch during the audit. Expect
about 210 MiB across 64 files, below 768 MiB total and 24 MiB per file.
Keep the SKU set small and spread carts by generated IDs. Stop after
one preload and a bounded readiness window if it fails to split.

Predict multiple healthy partitions and automatic movement under
60 serial cart cycles/s within 180 s of adding db4. Require three
healthy samples with stable roles and zero queues before intervention.
Require positive distributor movement, nonzero storage and queries
on db4, plus a previously sampled cart key now assigned to db4, to
confirm useful movement. Require three consecutive settled samples
and continued traffic to describe a stable tail. Reject a clean run
on missed starts, p99 scheduling lag above 20 ms, failed checks,
replay mismatch or durable audit discrepancy. Separate volatile gateway
counts from durable state. Compare to a fresh three-process control
using the same preload, gate, duration and traffic. Do not exclude
servers or restart services.

## Reproduce offline

From `experiments/foundationdbcart` on de2939b plus these files, use
the cached images, tools, local Docker socket and module cache listed
in [the previous procedure](ONLINE_REBALANCE.md#local-reproduction).
The same 8 CPU Docker Desktop VM runs everything on shared storage.
The build uses network none. Runs use private internal bridges,
no published ports, disabled telemetry and no image pulls. Use a
fresh worktree with at least 16 GiB free. Do not use optimized Python.

```sh
python3 -B -m unittest partitioned_test online_test
python3 -B partitioned_report.py raw/partitioned
BUF_DISABLE_VERSION_CHECK=1 bash local-build.sh --gateway
build=$(echo .local/windows-*)
out=$(mktemp -d .local/partitioned-XXXXXXXX)
for arm in join control; do
  python3 -B -u partitioned.py "$build" "$arm" >"$out/$arm.log" 2>&1 || [ "$?" = 99 ] || break
done
python3 -B partitioned_report.py "$out"
```

Each arm creates a fresh three-coordinator double SSD-2 cluster with
a volume per process. Two Apps share one two-slot Go gateway and a
single SQL subscriber with fsync and synchronous commit on. See
[the runner](partitioned.py) and [original topology](ONLINE_REBALANCE.md).
There is no production code change. Free space and VM memory/PSI are
checked during preload and continuous traffic. The guard stops below
12 GiB free, below 512 MiB available or at memory full avg10 of 10%.
The post-load check has a 512 MiB container and 90 s Go timeout.

[The preload](preload.js) uses 48 VUs and 4,096 shared iterations,
alternates Apps by iteration, checks responses and limits the wide
SKU set to 256. It caps execution at 150 s. Afterward allow 16 status
checks about four seconds apart for complete SQL delivery and stable
placement. Recheck the gate under traffic before the 20 s mark. Every
arm uses one uninterrupted 200 s constant-arrival scenario with 64 VUs,
the original ten-item cart.js, command IDs and two serial reads per add.
Phase slots cover [0,20), [20,160), [160,200) in seconds. A 25 ms
executor allowance lets the last slot start. Extra starts do no work.
SQL lag uses the [previous receipt method](ONLINE_REBALANCE.md#reading-the-measurements)
cut at 1,200 and 9,600 cumulative adds, excluding seed and replay carts.

[TestLocalOwners](_trial/owners_test.go) reads a real key at the start
of each prefix and at or after each internal storage boundary within
that prefix. It records the key in hex and its FDB locality addresses.
After k6 stops a fresh client rereads the same keys before replay and
audit. Neither probe contributes to the observed under-load db4 query
count. Locality shows replica assignment. Query counters include system
work, so they cannot identify a particular request. A sample covers
some existing data and cannot certify every key's location.

## What happened during addition

Join log (`raw/partitioned/join.log`). The preload finished in 15.58 s
with 36,864 successful writes. At 33.66 s from preload start, the
three-process distributor was repartitioning with 84.26 MB in flight.
By 51.11 s it had three consecutive healthy samples, six partitions,
146.78 MB logical and 129.41 MB written during initial distribution.
The 20-second live lead-in kept the same six partitions. Times below
are from the db4 start request, 20.003 s into the measured scenario.
They bound observations at sample times, with about five seconds
between observations.

|Seconds|Observation|
|---:|---|
|0.67|Fourth process visible without roles|
|2.21|Storage, log, commit proxy, consistency scan, data distributor and ratekeeper on db4, zero stored bytes|
|12.28|db4 retained storage, log and commit proxy. Distribution moved to db1|
|47.18|First positive db4 sample, 25.30 MB stored and zero queries|
|52.18|Healthy rebalancing, 21.10 MB in flight, 281 queries on db4|
|57.16|Healthy and empty queue, 49.68 MB written by the new distributor|
|67.20|Third consecutive healthy observation with unchanged roles and empty queues|

The distributor write count is cluster-wide and restarted during
reconfiguration. Do not subtract the old 129.41 MB value or assign all
49.68 MB to db4. Data fields were absent during reinitialization.
The original 40-second cutoff would have missed the first positive
db4 sample even with this larger preload.

At 199.18 s of load the three original processes held 107.05,
102.09 and 74.00 MB respectively. The fourth held 26.44 MB and
reported 29,638 cumulative storage queries and 2.02 MB of mutations.
Its storage role ID stayed constant. Queries increased from 3,999 at
87.20 s to 29,638 at 199.18 s, about 229/s after the stability gate,
and from 21,425 at 162.23 s to 29,638 at 199.18 s, about 222/s in
the sampled late interval. Queue and in-flight bytes stayed at zero
throughout the observed settled tail. Stable here allows unequal sizes.

Four of nine original sampled keys changed from the db1/db3 pair to
db2/db4. They included a history row, a head, a recorded command
outcome and a feed entry. These keys can share a single storage range,
so four matches do not mean four separate partitions moved. The
remaining five kept their replica pairs. This establishes automatic
relocation of existing cart data with the original Apps and gateway
still serving. It does not show how much of db4's query traffic came
from any specific cart or how much independent host capacity it adds.

## Control and workload

Control log (`raw/partitioned/control.log`). The control preload took
19.33 s and passed the same three-sample check at 46.61 s. It reported
six partitions, 138.92 MB logical and 93.82 MB of initial distributor
writes. The two histories match in API operations and payload sizes.
Versionstamps, placement and sampled byte estimates differ. This was
one join followed by one control. Both ran on the same VM with other
workloads. CPU and storage contention, role changes and order effects
limit latency comparisons.

AddItem duration and SQL receipt lag are p95/p99 in ms. Start lag is
the p99 in ms relative to scheduled iteration index. Pressure is the
VM-wide percentage of elapsed time with CPU some, I/O full and memory
full stalls, measured between status snapshots near 1, 20, 162 and
199 s. The middle window includes both the transition and a settled
period. Its percentile can hide short interruptions.

|Arm and window|Adds/s|AddItem|SQL lag|Start lag|PSI %|
|---|---:|---:|---:|---:|---:|
|Join pre|60|13.36/30.01|31.91/41.49|3.33|6.37/2.70/2.64|
|Join middle|60|9.60/20.09|31.53/37.17|4.33|3.25/1.45/1.10|
|Join late|60|5.10/8.26|30.85/32.83|5.00|1.94/0.62/0.32|
|Control pre|60|294.06/397.64|364.07/536.42|48.35|26.52/7.35/5.03|
|Control middle|60|19.74/39.04|33.14/47.38|4.00|6.23/2.05/2.25|
|Control late|60|4.96/8.21|30.49/32.49|5.00|1.79/0.82/0.35|

Both arms started and completed 1,200 / 8,400 / 2,400 cycles. Neither
had dropped ticks, failed checks, HTTP errors, gateway retries or
version conflicts. Whole-run p99 scheduling lag passed the k6 20 ms
gate at 4.67 ms for join and 9 ms for control. **The control's lead-in
failed that criterion in isolation.** It coincided with elevated VM
pressure. This comparison cannot attribute a speed difference to the
addition. Late p99 was similar at this offered rate. The control kept
all nine sampled replica pairs, the same roles and an unchanged
distributor write count through the measured scenario. Both arms
reported full replication and tolerance of one zone loss for data and
availability at every load sample. No failure was injected.

Both arms had 36,864 seed events, 1,216 more creates and 12,000 more
adds. The cross-App replay returned the first token and response after
an intervening add. Both APIs saw two units. This check added three
events including creation. Each [durable audit](AUDIT_SCALE.md) matched
50,083 events, 5,313 streams and 44,770 units, with zero rejections
and no gateway undercount. The 64 audit files consumed 226,563,649
bytes for join and 226,563,331 for control. Across both arms sampled
VM available memory stayed at or above 1,979 MiB and host free space
at or above 24,120 MiB. No independent synthetic range was needed.
