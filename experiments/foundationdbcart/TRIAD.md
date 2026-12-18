# Single Spot triad

> Historical record. For offline replay, use the recorded revision or
> `34d20af` for retired scripts. For new runs see [Fleet and SSM](../../tools/fleet/CAPACITY_FLEET.md).


**Latest result** See [the continuation](#continuation-result-on-2026-12-14) for the measured comparison and the placement stop.

## Frozen before provisioning

Retain the [previous hypotheses and rejection criteria](TRIAD_PREFLIGHT.md).
One SkyPilot cluster, three c7i.xlarge Spot nodes in us-east-2b. Keep
the third idle during the two-host positions model. Use one single SSD
FDB on rank 1 and run the native driver on rank 0. Limit the private build
to uniform and shard, 4,096 commands, four AB/BA pairs each at 1, 4, 16,
32 workers. At width one neither arm should conflict, so report the strict
conflict gate even when improvement is impossible. Collect CPU and I/O
on all nodes. No inference from the model about the real App.

Use fresh double SSD databases on all three machines for healthy and
fault arms. Run the same 32/s open-loop AddItem schedule, 60 s warmup
then 300 s measured, with one writer, URL, Gateway, subscriber and
PostgreSQL 19 colocated on rank 0. Require confirmed storage placement
for sampled history and two copies, healthy double replication, three
coordinators and one-zone tolerance before a single FDB process kill.
Select a non-driver owner if possible. Hold it down for 30 s then restart
on its existing disk. Capture actual supervisor times and tolerance after
recovery. Keep failures, unsent arrivals, latency, ACK and audit results
even on a failed gate. No physical-host or matched storage scaling claim.

SkyPilot dry-run showed USD 0.20 for three nodes. Budget conservatively
as if this were per node-hour plus USD 0.05 per node-hour for disk and
IPv4 (previous estimate about USD 0.019), plus USD 0.50 contingency
for transfers and overhead. For a 55 minute launch-to-down deadline
this is USD 1.19. Stop early at USD 2.50 projected, including contingency.
Set a 40 minute SkyPilot autodown independent of job completion, no
managed recovery or retry. Only the single trial name may be deleted.
No credential files, repository checkout or personal config in the bundle.

## Initial us-east-2b attempt on 2026-12-14

**No scaling or availability conclusion.** After sign-in the configured
SkyPilot API passed planning. Its only provisioning request returned
`InsufficientInstanceCapacity` for c7i.xlarge in us-east-2b. This is a
supply failure before setup. It says nothing about urdr saturation.
There was no additional SkyPilot submission in this initial attempt.

| Stage | Evidence | Decision |
| --- | --- | --- |
| Two active machines, dense counter versus Versionstamp | No driver or FDB process started | No matched rates, successes, tail, retries, conflicts, source headroom or plateau. Keep the existing layout. |
| Three machines, double, 32/s healthy | No placement or App run | No baseline, backlog, input misses or durable result |
| Same double, one storage process lost | No verified target or kill | Unverified continuity, recovery, missing IDs and duplicate effects |

The SkyPilot evidence (`raw/triad-provision.log`) records the launch,
immediate name-scoped `sky down` and absence check before analysis.
SkyPilot had already forgotten the failed cluster when down ran. A second
`sky status -o json` confirmed absence. SkyPilot cost-report recorded
TERMINATED, 13 seconds and USD 0.00071717 estimated compute cost.
The conservative elapsed-time allowance at confirmation was USD 0.50339
including the entire USD 0.50 reserve. Neither figure is an invoice.
Only SkyPilot was queried. Underlying provider inventory and billing were
not independently checked. No setup, benchmark, telemetry or workload
artifacts exist. There was no OTel pipeline in this harness.

## How to read a future result

The initial failed allocation did not exercise the remote procedure. Under .local/run, width files carry
wall timestamps around JSON lines. Use the timed Seconds field for rates,
excluding the subsequent audit. A is sequential per shard and B uses
Versionstamp. Each width is closed loop. Apply the
[original pair gates](TRIAD_PREFLIGHT.md) to all four pairs, including
zero conflicts at width one. Host stats contain epoch seconds, /proc/stat
ticks, process-family CPU ticks and NVMe sectors read, written and busy
milliseconds. Difference adjacent samples within a stage. Attribute a
plateau only with repeated flattening and corroborating resource or
conflict evidence. Aggregate process ticks can reset on exit. The native
driver has no scheduled arrivals or unsent metric.

For normal and fault logs use MEASURE InWindow/300, Late + Busy, Errors,
Pending, scheduled-to-success p95/p99, dispatch p99 and Limited. Report
the five minute cohorts, BACKLOG completeness, peak and trend, drain and
DURABLE together. The subscriber and writer share a CPU pool with SQL,
the proxy, Gateway, driver and an FDB process. Their systemtest ticks
are aggregated. Compare owner snapshots and status before and after.
The supervisor brackets kill and restart with driver-host clock reads.
OUTAGE excludes ambiguous boundary requests and requires ACK progress
while down. A failed healthy gate stops the sequence. A single healthy
rate cannot establish a capacity ceiling. The proxy, Gateway and SQL
remain single points of failure even if this FDB fault passes.

Local verification passed six compiled Go fixture tests, eleven Python
tests including simulated unhealthy placement, and shell syntax checks.
The full repository check was not run. No remote code path beyond the
SkyPilot request and cleanup was exercised.

## Same-region continuation gate

A subsequent authorization allows us-east-2a, then us-east-2c only
after verified zero launches due to capacity exhaustion and confirmed
teardown. Stop on any actual or uncertain allocation. Keep the same
machine type, placement within one zone, software, data, measurement
and rejection rules. No managed recovery. The previous SkyPilot detail
log showed MinCount = MaxCount = 3, five internal create failures all
due to InsufficientInstanceCapacity, zero instance IDs and failed-cluster
termination followed by metadata removal. SkyPilot status had zero matches
and cost-report showed TERMINATED. The five internal attempts correct
the earlier summary of a single SkyPilot request. Reserve USD 0.01 on
top of the original estimate for prior failed provisioning, rechecking
cost-report before any subsequent attempt. This keeps the combined
55-minute conservative estimate under USD 1.23 at the zone 2a dry-run display of USD 0.21 (USD 0.78 per fleet hour plus the reserves).

## Continuation result on 2026-12-14

**Keep the dense default. System scale-out and failure continuity remain
unverified.** The two-host model demonstrates a contention limit on a
single shared counter. It cannot establish App or multi-host capacity.

| Configuration | Outcome | Decision |
| --- | --- | --- |
| 2 active hosts, single SSD, uniform | 32 clients delivered about 7.2k/s for either layout | No repeatable advantage at that width |
| Same, one shard with distinct streams | At 32 clients B delivered 20.57–21.28 times A in matched pairs | Counter contention observed. B misses the overall gate. |
| 3 hosts, double SSD, normal | Two replicas, positive bytes on two of three storage roles | Stopped at the existing all-host placement check |
| Same, process loss | No kill or restart | No availability or recovery claim |

### Two-host results

One native positions process on rank 0, one FDB 7.4.8 process on rank 1
and no benchmark work on rank 2. The SQL server was idle. One single SSD
database, fresh namespaces, 64 shards, one event per command, four
alternating AB/BA pairs per workload and width. A reads the dense lane
counter and B uses a commit Versionstamp. The uniform schedule cycles
through shards. The concentrated schedule uses distinct streams on shard
zero. This driver bypasses urdr.Connect, the Gateway and SQL.

All 64 arms committed 4,096/4,096 commands and passed the persisted
audit and replay check. Total 262,144 successes, zero errors, unknowns
or timed replays. Each table row covers 16,384 successes. Rates are
medians (min–max), p95 and p99 are medians of four arm quantiles in ms
including retries, and the last two columns are sums. Divide conflicts
by 16,384 for conflicts per success.

| Input | Clients | Layout | Success/s | p95 | p99 | Conflicts | Retries |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| uniform | 1 | A | 198.0 (191–393) | 5.83 | 6.32 | 0 | 0 |
| uniform | 1 | B | 201.6 (200–393) | 5.76 | 6.19 | 0 | 0 |
| shard | 1 | A | 393.2 (249–405) | 3.21 | 3.85 | 0 | 0 |
| shard | 1 | B | 395.7 (394–407) | 3.20 | 3.62 | 0 | 0 |
| uniform | 4 | A | 1439.6 (1411–1471) | 3.47 | 4.64 | 0 | 0 |
| uniform | 4 | B | 1448.5 (1426–1496) | 3.48 | 4.66 | 0 | 0 |
| shard | 4 | A | 377.2 (370–393) | 3.21 | 4.99 | 742 | 742 |
| shard | 4 | B | 1474.0 (1452–1496) | 3.34 | 3.89 | 0 | 0 |
| uniform | 16 | A | 4276.7 (3941–4428) | 4.35 | 6.20 | 0 | 0 |
| uniform | 16 | B | 4582.1 (4321–4878) | 4.21 | 5.52 | 0 | 0 |
| shard | 16 | A | 362.9 (359–382) | 5.37 | 1439.03 | 4275 | 4275 |
| shard | 16 | B | 4764.4 (4585–4833) | 3.95 | 5.27 | 0 | 0 |
| uniform | 32 | A | 7207.3 (7156–7334) | 5.26 | 6.99 | 0 | 0 |
| uniform | 32 | B | 7172.1 (7051–7350) | 5.16 | 6.89 | 0 | 0 |
| shard | 32 | A | 380.7 (375–403) | 52.55 | 2701.32 | 7616 | 7616 |
| shard | 32 | B | 7967.5 (7722–8421) | 4.78 | 5.86 | 0 | 0 |

At widths 4, 16 and 32 the concentrated A rate ranges overlap, while
conflicts per success rise from 0.045 to 0.261 and 0.465. The large p99
captures long waits hidden by p95. B has zero conflicts and keeps rising.
The same driver achieves much higher rates with B and uniform A. This
supports a contention plateau for concentrated A. There is no measured
CPU or I/O ceiling for the other arms. These are closed-loop rates.
There is no scheduled arrival denominator or unsent count for the model.

Widths 4 and 32 pass the numeric pair checks. At width 1 neither layout
conflicts and the concentrated improvements fail the spread or 15% rule.
Repeats at width 1 also vary widely. At width 16 uniform pair 3,
p99 rises from 4.866767 to 5.931975 ms (+21.9%, limit 10%). These failures
reject advancing B under the frozen criteria. No product behavior changed.

### Three-host placement stop

The real AddItem writer, URL proxy, Gateway, SQL subscriber, PostgreSQL
19 and driver shared rank 0 with FDB. The 32/s healthy run started.
At about 50 seconds all 48 sampled history keys had two distinct owners,
ranks 0 and 1. At about 110 seconds status reported healthy full
replication, two minimum replicas, no moving data, three coordinators,
three logs and both zone tolerance counters at one. Each process had
its own machine and FDB zone ID within one physical availability zone.

| Rank | Additional roles | Storage bytes | FDB CPU cores | Disk busy |
| --- | --- | ---: | ---: | ---: |
| 0 | Commit proxy | 1,229,996 | 0.070 | 12.3% |
| 1 | Controller, GRV proxy | 1,229,996 | 0.068 | 9.2% |
| 2 | Master, data distributor, ratekeeper, consistency scan, resolver | 0 | 0.054 | 9.0% |

These are one status snapshot and the earlier sample (`raw/triad-c/placement.json`).
The third storage role had no bytes. The common verifier requires positive
storage on every machine, stricter than requiring a positive target alone.
This is a placement gate failure with healthy replication. The procedure
stopped without changing the gate. No fault was injected. The 300-second
window, drain and audit did not complete. Driver statistics and per-host
monitor files were collected only at stage or suite completion, so no
reliable App successes, unsent requests, errors, p95/p99, ACK trend,
SQL agreement, duplicate/lost IDs, recovery, source headroom or model
host utilization survived. The snapshot cannot establish saturation.
The shared hosts and changed replication preclude a hardware scaling ratio.

### Cost, cleanup and restoration

SkyPilot lifecycle excerpts (`raw/triad-c/lifecycle.log`) show three
sequential submissions. Zone 2a also returned only capacity errors for
the entire group and confirmed teardown before zone 2c. Only 2c launched
three nodes. No replacements. The per-minute supervisor estimate ended
at USD 0.654 including reserves. All three entries were TERMINATED and
absent from status before analysis. Total SkyPilot estimate USD 0.037596,
including both failed submissions. This excludes unreported overhead and
is not a bill. No further launch is authorized.

Restore the branch with `git worktree add --detach NEW_PATH mashiro/urdr-fdb-system-eval`.
Use the build and staging commands above. For a 2c planning check set
`export TRIAD_ZONE=us-east-2c` and write a unique unused name into
`.local/name-c` instead of `.local/name`. Zone 2a uses suffix -a.
Each output directory has the same suffix, e.g. .local/run-c. The
launcher has no automatic inter-zone fallback. The checks before a
change of zone are manual. Keep the local branch or its commit reachable.
The ignored .local directory and sibling worktrees are unnecessary for
analysis. Recheck the committed model results offline from this directory.

```sh
python3 -B -m unittest triad_test system_hosts_test
PYTHONPATH=../fdbpositions python3 -B - <<'PY'
from pathlib import Path
import compare, json, triad
compare.WORKLOADS = ("uniform", "shard")
for width in (1, 4, 16, 32):
    data = Path(f"raw/triad-c/width{width}.jsonl")
    rows = [json.loads(line) for line in data.read_text().splitlines()]
    triad.validate_model(rows, width)
    print(width, compare.compare(rows))
PY
```
