# Planned removal of a live cart storage process

## Design and rejection criteria recorded before measurement

Base ab95f2d. Reuse [the partitioned preload](PARTITIONED.md), three
fixed coordinators, double SSD-2, two Apps sharing one two-slot gateway,
and a durable SQL subscriber. Add db4 after the bounded 4,096-cart seed.
Allow 180 s for automatic placement. Require three healthy fully replicated
samples with stable roles, multiple partitions and empty queues, positive
db4 storage and a real sampled seed key replicated there. Check again
under load, including storage queries and unchanged coordinator membership.

Run one continuous 200 s scenario at 60 cycles/s. At 20 s request ordinary
blocking exclusion of db4 alone. Unlike expand.py, never treat no_wait
as completion. Require explicit CLI success, no db4 storage or log,
healthy stable distribution, and two distinct surviving owners for each
same key before stopping db4. No force, failed exclusion, restarts or
manual relocation. If evidence is missing by 155 s, skip live stop.
Distinguish final disposal of the entire sandbox from the measured stop.
Require a settled three-process tail by 160 s. Check both Apps after
retrying an App 0 command through App 1 across the transition with an
intervening write. Reject response or token drift, stale reads, extra
effects, process replacements or durable history / partitioned SQL
audit discrepancies. Attempt the audit even after a failed load if safe.

Use the previous 20/140/40 s windows. Count scheduled and actual work,
AddItem p95/p99 and gaps between checked successes across boundaries.
Reject clean continuity on misses, failed checks, HTTP errors, or phase
p99 scheduling lag above 20 ms. Report gateway counters independently.
Keep the previous pressure limits and 12 GiB free floor. This single
shared-VM trial tests planned evacuation, not failure or relative speed.

## Offline reproduction

Use a fresh worktree and the [previous local prerequisites](ONLINE_REBALANCE.md#local-reproduction).
The same three arm64 image IDs, 8 CPUs and 8,319,705,088 bytes of VM RAM
were present. Verify a local Unix socket and the caches before starting.
Use normal Python with assertions enabled. From this directory run

```sh
python3 -B -m unittest drain_test partitioned_test online_test
python3 -B drain_report.py raw/drain/run.log
BUF_DISABLE_VERSION_CHECK=1 bash local-build.sh --gateway
build=$(echo .local/windows-*)
log=$(mktemp .local/drain-XXXXXXXX)
python3 -B -u drain.py "$build" 4 >"$log" 2>&1
python3 -B drain_report.py "$log"
```

The first report uses retained evidence. Inspect the new log directly
if a gate fails. The build runs with network none and offline Go settings.
[The runner](drain.py) imports local_commit for its internal bridge and
pull prohibition. No published ports or external services are needed.
Each invocation owns a random name prefix, separate volumes and an
internal network. Final cleanup discards all its containers and volumes.
The disposable SQL database trusts its private network. Never expose it.

Use the [same seed and k6 scenario](PARTITIONED.md#reproduce-offline).
Sample host space and VM memory and pressure every few seconds during
placement and load. Stop below 12 GiB free, below 512 MiB available or
at memory full avg10 of 10%. The blocking CLI has a 120 s timeout.
The independent [64-file audit](AUDIT_SCALE.md) has a 90 s timeout,
512 MiB memory limit and 768 MiB encoded scratch limit. A failed
resource guard takes priority over continuing the audit.

The load generator timestamps checked AddItem successes in a private
copy of cart.js. This adds logging overhead. Durations are k6 HTTP
timings. Rates and latency use scheduled iteration slots. Separately,
sort the millisecond success timestamps across VUs and assign each
gap to the window containing its later endpoint. Include any final
graceful completions in the last window. This measures client-visible
spacing, including scheduling, reads between writes and timer jitter.
It does not directly measure database unavailability.

## Interrupted first attempt

In the first sandbox (`raw/drain/interrupted.log`) the CLI reported safe
removal by 58.36 s. At the next sample my runner read the already closed
CLI pipe again. Its cleanup stopped k6 at about 62 s (exit 137).
There was no measured process stop or post-stop window. The log contains
3,744 timed successes but no final k6 summary, so it cannot establish
continuity. Cross-App replay passed and the independent audit matched
40,996 events, 4,481 streams and 36,515 units with zero rejections.
This includes 3,745 load adds by unit count after subtracting 32,768
seed units and two probe units. A missing client observation during
termination cannot establish a lost write. The gateway counted 40,996.
The runner now consumes the CLI result once. A regression test reproduced
the second read and verifies that missing placement evidence prevents a
live stop. The subsequent trial starts from empty volumes. Retained logs
omit trailing whitespace and the traceback's local checkout prefix.

## Placement gate rejected the second sandbox

Attempt two (`raw/drain/unplaced.log`) split into six partitions but
db4 reported zero stored bytes and zero queries through the last
poll at 183.65 s. The 180 s budget is checked before each sleep and
sample. Despite healthy status and a storage role, this cluster never
qualified. No load, exclusion or individual stop followed. The audit
matched 36,864 events, 4,096 streams and 32,768 units. A fresh trial
with the same inputs can produce a different placement. The gate
deliberately selects for an occupied process and cannot estimate
the probability of automatic relocation.

## Alternative setup planned during the third placement wait

If another fresh join yields no occupied fourth process, start all
four before the same API seed. Keep db1 through db3 as the only
coordinators. Require the same three settled samples, two replicas
per sampled key, and at least one key with db4 before live traffic.
Use the original 16 readiness polls after seeding. In this arm the
question is solely removal of existing data. It cannot demonstrate
automatic movement onto a newly added process. Keep every live
exclusion and replay gate unchanged.

Attempt three (`raw/drain/unplaced3.log`) also had six partitions,
zero db4 storage through 183.12 s and a successful seed-only audit.
Its traceback shows source lines from the subsequent runner revision
because I added the four-process setup while it was waiting. The
executing code still used the original join procedure. Use argument
`3` instead of `4` above for that procedure.

## Four processes from startup

Run log (`raw/drain/run.log`). The seed took 15.09 s. After 59.61 s
from seed start, seven partitions were healthy for the third consecutive
sample. At 19.35 s of live traffic db4 held 14,319,000 bytes and had
97,516 cumulative queries including preload and probes. Its storage
query counter rose by just two from the first live sample. This is
evidence of placement, with little evidence of active reads on that
process. The other storage roles held 112.89 MB on db1, 117.41 MB
on db2 and 51.95 MB on db3. The three fixed coordinator addresses
were 172.21.0.3 through .5 on port 4500. Only db4 used .16.

|Load seconds|Observation|
|---:|---|
|19.13|App 0 returned version 2 for the probe add|
|20.007|Requested ordinary exclusion of 172.21.0.16:4500|
|20.23|Healing, 21,085,760 bytes in flight|
|22.19|db4 lost its commit proxy. Distribution status temporarily unavailable|
|34.24|db4 retained storage alone after shedding its log|
|54.21|db4 had no roles|
|58.35|Observed CLI exit 0 and explicit safe removal for the exact address|
|66.17|Third healthy fully replicated sample with empty queues and no roles on db4|
|67.00|Requested Docker stop after rechecking all ten keys|
|77.15|Docker stop returned|
|90.17|Three processes observed with healthy distribution|

The data distributor, master, ratekeeper and consistency scan moved
from db2 to db3. The cluster controller stayed on db1, which took the
resolver from db2. The GRV proxy moved from db1 to db3 and the commit
proxy settled on db2. Each survivor had log and storage roles. The
new distributor reported 14,319,000 bytes written. This counter is
cluster-wide and reset on reassignment. The same feed key
`4c0000000000789e550000` changed from db1/db4 to db1/db3. All nine
other sampled replica pairs stayed unchanged before stop. The sample
covers one affected key and cannot establish every key's locality.

Docker inspection (`raw/drain/db4-state.log`) showed exit 137 and no
OOM kill after the ten-second stop timeout. This is consistent with
Docker killing the already evacuated process at timeout. It was not
a graceful process exit. No FDB safety check was bypassed. Status
polling paused during the synchronous stop and resumed at 79.33 s.
The independent k6 process kept running. The excluded address still
appeared with no roles briefly after the container exited.

## Continuity and correctness

|Scheduled window (s)|Starts / missed|Adds/s|AddItem p95 / p99 ms|Start lag p99 ms|Max success gap ms|
|---|---:|---:|---:|---:|---:|
|0–20|1,200 / 0|60|9.25 / 16.00|3|43|
|20–160|8,400 / 0|60|8.09 / 16.64|4|235|
|160–200|2,400 / 0|60|7.09 / 11.69|5|37|

All 12,000 cycles completed. k6 reported zero dropped iterations,
failed checks and HTTP errors. The longest gap spanned 35.656 to
35.891 s, during distributor initialization. The middle window also
contains steady traffic. From the exclusion request to the stop
request, 2,819 checked adds returned (59.99/s). During Docker stop
610 returned (60.07/s, maximum gap 24 ms). From its return through
200 s another 7,371 returned (60.00/s, maximum gap 106 ms).
The phase percentiles alone hide the short pause. One run on shared
storage cannot attribute its cause or support a speed comparison.

Every live sample reported full replication and tolerance of one
zone loss for data and availability. No failure was injected. At
199.20 s db1, db2 and db3 held 116.35, 121.87 and 67.24 MB.
All ten replica pairs matched the pre-stop check. Sampled available
VM memory stayed at or above 1,702 MiB and free host space at or
above 23,358 MiB. Both Apps and the gateway retained their IDs and
start times. Sampled gateway retry and conflict counts stayed zero.

After load, App 1 added a second unit (version 3), then repeated the
pre-exclusion App 0 command. The entire version 2 response including
its token matched. Both Apps read two units through GetCart and
GetTotals. SQL recorded two retry SKU receipts totaling two units.
The probe checks command identity across the cluster transition.
It does not locate that specific decision on db4.

The durable comparison matched 36,864 seed events, 1,216 live creates,
12,000 live adds and three probe events. It found 50,083 events,
5,313 streams, 44,770 units and zero rejections across 64 audit
partitions (226,563,387 scratch bytes, 4.40 s wall time). The final
gateway count independently matched 50,083. This covers the tested
history and SQL snapshot after writes ceased. It does not provide
atomicity across FDB and SQL or prove behavior during an unplanned
loss, a hot partition or independent host failures.

## Local checks

The focused Python suite below passed 23 tests. The repository-wide
`mise run check` was excluded because its console task can invoke
`npm ci` and its database harness uses services outside this isolated
experiment. No production files changed.

```sh
python3 -B -m unittest drain_test partitioned_test online_test durable_audit_test
```
