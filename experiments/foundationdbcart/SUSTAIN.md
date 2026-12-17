# Independent dense single-rate gate

## Protocol fixed before implementing on 4d5809b

Keep [smoke](SYSTEM_HOSTS.md) as the default. Only the independent driver
can select one sustained rate, 1–8192/s, explicitly at generation. Never
auto-ramp, retry, provision or stop a host. Keep the actual writer AddItem
path, one proxy URL, stock Gateway processes, replicated FDB and one
durable SQL projection with ACK. Use fresh isolated data per trial. Run
the same 60 s warmup and 300 s measured cohort without pausing. Hold
2,048 outstanding requests, 50 ms dispatch cutoff, 3 s timeout and the
same inventory and per-role resource budgets across arms. These are
driver limits. Late, busy or delayed dispatch disqualifies capacity
attribution to the target. Do not backfill skipped arrivals.

Count all scheduled slots, errors, unsent and unfinished work at the
cohort boundary. Divide in-window cohort successes by scheduled seconds.
Report scheduled p95/p99 on all eventual successes and dispatch delay
separately. Sample persisted commit and ACK totals once per second.
Reject missing coverage, sustained growth across the last three minute
means, p99 at least 1 s, misses, errors, unconfirmed effects, drain
over 30 s from the planned end or any audit mismatch. Report right-edge
work separately from failures. Never infer a throughput ceiling from
a driver-limited run. Keep fault trials separate from healthy capacity.

A supervisor can record one loss during measurement. Require a matching
trial and target, a positive clock uncertainty bound, and optionally a
restore time. Count only unambiguous pre-loss confirmations and new
post-loss sends, report the first new success, ACK progression during
absence, and compare all confirmed identities to durable effects.
Distinguish recovery after restore from continuity during loss.
Reject missing or ambiguous evidence.

Avoid one Await per token and the smoke audit's whole-prefix transaction.
After drain use bounded pages on a quiescent data set, stream SQL rows,
reject extras and recheck totals. Bound memory by the rate ceiling and
avoid per-arrival stdout. Any incomplete audit is inconclusive. Validate
the reducer using synthetic times and mock evidence only this round.

## Generate a single trial offline

Use [the host inventory, build, durability and role instructions](SYSTEM_HOSTS.md).
The following local commands only write scripts. Each output directory
and trial ID must be new. Keep generated trials in ignored scratch.

```sh
python3 -B system_hosts.py hosts.txt base b32a --sustain-rate 32 --out .local/b32a
python3 -B system_hosts.py hosts.txt gateways g32f --sustain-rate 32 --loss-target gateway2 --out .local/g32f
```

Only driver.sh changes between smoke and sustained modes on the same arm.
The driver still invokes TestSystemHosts and checks an empty FDB domain
and empty projection before sending requests. It cannot start or stop
services. Use a separate supervised lab for actual runs. Never point
the local Docker fixture at these scripts. The 45 minute driver timeout
includes the post-measurement audit. No automatic sequence is provided.

| Comparison | Control | Change only | Watch for |
|---|---|---|---|
| Writer | base, 1 writer / 1 Gateway / 3 FDB | apps, 2 writers | Shared proxy and Gateway |
| Gateway | base | gateways, 2 Gateways | Shared ingress, counter contention and FDB |
| Storage | base | six then nine, 1 writer and 1 Gateway | Actual storage owners, log and proxy role changes |
| Failure | Same arm and rate with no loss | One confirmed loss by the supervisor | Errors, new successes, ACK progress, recovery and audit |

Use the same binary hashes, role resources, initial state, PostgreSQL
settings and fixed three coordinators for matched runs. Preserve the
status and movement gates. A healthy, idle server with no sampled data
does not establish useful scale. Compare fresh clusters separately from
expansion of existing data. Follow [SYSTEM](SYSTEM.md) for 32/s doubling
through first breach, four interleaved control repeats and reversed order.
Stop comparing when control p95 or p99 max/min exceeds 1.2 or the change
is within repeat drift. A pass at the driver ceiling gives a lower bound
only. Report the highest passing offered rate, measured in-window rate
and first rejected rate with cause for each arm. Low-rate equality cannot
establish scale.

## Count every slot

The [driver](_dense/sustain_run_test.go) schedules slot i at floor(i ×
1e9 / rate) ns from a single monotonic start. It uses a fixed round
robin across writer URLs. Each slot has a distinct cart and the explicit
cart-scoped command ID once. The same proxy handles every storage RPC
including delivery. Each arrival is attempted at most once by the driver.
Normal urdr client retries remain inside the request.

WARM is [0,60) and MEASURE is [60,360) seconds. MINUTE1 through MINUTE5
recompute the same metrics on the five measured cohorts. Across each
row Offered = OK + Errors + Late + Busy. Late covers missed cutoff or
closed cohort, Busy covers unavailable driver slots. Limited also includes
SlowDispatch, a send delayed over 50 ms despite admission. These indicate
that the source could not deliver the full schedule. Busy can itself
follow slow server responses. DispatchP99US measures send lateness on
sent slots. Rate = InWindow / scheduled seconds. OK includes late
completions. Pending is the overlapping subset of sent requests still
outstanding at the right edge, including eventual errors. A warmup
response never raises measured goodput. Minute counts need not sum to
the full-window InWindow because responses cross minute boundaries.
P95US and P99US are nearest ranks on successful scheduled-to-body
latencies, including completions after the edge. No success means no
usable percentile. The healthy gate allows an ordinary in-flight tail
only when all sends succeed, meet the latency screen and drain.

PROGRESS emits elapsed ms and committed/acked/backlog totals for all
64 shards from one read version, including warmup history. BACKLOG
reports counts and mean outstanding events per measured minute, and
peak. Require at least 55 samples per minute, no gap greater than 3 s
including edges and no count regression. Three strictly increasing
means in the final three minutes flag growth. This conservative screen
can also reject noise. Inspect the time series across repeats.
DRAIN measures ns from scheduled end through request settlement and
observed equal aggregate checkpoints. A negative value means unresolved.
Per-shard equality, no active grants and SQL effects are checked later.
Audit time is excluded. Missing samples or a failed drain never count
as zero lag.

## External loss record

Use --loss-target with a participating dbN, gatewayN or writerN. Use
a dedicated driver directory without loss.json at startup. The supervisor
must confirm the physical target and actual process or machine loss,
record its roles, old key ownership and host identity, and atomically
place loss.json there before the measurement ends. Record the time of
confirmed loss and, if applicable, the beginning of restoration in
Unix milliseconds. Zero restore means held down through the measurement.
Keep authority and signal provenance in the supervisor log. Example
synthetic data for startUnixMS 1800000000000 follows.

```json
{"Trial":"g32f","Target":"gateway2","LossUnixMS":1800000120000,"RestoreUnixMS":0,"UncertaintyMS":10}
```

Include measured host clock offset, resolution, drift and detection
uncertainty in the positive bound. The SUSTAIN start timestamp maps
external UTC onto driver monotonic durations. Reject trial or target
mismatch, overlapping boundary bands and excessive observed clock drift.
An endpoint drift check cannot detect a transient step. Discard results
without trustworthy clock evidence. OUTAGE.Before counts measured
confirmations strictly before the lower bound. RecoveryMS is the nominal
time from loss to the earliest success sent after the upper bound, even
if it needed restoration. Report it with the uncertainty bound and
arrival spacing. Minus one means no observed recovery. Down counts those
also completed before the earliest restoration or measurement end.
Failures uses send times and Unsent uses due times inside that interval.
Ambiguous observations remain in MEASURE. Require pre-loss success,
new success and sampled ACK progression during absence. ACKAdvanced
alone can include older work. Only the final audit establishes all
confirmed IDs. One observed recovery does not establish uninterrupted
availability. A writer loss can expose the driver's fixed assignment.
Include failed requests even if a later audit finds committed effects.

## Durable evidence and size limits

At the ceiling there are 2,949,120 arrivals and up to 11,796,480 dense
head, history, log and outcome keys plus lane and counter keys. On a
64-bit Go build the fixed slot and proof arrays alone take about 428 MiB
(88 + 64 bytes per arrival). IDs, tokens, percentile slices, HTTP work,
GC and native client memory are additional. Check driver RSS, allocation
pressure and disk headroom at each step. The ceiling bounds allocations
and does not guarantee that a given machine can support the stage.
There is no per-slot stdout on the sustained path. Capture status and
aggregate logs, bound supervisor retention and watch subscriber error
and duplicate messages during failure storms.

[The auditor](_dense/sustain_audit_test.go) scans 512 keys per transaction
after settlement. It compares original scoped tokens, deterministic
request fingerprints, version-one heads, expected event bytes, SHA-256
of both record copies, contiguous per-shard positions, final counters
and cleared lanes. SQL receipts stream into the same slot proof. Reject
extra rows, duplicate effects, wrong versions, mismatches or incorrect
units. DURABLE.Lost counts confirmed IDs missing any proof and keeps
up to eight examples. Unconfirmed counts fully persisted client errors.
MissingAfterError is absence observed at audit time. Neither converts
a failed request to a success. Invalid denotes partial effects for an
unconfirmed command. Structural mismatches fail immediately, so a
missing final summary cannot be interpreted as zero loss.

Require a quiescent isolated domain during paging. Aggregate counters
and ACKs must remain unchanged across the audit. This is not one
cross-database snapshot. A failed drain, read outage, driver crash or
audit timeout leaves completeness unknown. The ledger is in driver
memory. Never infer host-loss safety for the driver from this test.

## Attribute saturation only with matching evidence

Have the independent supervisor timestamp samples on all active hosts
against the same UTC reference as SUSTAIN. Record process identity,
restart and counter resets. Every second collect deltas from Linux
/proc/PID/stat fields 14–15 divided by CLK_TCK and elapsed seconds,
RSS, /proc/PID/io read_bytes and write_bytes, cgroup cpu.stat throttling
and io.stat, device completions, await and queue depth from diskstats,
NIC throughput, drops and retransmissions, and CPU, I/O and memory PSI.
Keep per-host values alongside totals. Correlate these with the five
minute rows and the raw progress series. Use the same sampling cost in
each arm. Collect per-role evidence as follows.

| Layer | Additional observations |
|---|---|
| Driver | Busy/Late, send p99, CPU, file descriptors, socket churn, free ports and network limits |
| Writer | Per-process work distribution, retries, CPU and connection waits |
| Ingress and Gateway | Upstream routing and failures, request queues, CPU and per-method latency where available |
| FDB | Capture status JSON periodically, storage bytes and queues, log queues, transaction conflicts, role changes, data movement and fault tolerance |
| Subscriber and SQL | Receipt and ACK rate, redelivery, lock waits, active sessions, WAL and fsync deltas, pg_stat_io and storage latency |

Treat a throughput plateau as a candidate only when matched load rises
and scheduled tails or backlog worsen. Require a corresponding resource
limit or queue and a repeatable response to changing just that layer.
For example, rising SQL waits with falling ACK rate and steady commit
throughput point to projection pressure. Missing metrics, source limits,
overlapping role changes, uncontrolled drift, partial audits or no
isolated response leave the saturation location **unknown**. Preserve
the raw evidence even on a rejected stage. No telemetry collector or
remote execution is installed by this generator.

## Offline checks only

Red (`raw/sustain-red.log`) and offline checks (`raw/sustain-offline.log`)
cover synthetic arrivals, crossed boundaries, errors, busy and late
skips, growing backlog, missing coverage, drain limits, loss timing,
ambiguous or unavailable responses, mock proof mismatches, generation
and unchanged smoke selection. Under the existing host lock, with the
offline environment and private header/modfile from [SYSTEM](SYSTEM.md),
run Go vet with densesystem, then these isolated checks.

```sh
go test -race -v -count=1 _dense/system_metrics*.go _dense/sustain_metrics*.go
python3 -B -m unittest -v system_hosts_test
```

No role, workload, VM, Docker service or external connection ran for
this change. Native linking, sustained performance, real fault timing,
audit cost, actual redistribution and availability remain unmeasured.
