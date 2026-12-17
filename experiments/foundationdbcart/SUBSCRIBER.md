# Same-name subscriber experiment at da424c9

## Frozen before code and load

Reproduce [rotation](ROTATION.md) first from raw/profile-rotation.log.
The previous U tail had 28–31 ms unclassified median and 52–69% prior
Pull plus ACK share. Predict scheduled empty backoff covers over half
of aggregate unclassified time in **each** serial U tail. Reject on
one exception. Measure empty client RPC, requested 30 ms, actual return
(including early cancellation), oversleep and residual separately.
Intersect with each event's positive observed commit to delivering
gateway Pull interval. Keep signed overlap. Count shared batches once.
For two workers partition wall time into mutually exclusive active
sets, retaining overlaps explicitly. Never sum worker durations.

Predict two independent App instances per name reduce median U tail
pre-Pull wait and U p95 ACK by at least 15% for both names in every
pair. Reject otherwise. Expect higher empty polls and Gets per event.
Report write tails, retries, misses, both ACK tails and CPU even on
failure. Require all existing [adaptive](ADAPTIVE_PULL.md) gates and
[settled](SETTLED_HISTORY.md) stability and timing gates. Missing
steady layouts alone precludes adoption. No defaults change.

Use #38 schedule with 0 = one App and 1 = two Apps, tracing **both**
scored arms. Same direct YF2, stopped F/R templates, serial seed,
same mode through warmup and score. Same reversed order, quotas,
readiness, guards, no replacement on pressure or failed qualification.
Use cached dependencies only under the existing host flock through
teardown, rotation watch before any build, isolated Docker network none.
First run race tests on fresh separate databases including crash,
generation, expiry, low-volume progress and shutdown.

## Why two replicas are eligible

[Cluster subscription protocol](../../docs/CLUSTER_SERVER.md#subscription-protocol)
explicitly allows shared names. Each [App](../../cluster_client.go)
runs one synchronous Pull → apply → ACK loop per name. Register the
same two handlers on a second connected App in the **test driver**
only. Keep the sole command path on the first App. The second App
owns its own reactor state. Both use the existing projection pool.
The two names remain independent. No goroutine fanout inside a batch.

[Dense](DENSE.md#delivery) uses conflict-tracked selection after
snapshot hints, one active generation per (source, name, shard).
The cursor is a local scheduling hint. Concurrent empty polls may
both miss. A 10 s lease with ±250 ms guard permits delayed takeover,
assuming bounded clock error. An expired handler can still write
externally. The SQL receipt and additive effect commit together,
checking duplicate payload, version and ID. One shared totals row
per name can serialize transactions. This design cannot provide
ordered noncommuting external effects without further fencing.
Passed only certifies durable progress. It cannot couple two stores
atomically. The second worker cannot split a single hot lane, fail
over a lost FDB cell, or move existing data. Capacity here means
more clients on one cell, with shared CPU, network and databases.

## Reproduction

From this directory with a verified existing shared host LOAD_LOCK,
a local Docker socket and the caches in [DENSE](DENSE.md), use fresh
suffixes and keep the wrapper and monitor logs. No package installs,
image pulls, published ports or external connections. Allow 13 GiB
free on each disk, host free memory ≥15%, VM available ≥1 GiB,
full memory PSI avg10 <5%. Each wrapper first requires <1% over
60 continuous sampled seconds within ten minutes, resetting on a gap
over 4 s. Three-second monitoring during build and execution cannot
exclude shorter spikes. Stop on pressure and do not retry.

```sh
set -e
test -f "$LOAD_LOCK"
python3 -B -m unittest subscriber_test rotation_test event_timing_test settled_test history_test variance_test
python3 -B rotation.py raw/profile-rotation.log | cmp - raw/rotation-new.log
python3 -B lock.py bash subscriber.sh fresh-race race >raw/fresh-race-wrapper.log 2>&1
python3 -B lock.py bash subscriber.sh fresh campaign >raw/fresh-wrapper.log 2>&1
python3 -B subscriber.py raw/profile-fresh.log >raw/fresh-report.log
```

The private overlay observes Pull entry and return in the App.
POLLS contains worker, name, first position (empty on miss), client
entry, return, nominal deadline, actual resume, timer-fired flag.
All clocks are Unix ns. A canceled wait ends at resume. Oversleep
includes timer setup and scheduler delay. Reconcile nonempty calls
one-to-one with gateway grants by position. A canceled last Pull
may leave a gateway empty without a client response. Such a call
after drain contributes no subsequent delivery wait. Check contiguous
sequences per lane, distinct grants in ACK order, successful retries
and exact ns accounting including negative pre-Pull intervals.
One batch's gateway ACK can finish after another worker obtains the
next grant. Require the new Pull to finish after that ACK **began**.

TAIL gives name, cart, position, lag µs, the seven signed ns fields
from [event timing](EVENT_TIMING.md) and a partition of positive
pre-Pull ns. Nonempty Pull and ACK are gateway intervals, SQL is
the handler, handoff is between them. Empty covers the whole empty
client RPC. Wait is the requested portion actually elapsed, late
is excess, gap is the remaining wall time. Simultaneous categories
appear joined with +, including only one copy for identical kinds.
These are observations of activity during each wait and do not
identify which concurrent operation caused the delay. Cohorts share
grants and are dependent. COHORT gives component medians and sums.
PAIR gives two/one ratios for test cgroup CPU, OK, scheduled write
p95/p99, each name's overall ACK p95/p99, then per name U tail
median pre-Pull, U ACK p95/p99, empty count and Gets/success.

## Results and decision

**Diagnostic only. Keep one App per name as the control.** Each of
F1, R1 and R0 failed the 1.2 max/min scheduled write p99 gate.
F0 failed ACK p95 and p99 on both names. No cell passed all gates.
All counts below include trial 9 and the rejected trial 3. The
report (`raw/subscriber-report.log`) retains individual results,
component partitions, guard coverage, paired ratios and stability
ranges. Source (`raw/profile-subscriber.log`) ·
monitor (`raw/profile-subscriber.monitor`) ·
wrapper (`raw/subscriber-wrapper.log`).

The campaign passed preflight at 60.56 quiet seconds. Across 500
readings, minimum free disk was 24,303,788 KiB host and 958,445,228
KiB VM. Host free memory stayed at least 45%, VM available at least
3,153,632 KiB. Full memory PSI avg10 peaked at 1.28%. All 64 status
probes qualified. Warmup began at age 50.02–50.06 s, score at
63.16–63.21 s and cleanup gap was 7.034–7.073 s. No replacement runs.

Trial 3 (R, one App) failed strict event clock order. For 193 slots
in the final hot phase, wall send preceded projected due by up to
327,628 ns. The client paces on the monotonic clock. Across all
trials the largest discrepancy between wall and monotonic scheduled
latency was 1,566,028 ns. No clock repair or exclusion. The original
decoder still rejects those rows by default. The diagnostic reader
records the negative starts verbatim, rejects qualification and
continues checking every subsequent timestamp, position and attempt.
The delay from observed commit return to delivering Pull remains a
wall-clock measurement with that limitation.

| Stage | Offered | OK | Late unsent | Busy | Write conflicts |
|---|---:|---:|---:|---:|---:|
| Seed |40000|39965|35|0|0|
| Warm |12288|12281|7|0|165|
| One scored |24576|24567|9|0|251|
| Two scored |24576|24572|4|0|387|

All 101,385 successes replayed with unchanged outcomes and no new
commit attempt. Full FDB namespace checks covered outcomes, heads,
history and contiguous log, both names' checkpoints and absence of
active grants. Independent SQL checks verified 202,770 receipts and
405,540 units. All 49,139 scored successes joined both names. No
command or delivery errors. All late slots were unsent.

### Same-event uniform tails

Rank 11 slowest successes per trial and name against the remaining U
successes. Across 16 serial cohorts, the median of cohort medians
was 28.17 ms of requested wait, 0.35 ms excess, 0 ms empty RPC
and 1.67 ms residual in the tail. The rest had medians of 0, 0, 0
and 0.16 ms respectively. These marginal medians need not sum.
In 14 cohorts the scheduled portion accounted for 81.22–93.64%
of the previously unclassified aggregate. In trial 9 it accounted
for 20.94% and 0%. **Reject the universal wait hypothesis.** Prior
Pull plus ACK occupied 58.77–75.67% of aggregate tail lag outside
trial 9 and 82.40% and 83.27% in trial 9. In that retained serial
trial the two median waits before Pull reached 696.7 and 681.7 ms.
Prior Pull medians were 296 and 312 ms and ACK 292 and 265 ms.
Both hot phases still had ACK p99 below 40 ms. This identifies where
the time went, without attributing the underlying slowdown.

| Median across trials (ms unless noted) | One | Two |
|---|---:|---:|
| Scheduled write p95 / p99 |5.94 / 12.49|6.92 / 14.58|
| ACK 0 p95 / p99 |38.21 / 73.34|35.83 / 45.93|
| ACK 1 p95 / p99 |38.05 / 73.14|36.06 / 45.02|
| U ACK p95 / p99 across names and trials |64.67 / 97.02|41.49 / 52.01|
| U tail median pre-Pull across names and trials |109.61|47.81|
| U rest median pre-Pull across names and trials |11.04|6.33|
| Test cgroup CPU seconds |12.55|15.76|

These summarize trial statistics, without pooling requests.
Across all eight pairs, two/one ratios were 0.060–0.578 for U
tail median pre-Pull and 0.070–0.849 for U ACK p95. Both names
met the predicted reduction even with reversed order. Different
activities overlapped for 15.4–48.3% of two-worker tail pre-Pull
wall time. Identical activities also count only once. SHARE reports
the union containing prior Pull or ACK divided by total lag, and the
mixed-category fraction of pre-Pull. Only serial WAIT_ONLY gives
the full decomposition of the old uncovered bucket.

Both scheduled write percentiles increased in seven pairs. Pair 6
also missed three additional slots. Test cgroup CPU rose 21.5–31.8%.
Across the scored arms and both names, Pulls increased from 39,052
to 53,132, empty responses from 6,792 to 16,437 and snapshot Gets
per acknowledged event from 101.74 to 151.23. Six empty responses
per configuration lacked a completed client observation at shutdown.
Extra scans over successful Pulls rose from 0 to 4,932. These can
include canceled requests and retried selections. They are distinct
from measured write conflicts. The direction of the cost and write
regressions rules out adoption even before considering instability.
No sustained saturation, general speedup, physical machine failure
isolation or independent host scaling can be inferred.

### Validation

Race output (`raw/profile-subrace.log`) · monitor (`raw/profile-subrace.monitor`)
· wrapper (`raw/subrace-wrapper.log`). Nine race tests passed including
real child exit after SQL and before ACK, two-replica restart,
one duplicate for slow and none for fast, history and Passed,
single-lane competition, generation and nonce replacement, stale
and expired ACK, prefix ordering and cancellation. With the first
handler held open on A, a later A stayed unpassed while a single
other-shard write passed. Both workers joined. A short HUH run under
race reconciled 384 successes and both projections. The first red
build found the missing worker launcher. Read-only copied binding
directories initially blocked cleanup and were removed after restoring
owner write permission on that private copy. The wrapper now does
that automatically. The containers and socket volumes were removed.
The full mise check would install absent console dependencies and
start separate services, outside the offline constraints. Used cached
tagged Go build, vet, race tests, focused Python tests and report
regeneration instead.
