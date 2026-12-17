# Restart controls after data distribution initialization

## Survey and frozen plan at bc2b5af

Before scoring, restore an empty image and one with 39,937 fully
replayed and audited events (79,874 SQL receipts). Both were available
and reported full replication by three seconds. Data state was absent
at three seconds, initializing at 10, 20 and 30, then healthy at 40.
Both had zero queued and in-flight bytes at 40. Reported logical bytes
were zero and 21,049,241 respectively. These samples bound a transition,
they do not timestamp it exactly. Single mode tolerates no machine loss.

Hypothesis: startup work overlapping the old ~20-second score caused
the tail instability. Predict that waiting until distribution settles
will make **both** groups repeatable. Reject sufficiency if either
fails the original gate: four trials per group, success spread at most
1% of 3,072, max/min at most 1.2 for scheduled write p95 and p99 and
both ACK p95 and p99. Even a pass cannot isolate startup causality
across separate campaigns. Retain the previous large-history test
(R/F CPU at least 1.5 and write p99 at least 2 in every adjacent pair).

Freeze before starting the scored campaign:

* Use the same offline launcher, quotas, physical copy method and
  audit requirements as [the previous run](HISTORY_CONTROL.md).
  Repeat FRRFRFFR on new copies from two templates in this campaign.
  Keep direct YF2, full prefetch, two names, cap 64, 128 slots/s,
  HUH with 2 s per warm phase and 8 s per scored phase.
* Require successful status probes at server ages 42 and 47 s (±0.2 s),
  immediately after warmup cleanup and after scoring. Require available,
  full replication, healthy data flag and name, and both movement
  counters explicitly zero. Two seconds per probe, three-second process
  timeout. No extending the window to rescue late starts. Require the
  second result before age 50 s and post-warmup result before 58 s.
* Target warmup at 50 s ±0.2 s and scoring at 63.25 s ±0.50 s since
  fdbserver start. From warmup cleanup census to score start require
  7.05 s ±0.15 s. Fit the post-warmup status into the first two seconds,
  then observe five idle seconds. Require zero other SQL clients at
  ready. Timeout the test process after 240 s. Disqualify the full
  comparison on any readiness, timing, resource, coverage or audit
  failure. No swapping individual trials.

## Offline reproduction

Use the verified existing LOAD_LOCK path from the host protocol and
new suffixes in this directory. The survey and campaign each take the
lock for the entire build through teardown. The launcher uses cached
arm64 urdr-fdb748 (b2c50fa27daf) and postgres:19.0 (4ea94de574c1)
with pull disabled and network none. It uses the cached Go binding and
a private overlay. No host settings change. The same 13 GiB disk and
VM guards as [#36](PROFILE_VARIANCE.md) apply.

```sh
test -f "$LOAD_LOCK" || exit 1
python3 -B -m unittest settled_test history_test variance_test || exit 1
HISTORY_MODE=survey python3 -B lock.py bash dense-profile.sh repeat-survey history >raw/repeat-survey-wrapper.log 2>&1 || exit 1
python3 -B settled.py survey raw/profile-repeat-survey.log || exit 1
# Inspect both transitions before using the frozen schedule above.
HISTORY_MODE=settled python3 -B lock.py bash dense-profile.sh repeat-settled history >raw/repeat-settled-wrapper.log 2>&1 || exit 1
python3 -B settled.py campaign raw/profile-repeat-settled.log
```

Survey (`raw/profile-dd-survey.log`) · summary (`raw/dd-survey-report.log`) ·
monitor (`raw/profile-dd-survey.monitor`) · launcher (`raw/dd-survey-wrapper.log`)

Trials (`raw/profile-dd-settled.log`) · summary (`raw/dd-settled-report.log`) ·
monitor (`raw/profile-dd-settled.monitor`) · launcher (`raw/dd-settled-wrapper.log`) ·
Go red (`raw/dd-red.log`)

The survey used the existing trial binary to prepare its own retained
copy. The scored campaign independently prepared 39,947 events with the
new test binary, then used one pair of templates throughout. Minimize
prior work by restoring a stopped copy each time. Availability starts
the test process. Only the settled mode waits for fixed probe ages.
No App, FDB client or warmup is started until both initial checks pass.
FDB CLI probes themselves use separate clients. No status call runs in
the 24-second load window. No probes extend the original rest by design.
The Go test enforces readiness online. The report checks readiness,
timing and the complete order again before evaluating repeatability.

Use [the prior report](HISTORY_CONTROL.md) for WORK, IDLE, SUMMARY and
the persistence checks. AGE records /proc/uptime less the server PID's
start tick (10 ms resolution), in ms, followed by Unix µs immediately
before scheduling. The validator also checks the logged START within
5 ms of that reading. STATUS gives probe start and finish in ms and
the full compact JSON. PROBE in the report uses seconds. Logical size
is an FDB estimate that can lag writes.

ARM_TOTAL gives group, ID, slots, OK, late, busy, conflicts and p95/p99
pairs in µs for dispatch delay, scheduled write and ACK lag by name.
VM gives group, elapsed seconds, test and SQL container CPU µs,
throttled period counts and VM CPU, IO and memory PSI some µs over
coarse samples surrounding the process including startup wait and
replay. Monitor timestamps have one-second resolution. Use SAMPLES
for the scored and warmup intervals and STATE for individual process
CPU. The continuous monitor includes build, seed, copy and restart
gaps. Additional monitor reads and status calls add overhead.

## Results

All 32 probes qualified. Before warmup the logical size readings were
zero in F and 21,123,741 bytes in R. Warmup started at age 50.03–50.05 s.
Cleanup to score was 7.033–7.053 s and score age was 63.18–63.45 s.
All ready snapshots showed three goroutines, one socket and zero
other SQL clients. The idle interval used 40–50 ms of test CPU and
80–130 ms of fdbserver CPU. SQL container CPU during those five seconds
was consistently higher in R (159–174 ms versus 39–54 ms F). The
counters do not identify which backend or maintenance task ran.

CPU columns are seconds for the test process, FDB and SQL respectively.
Latency columns are ms. The report includes both ACK p95s and all phases.

| Run | OK | Late | CPU seconds | Conflicts | Write p95 / p99 | ACK p99 by name |
|---|---:|---:|---|---:|---|---|
| 1 F | 3066 | 6 | 8.38 / 4.27 / 0.83 | 50 | 6.54 / 17.77 | 71.80 / 72.05 |
| 2 R | 3068 | 4 | 7.86 / 4.15 / 0.77 | 37 | 5.41 / 12.54 | 67.57 / 67.76 |
| 3 R | 3070 | 2 | 8.55 / 4.52 / 0.87 | 157 | 9.17 / 42.66 | 143.94 / 143.96 |
| 4 F | 3072 | 0 | 8.31 / 4.19 / 0.82 | 35 | 6.37 / 13.39 | 104.67 / 101.61 |
| 5 R | 3072 | 0 | 7.89 / 4.14 / 0.78 | 35 | 5.59 / 11.51 | 70.19 / 69.08 |
| 6 F | 3072 | 0 | 7.87 / 3.97 / 0.77 | 4 | 5.30 / 8.75 | 64.86 / 65.08 |
| 7 F | 3072 | 0 | 7.97 / 4.09 / 0.77 | 55 | 5.71 / 14.92 | 64.86 / 66.58 |
| 8 R | 3072 | 0 | 7.88 / 4.14 / 0.78 | 38 | 5.74 / 13.79 | 68.40 / 70.22 |

Of 24,576 scored slots, 12 were skipped late. Dispatch p99 was
1.649–1.889 ms. All 411 conflicts returned during hot intervals.
Peak sampled pending ACKs were 5 per name in H and 9 in U. Run 3 had
the most conflicts, highest tails and highest VM CPU, IO and memory
some stall totals in the scored window. Scored VM memory some stalls
were 61–198 ms. No scored throttling occurred. Coarser whole-process
windows include one or two throttled periods in the test cgroup.
The scored campaign passed 266 guard samples, minimum host disk
24,325,168 KiB, VM disk 958,456,192 KiB, host free memory 48%, VM
available 3,174,424 KiB and peak full memory PSI avg10 2.02%.

Survey preparation missed 53 late and ten busy slots. Its 39,937
successes passed replay and audit. Campaign preparation missed 53 late
slots and warmups missed 17 late slots. Neither had busy misses. The
campaign had zero busy misses or errors across all 70,720 offered
slots from the three stages combined. Replay and both persistence
checks covered 39,947 seed, 6,127 warmup and 24,564 scored successes
(70,638 total). Each replay returned the original result without a
new commit attempt. As before, existing template data was audited at
creation. Only new namespaces were audited after each restore.

## Decision

Neither group qualifies. The success spans of six and four slots
pass the 1% limit. Every max/min below exceeds 1.2.

| Group | Write p95 | Write p99 | ACK0 p95 | ACK0 p99 | ACK1 p95 | ACK1 p99 |
|---|---:|---:|---:|---:|---:|---:|
| F | 1.233 | 2.031 | 1.256 | 1.614 | 1.230 | 1.561 |
| R | 1.695 | 3.706 | 1.724 | 2.130 | 1.736 | 2.125 |

Reject sufficiency of waiting for healthy distribution. Compared with
bc2b5af, write p99 spread fell from 3.87x to 2.03x in F and rose from
3.30x to 3.71x in R. The highest observed write and ACK tails fell,
as did conflicts (1,672 to 411). Paired R/F CPU ratios were 0.950,
1.043, 1.016 and 0.996, and write p99 ratios 0.706, 3.185, 1.316 and
0.924. Two reversals undermine the prior consistent ordering. No
repeatable large retained-history penalty was demonstrated.

The old trial lacked per-run distribution observations. This run
changed elapsed time, probe and monitor work, process idle time and
template contents. Shared VM pressure also differed. Status samples
cannot rule out transient work between probes. There is no controlled
estimate of the effect of initialization alone. Keep these results
for diagnosis only. Before testing a candidate, separate hot-write
retries from delivery stalls under a repeatable control and measure
SQL background work over the same idle period.

Offline validation included tagged build and vet, the Go readiness
test, 128 experiment Python tests, and regeneration of both reports.
Both launchers removed their containers and socket volumes. Repository
mise check requires an npm ci for the missing console dependencies and other services,
outside this task.
