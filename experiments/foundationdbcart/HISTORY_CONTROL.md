# History control at 04a8b0c

## Plan before running

In #36 the four 128/s RESOURCE deltas were 13.44, 13.37, 22.37 and
26.59 CPU seconds (user 10.48, 10.39, 17.41 and 20.64). These include
the driver, App, both subscriber callbacks, loopback Gateway and native
FDB client in one test process plus fdbserver and monitor overhead.
Postgres runs separately. The saved logs cannot split these contributions.

On success runArm joins command goroutines, drains both names, cancels
and joins App.Run, stops sampling, retries every success and closes
the HTTP server before reconciliation. Test cleanup closes the pgx pool.
No batcher runs in YF2. The next subtest creates new handlers, reactor
registrations and listener. Go runtime state and the binding network
thread survive. OpenDatabase caches one handle by cluster file. No arm
closes it. Both servers retain caches and background work. FDB retains
layout/source metadata plus per-domain heads, history, outcomes, log,
shard counters and subscriber lanes. SQL retains two receipts per event
and totals in shared indexed tables. No active lane grant should remain.
Measure actual goroutines, FDs, sockets and CPU around subtest cleanup.

Use one offline build. Save stopped empty and populated server directories.
Seed via real direct commands, full scans and two durable observers,
target 40k successes (38–42k), replay and audit. Restore independent
copies and start new servers and test processes for F R R F R F F R
(F fresh, R retained). Match warmup, idle intervals and scored YF2
(128/s, HUH 8 seconds each, cap 64) in separate namespaces. Record
idle CPU before scoring and compare per-process CPU, VM pressure,
dispatch, conflicts, pending ACKs and tails. Keep #36 gates per group,
including all four replicates. Reject incomplete accounting or audits.
A repeatable large retained-state effect predicts at least 1.5x test
cgroup CPU and 2x scheduled p99 in R versus F in every adjacent pair.
Reversals challenge that explanation. Drift in both groups despite
restarts weakens process continuity as a necessary cause. High idle
CPU or PSI coinciding with outliers limits attribution. No tuning.

## Reproduction

From this directory, use the existing host lock, cached Go modules
and local arm64 images listed in [the baseline](PROFILE_VARIANCE.md).
Choose a new suffix. Both containers use network none and pull never.

```sh
test -f "$LOAD_LOCK" || exit 1
python3 -B -m unittest history_test variance_test || exit 1
python3 -B lock.py bash dense-profile.sh repeat-h history >raw/repeat-h-wrapper.log 2>&1 || exit 1
python3 -B history.py raw/profile-repeat-h.log >raw/repeat-h-report.log
```

The lock includes compilation, vet, setup, sampling and teardown. Keep
the same guards as #36 including 13 GiB disk stop on host and VM. The
test container has two CPUs and 2 GiB, Postgres one CPU and 512 MiB.
The seed consists of four 25-second uniform 400/s runs with separate
names and the same cart schema and projection. Each success leaves a
head, history entry, outcome, log entry and two receipts. The retained
image includes the physical effects of insertion and background work.
It does not recreate #36's exact shard skew, load history or timing.

Both images descend from the same initial configuration. Stop Postgres
with pg_ctl and send SIGTERM to FDB, wait for exit and copy the data
directories inside the containers. Restore to the same paths before
every trial, start both, check readiness and wait five seconds.
FDB can recover on open. These offline copies are for disposable
measurement only. They do not test recovery guarantees.

A new test process runs a six-second HUH warmup (128/s), including
drain, replay and reconciliation. Wait two seconds, observe five idle
seconds, then run the scored subtest. Its process shares the warmup's
Go runtime and FDB handle. Both groups keep the warmup namespace.
Server caches restart, but VM page cache, Docker storage, OS scheduling
and other workloads remain shared. No host cache flush. The same
templates are reused, so replicates measure restart variability on
these two images only.

## Reading the logs

Trial (`raw/profile-history.log`) · report (`raw/history-report.log`) ·
guards (`raw/profile-history.monitor`) · wrapper (`raw/history-wrapper.log`) ·
compile red (`raw/history-red.log`)

STATE records namespace, stage, Unix µs, test and fdbserver user plus
system ticks (100 Hz), SQL container CPU µs, Go goroutines, descriptor
and socket counts, active and total other SQL clients. A short pgx
probe reads the SQL cgroup and pg_stat_activity. FD enumeration can
include the directory itself. Socket counts include the native client.
Sampling is sequential. Counts alone cannot identify each connection
or prove the absence of a leak. The App, driver and Gateway have no
separate PIDs. SQL aggregates all backends and monitoring work.

WORK gives group, namespace, successes, late and busy misses, wall,
test, FDB and SQL CPU in µs from before scheduling through drain, then
post-cleanup counts starting with goroutines. IDLE gives the same four
durations and ready counts. SUMMARY uses #36 RESULT metrics through
both ACK tails, then dispatch p95/p99 µs, drain ms, both outstanding
counts at initial drain check and timeline deltas for CPU µs, periods,
throttled periods, throttle µs and VM CPU, IO and memory PSI some µs.
See [#36](PROFILE_VARIANCE.md) for per-second bins and phase attribution.

## Results

Each row is one restart in execution order. CPU seconds cover the test
process, fdbserver and SQL container respectively. Latencies are ms.
ACK columns give p99 for each subscriber. See SUMMARY for both p95s.

| Run | OK | Late | CPU seconds | Conflicts | Write p95 / p99 | ACK p99 |
|---|---:|---:|---|---:|---|---|
| 1 F | 3072 | 0 | 10.17 / 5.15 / 1.06 | 460 | 18.65 / 231.47 | 195.96 / 187.38 |
| 2 R | 3069 | 3 | 8.81 / 4.59 / 0.88 | 86 | 8.71 / 21.94 | 67.10 / 66.30 |
| 3 R | 3072 | 0 | 9.90 / 5.20 / 1.01 | 166 | 12.31 / 40.80 | 490.74 / 486.20 |
| 4 F | 3068 | 4 | 9.85 / 4.98 / 0.98 | 308 | 15.60 / 76.56 | 224.25 / 204.44 |
| 5 R | 3072 | 0 | 9.22 / 4.87 / 0.97 | 139 | 9.90 / 32.46 | 95.50 / 102.16 |
| 6 F | 3072 | 0 | 9.38 / 4.79 / 0.95 | 304 | 14.79 / 71.51 | 119.93 / 115.68 |
| 7 F | 3070 | 2 | 8.68 / 4.41 / 0.88 | 184 | 9.59 / 59.82 | 105.47 / 105.48 |
| 8 R | 3072 | 0 | 8.19 / 4.31 / 0.81 | 25 | 6.55 / 12.37 | 99.41 / 92.71 |

Of 24,576 scored slots, nine started too late to dispatch, zero were
busy and 24,567 succeeded. Dispatch p99 was 1.70–1.88 ms. Zero errors
or throttled periods during scoring. All 70,594 successes (39,894
seed, 6,133 warmup and 24,567 scored) replayed with identical outcomes
and no new commit attempt. Each namespace passed FDB and both SQL
audits before shutdown. Each restored copy inherits the audited
template by construction. We did not re-audit old keys in each copy.
Warmups offered identical slots but missed five and six in F1 and F6.
The other six had no warmup misses.

All 20 subtests returned to three goroutines, twelve descriptors,
one socket and zero other SQL clients. Each new process initially had
two goroutines and no socket. At ready the same post-cleanup counts
held. Over five idle seconds test CPU was 40–50 ms, FDB 80–110 ms
and SQL 18–32 ms. This provides no evidence of accumulating active
subscriptions. It cannot exclude intermittent server work.

162 guard samples passed. Minimum host and VM disk were 24,269,936
and 958,461,352 KiB, host free memory 46%, VM available 3,162,328 KiB.
Peak full memory PSI avg10 was 4.80% during preparation. Scored VM
memory some stalls ranged from 168 to 514 ms per window. Run 3 had
the highest CPU and memory PSI some totals and worst ACK tails.
In its U phase writes had p99 18.4 ms while ACK reached 539/528 ms
and estimated pending peaked at 57/55. Across all runs H wall time
accounted for 1,664 of 1,672 conflicts. Eight returned during U in
run 3 with H work still in flight at the boundary. These are separate
write and delivery symptoms. The VM counters cannot localize a cause.

Every startup status probe after restore reported availability with
issues. An unscored empty restart (`raw/profile-history-status.log`)
under the same lock and guards lacked early process metrics. Eighteen
seconds later, around the usual scoring start, automatic data
distribution was still initializing and the single process reported
0.9 GB available against 4 GB recommended. Fault tolerance was zero.
This leaves startup activity as a confounder. Detailed status was
not sampled during the scored trials. To repeat the diagnostic use
`HISTORY_STATUS_ONLY=1 python3 -B lock.py bash dense-profile.sh repeat-status history`.
Both wrappers removed their own containers and socket volumes.

## Decision

Reject the predicted large penalty on this setup. Paired R/F CPU
ratios were 0.875, 1.018, 0.994 and 0.955. R had fewer conflicts and
lower write p99 in every pair (ratios 0.095, 0.533, 0.454, 0.207).
The twofold late CPU increase in #36 did not recur. Both groups
showed lower CPU in their last than first trial. Restarts, preceding
load and VM pressure all differ from #36. No single cause or general
benefit of retained history follows.

Neither group qualifies for a performance comparison. Both pass the
1% success spread gate but scheduled write p99 spans 3.87x F and
3.30x R. ACK0 p99 spans 2.13x F and 7.31x R. Keep the 1.2x bound for
all six tails. Before comparing a candidate, repeat identical controls
after observing settled FDB distribution in both groups, match server
age and the warmup-to-score gap, and record pressure through idle and
load. Require all original gates. To isolate continuity, cross a fixed
preceding high load with client-only restart while keeping server age,
data and rest matched. Do not select a favorable subset of this run.

Validation covered the offline tagged test build, vet, Gateway build,
Go counter test, all trial subtests, report checks and 119 Python
tests in this directory. The repository-wide mise check would run
npm ci for missing console dependencies and start other services,
outside this offline experiment.
