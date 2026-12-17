# First command attempt under two Pull widths

## Frozen plan on 8565422

Repeat PULL_PAIR's 16 arms twice on the same F/R snapshots. Within each
two-arm block run both widths with the additional probe and both with
the original #45 binary. Alternate which binary goes first and invert
that order on the reverse pass. Retain the 50 s start, H/U/H schedule,
two layouts, sparse bursts, status checks, replay and durable checks.
Use the existing host lock, admission and stop rules. No replacement.

Rank clean successes separately within each trial's H and U by monotonic
due-to-response ns descending then slot ascending. Compare ceil(n/100)
to the remaining clean successes by mean elapsed and disjoint mean
components. Report nearest-rank clean p99 in integer microseconds.
Keep retries, 1020 gaps, unsent slots and whole-arm tails separately.

* Predict width two increases H clean p99, slow clean mean Execute to
  first callback and slow clean mean first commit through Get together.
  Reject generality on one miss across both orders per template/layout.
* Predict submission return through observed Go readiness explains
  over half the clean slow-minus-normal elapsed difference on H.
  Reject on one miss. Check U with the same rule.
* Flag probe overhead if test CPU, scheduled p95 or p99 rises over 5%
  in both repeats for the same cell and metric. Noise or a miss cannot
  establish negligible cost. Keep all prior clock, stability, unsent,
  steady and adoption gates. Diagnostic only on any failure.

## Reproduction

From this directory on the local arm64 Docker socket, with the existing
shared LOAD_LOCK exported, cached images urdr-fdb748 and postgres:19.0,
Go 1.27.5 and the modules used by dense-profile.sh. Use a fresh suffix
in place of firsttime. Keep assertions enabled.

```bash
set -eo pipefail
export MISE_OFFLINE=1 GOTOOLCHAIN=local GOTELEMETRY=off GOPROXY=off
test -f "$LOAD_LOCK"
python3 -B -m unittest first_attempt_test write_tail_test pull_pair_test wake_test lane_cutoff_test lane_probe_test demand_test subscriber_test rotation_test event_timing_test settled_test history_test variance_test
python3 -B lock.py bash first_run.sh firsttime >raw/firsttime-wrapper.log 2>&1
python3 -B first_report.py raw/profile-firsttime.log >raw/firsttime-report.log
```

The lock spans rotation.watch, both builds, all trials and cleanup. Start
only after 60 consecutive seconds below 1% full VM memory PSI avg10
within 600 s. Stop at 5%, under 1 GiB VM available, below 15% host
free memory or under 13 GiB free on either disk. Sampling can miss
spikes. Use network none and pull never. Share 2 CPUs and 2 GiB between
the test and one FDB server. Give PostgreSQL one CPU and 512 MiB.
Use the [#45 procedure](PULL_PAIR.md) with the same two projections,
one App, 128 offers/s and cap 64. F restores the configured empty
cluster, R the same retained seed each time. Warm at 50 s and score at
63.25 s with the [existing tolerances](SETTLED_HISTORY.md).

The control includes #45's event and poll tracing. The second binary
uses a disposable copy of that build, including a private Go binding
patched with the mutex and readiness portion of future.patch. Only
the scored arm installs additional callbacks. Every trial starts a
new test process. After joining writers and subscribers, snapshot
FIRST before replay. CPU windows end before that JSON output. Reissue
every successful command and require identical version, state and token
without another commit. Reconcile heads, outcomes, counters, history,
log, leases, checkpoints and SQL receipts and totals for both names.
Those are independent effects. A failure after SQL can cause redelivery.

## Reading the measurements

The load goroutine calls the real typed Execute directly. App and
Gateway share the Go test process and use Connect over loopback.
Every FIRST tick is a Go monotonic offset from the binding epoch,
including scheduled and sent time.Time values. Match by stream ID
(one original command per stream) and callback response pointer per
attempt. Require the exact sequence, nondecreasing ticks, 1020 for
each failed commit and a final success matching the returned token.
Require the disjoint spans to sum exactly to the harness monotonic
duration on every ID. Keep #45 wall order and skew checks separately.
No subtraction across processes. FDB server, SQL and host monitor have
no measured clock offset here. Their timestamps cannot locate a write
inside these spans.

MEAN lists count and arithmetic means in µs per trial in FIELDS order.
H includes the scheduled sparse cold bursts in the stride layout.
PHASE99 gives successes, clean, retry IDs, 1020 count, overall and clean
p99 µs, then immediate and pending attempt counts when traced.

* dispatch covers due to sent, item covers request construction through
  the Execute entry hook, execute ends at the Lookup call site.
* Each Out runs from the App call site to Gateway method entry after
  decoding. GW covers the method through its deferred exit. In ends
  on return to the client call site. These include scheduling and
  instrumentation. toHistory and decide cover intervening App work.
* enter covers CommitDecision entry through first callback entry.
  prepare includes callback work and #45 bookkeeping until Commit.
  submit ends when Commit returns. ready ends at the Go callback just
  before mutex unlock, or at an already-ready observation. It includes
  client and dispatch delays and cannot identify DB completion.
  resume ends just after the waiter reacquires the mutex, including
  registration if signalled inline. It is zero on immediate readiness.
  check ends after Get, including C error inspection.
* gaps sums failed Get return to next callback, including profiling,
  OnError and scheduling. later sums subsequent callback through Get.
  gwReturn, commitIn and result finish the Gateway method, RPC and
  Execute through the harness response stamp. No separate network or
  scheduler attribution. READY divides excess ready by excess elapsed.
  DELTA gives block, probe bit, phase and pair minus single µs for
  whole p99, clean phase p99 and, when traced, slow clean Execute to
  callback and Commit through Get. Boolean tests the phase deltas.
* COST gives control, probe and ratios for test process CPU, write
  p95, write p99 and combined test/FDB cgroup CPU, all inputs in µs.
  FLAG requires both ratios above 1.05 per column. STABLE checks
  four repeats and lists max/min for successes and six tails.

## Pressure stop and decision

**Diagnostic only. No change to single Pull.** The first traced block
missed both predictions. In H the slow clean mean Execute to callback
rose 2,577 µs, while mean first Commit through Get fell 179 µs and
clean p99 fell 760 µs. The observed readiness interval explained
23% and 24% of the H mean gap and 26% and 34% on U. This does not
explain the prior five #45 losses. The order, template, repeatability
and pressure gates preclude a repeatable width conclusion.

The first build (`raw/firstpath-wrapper.log`) stopped before load because
the binding targets Go 1.16. Use interface{} there. Its monitor (`raw/profile-firstpath.monitor`)
peaked at 0.18%. Red tests (`raw/first-red.log`) preceded the parser,
retry accounting and pressure-stop reader. Both final builds and go vet
passed offline. The repo-wide mise check requires services and dependency
steps outside these constraints and was omitted.

Admission and cleanup (`raw/firsttime-wrapper.log`) · monitor (`raw/profile-firsttime.monitor`)
· run (`raw/profile-firsttime.log`) · analysis (`raw/firsttime-report.log`).
Admission took 60.695 quiet seconds. The 198 complete monitor samples
had minima of 22,666,316 and 958,459,060 KiB free on host and VM disks,
47% host memory free and 3,117,728 KiB available in the VM. Maximum
gap between paired samples was 4 s. At 09:17:17 UTC full memory PSI
avg10 reached **5.94%** during R2 before warmup. The final sample ends
at the guard. No retry. Both containers, the probe container, private
socket volume and scratch build were removed. Five of 32 trials
finished. R3 is unpaired, with all 32 cold slots delivered to each
name. No traced stride or R trial or reversed block completed.

Read the saved stop explicitly. The normal command rejects this log.

```sh
python3 -B first_report.py raw/profile-firsttime.log --pressure-stop
```

All 20 completed status checks passed. Warm and score starts were
50.02–50.05 and 63.18–63.23 s with 7.047–7.071 s gaps (rounded).
No early wall sends or fired timers observed. Maximum absolute wall
versus monotonic elapsed difference was 1,712,487 ns. Every traced
success matched the monotonic sum exactly. All 6,233 observed commit
attempts used the pending path. All 59,130 successes (39,949 seed,
3,836 warm, 15,345 scored) passed replay and durable reconciliation.
No scored busy skips or errors. All 198 scored 1020s were in H.
The 15 late slots are absent from latency denominators.

| trial | probe | late | H retry IDs / 1020 | whole p95 / p99 µs | clean H / U p99 µs |
|---|---|---:|---:|---:|---:|
| F0 | on | 10 | 43 / 75 | 6284 / 18581 | 10467 / 8932 |
| F1 | on | 5 | 18 / 29 | 5627 / 10861 | 9707 / 7572 |
| F0 | off | 0 | 23 / 34 | 5982 / 11688 | 11072 / 7878 |
| F1 | off | 0 | 22 / 41 | 5456 / 12694 | 9906 / 7523 |
| R3 | off | 0 | 14 / 19 | 5471 / 10398 | 9206 / 8596 |

The whole p99 width difference changed sign (+1,006 µs off, −7,720 µs
on). Test CPU with the probe rose 1.78% at width one and 0.52% at two.
Scheduled p95 changed +5.05% and +3.13%, p99 +58.98% and −14.44%.
Both traced arms ran first. No second comparison can separate probe
cost from order, conflicts, missed slots and host noise.

### Clean means in µs

Selected columns from MEAN. Lookup and History include both RPC edges
and Gateway work. They are **inside** Execute to callback. Ready and
resume are **inside** Commit through Get. See the disjoint report for
the remaining intervals.

| trial / phase | group | n | elapsed | Execute to callback | Lookup | History | prepare | Commit through Get | ready | resume |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| F0 H | slow | 20 | 18686 | 8463 | 3146 | 3427 | 4045 | 5075 | 4920 | 147 |
| F0 H | normal | 1978 | 3219 | 961 | 517 | 391 | 281 | 1421 | 1383 | 36 |
| F1 H | slow | 21 | 18156 | 11039 | 5026 | 5831 | 1567 | 4896 | 4793 | 99 |
| F1 H | normal | 2004 | 2991 | 952 | 512 | 388 | 268 | 1193 | 1156 | 35 |
| F0 U | slow | 11 | 13324 | 6807 | 4586 | 2110 | 1720 | 3905 | 3775 | 100 |
| F0 U | normal | 1010 | 2701 | 931 | 516 | 364 | 254 | 1050 | 1002 | 46 |
| F1 U | slow | 11 | 9272 | 4534 | 2295 | 2137 | 659 | 3435 | 3282 | 148 |
| F1 U | normal | 1013 | 2668 | 852 | 472 | 329 | 233 | 1085 | 1046 | 37 |

On slow H at width two the Gateway Lookup and History methods alone
averaged 4,583 and 5,550 µs versus 394 and 331 µs normally. At width
one the slow means were 2,414 and 3,010 µs. Entry to first callback
averaged only 10 and 9 µs on the two slow H cohorts. A further probe
would need to distinguish read waits inside those two methods from
other handler work. For retried H, mean accumulated gaps and subsequent
attempts were 20,098 and 8,544 µs at width one, 17,021 and 5,816 µs
at two. The timer cannot identify a competing writer or attribute
delays to Pull. One cell, a shared VM and single-server FDB provide
no evidence about physical failure isolation or capacity expansion.
