# One extra Pull after a grant

## Frozen plan at 8b3b6d3

Predict at least 90% nonempty helper calls and at least 15% lower U
ACK p95 and slowest 1% U ACK cohort median pre-Pull than capped
inspection alone, for each name in every block. Reject on any miss
or missing denominator. Repeat the cost screen of [#41](LANE_PROBE.md)
against off for each other arm and against capped for wake. Require
no additional unsent slots, no higher scheduled write or either ACK
p95/p99 and at most 5% more test CPU. Require all cold bursts to
make progress. Keep the clock, audit, status and four-repeat gates in
[settled](SETTLED_HISTORY.md), and all [adaptive](ADAPTIVE_PULL.md)
adoption requirements including the absent steady layouts. Two repeats
per template cannot qualify. No exclusions or replacements.

Use direct full YF2 with one App and two names, 128/s, cap 64, same
2/8 s warm/scored phases and restored templates as #41. Run F0123,
R3210, R0123, F3210. Arms are off, full observation, eight observation,
eight with wake. Change all four together to hot shard 47, U starting
at 9 with stride 17 modulo 64 and H2 with four cold arrivals on
0 through 3 in the first four slots of each second. This preserves
the offered rate and adds sparse bursts without idle gaps. Compare
within blocks only. Record actual helper attempts, misses, conflicts,
CPU, tails, misses in admission, replay and durable checks. No target
or authority in a wake. Keep the regular loop. Do not queue work.

Use existing lock.py and subscriber.sh admission and teardown through
the entire build and run. Stop without retry on pressure. Cached local
dependencies only. Race and failure checks before scoring.

## Implementation and offline reproduction

The private subscriber overlay calls a hook on a successful nonempty
client response, after timing it and before applying the batch.
The Gateway already publishes only the successful transaction's sample.
In mode 3 keep the last such sample per name in this same process.
Match the opaque grant ID exactly and consume the match once. A helper
response can overwrite a sample. A missing response leaves at most
one inert sample per name, never polled or dispatched later. A repeated
callback cannot launch another task from a consumed grant. Drop when
busy. Only a live primary can start a helper. The helper context has
timing but no wake hook. It invokes the same reactor's ordinary pull
once, including its 30 ms pause on empty, and exits. Join helpers on
shutdown. No target, extra snapshot issue, protocol change or persistent
hint. The primary's regular loop and retries are unchanged. This
same-process handoff does not measure a networked notification channel.

Both capped modes check the remaining cyclic suffix of already issued
futures, counting pending or invalid pairs against eight and stopping
on two available distinct lanes. The helper must obtain its own tracked
grant with a validated prefix and use the usual SQL and ACK path.
The local cursor is a scheduling hint. Concurrent callers can compete.
Grants still fence generations per lane. The experiment uses a
concurrent-safe, idempotent handler with SQL receipts and additive
totals in one transaction. It cannot promise atomicity with ACK,
ordered noncommuting external effects or safety for arbitrary handlers.
One hot lane remains serial. The SQL totals row, CPU and FDB remain
shared. No capacity migration or fault isolation is tested. Losing
this single FDB cell stops progress.

From this directory use fresh suffixes with the verified existing
shared host LOAD_LOCK. Require a local Docker socket, cached images
urdr-fdb748 and postgres:19.0 and the cached module tree. No pulls,
package installs, published ports or external network. The lock spans
each admission through cleanup. The launcher uses network none, a
private socket volume, 2 CPUs and 2 GiB for test and FDB, 1 CPU and
512 MiB for SQL. Leave 12 GiB free by enforcing 13 GiB on both disks,
host memory free at least 15%, VM available at least 1 GiB and full
memory PSI avg10 below 5%. First require 60 sampled seconds below 1%
within ten minutes, resetting on gaps over four seconds. Three-second
monitoring can miss shorter spikes. Stop without retry on pressure.

```bash
set -eo pipefail
test -f "$LOAD_LOCK"
python3 -B -m unittest wake_test lane_cutoff_test lane_probe_test demand_test subscriber_test rotation_test event_timing_test settled_test history_test variance_test
python3 -B lane_probe.py raw/profile-lanes.log | cmp - raw/lanes-report.log
python3 -B lock.py bash subscriber.sh fresh-race race >raw/fresh-race-wrapper.log 2>&1
python3 -B lock.py bash subscriber.sh fresh wake >raw/fresh-wrapper.log 2>&1
python3 -B wake.py raw/profile-fresh.log >raw/fresh-report.log
```

Use [#41](LANE_PROBE.md) fields with COST inserting Pull commit
conflicts after command conflicts. DELIVERY gives name, Pulls, empty,
snapshot Gets, ordinary pairs, then p95/p99 in µs for Pull, ACK RPC
and lag. PROBES gives name, grants, additional pairs, unknown, pending,
summed inspection ns and signals including helpers. DETECT repeats
[#42](LANE_CUTOFF.md) detection on serial observations only. TRIGGERS
gives primary signals, launches, busy drops and unmatched signals.
HELPER gives name, launches, nonempty, empty and missing client returns.
Cold causes and deliveries there count first positions. Cold lag
p95/p99/max µs use all admitted burst events. HELPED counts helper
batches, events and cold events. Match causes and responses in order
within name. A final canceled call may lack a return and counts against
the hit gate. COMPARE gives block, reference, candidate, cost pass and
candidate/reference ratios for test cgroup CPU, OK, scheduled write
p95/p99 and both lag p95/p99. BENEFIT tests wake/capped U tail median
positive pre-Pull (negative intervals contribute zero) and U ACK p95,
first name 0 then name 1. Poll and timeline accounting follows
[subscriber](SUBSCRIBER.md). Keep all wall-clock failures. Do not
correct wall joins with monotonic write durations.

## Validation

Plan ecb2f5e, implementation 2e161ea. The red build (`raw/wakered-wrapper.log`)
lacked capSpare and newWake. The first race run (`raw/profile-wakerace.log`)
found a test expectation off by one at the inclusive eighth offset.
Added separate checks for a hit there and one only at nine. Also
aligned warm client timing across arms before starting measurements.
Neither failure involved pressure. The green race run (`raw/profile-wakegreen.log`)
passed all 16 tests. The deterministic three-shard case blocked the
primary and canceled after the helper's SQL commit. Passed was false.
A second Gateway with clock advanced past takeover served a serial
restart with notifications disabled. Exactly one duplicate, three
receipts and six units reconciled. The existing TestApp separately
exited a real process after SQL. Tests covered pending reads, losing
transactions, duplicate triggers, busy drops, cancellation, expiry,
generation, order and cold progress. See admission and teardown (`raw/wakegreen-wrapper.log`)
and monitor (`raw/profile-wakegreen.monitor`). Cached Go 1.27.5 build
and vet, 50 Python tests and byte-identical regeneration of the #41
report passed. Full mise check would run npm ci for the absent console
dependencies and launch services outside this offline scope.

## Decision

**Reject the wake policy. Keep the probe off and delivery serial.**
Every helper found work, but the capped detector missed most
opportunities in the new layout. Wake passed the predicted U reduction
for both names in only one block of four. The same block passed cost
against capped observation but failed cost against off. No block
passed all three comparisons.

Run (`raw/profile-wake.log`) · report (`raw/wake-report.log`) ·
monitor (`raw/profile-wake.monitor`) · wrapper (`raw/wake-wrapper.log`).
Admission took 60.83 quiet seconds. Across 500 samples host and VM
space stayed at least 23,296,716 and 958,449,744 KiB, host free memory
at least 48%, VM available at least 3,077,484 KiB and full memory PSI
avg10 at most 4.86%. Largest paired monitor gap was four seconds.
All 64 status probes qualified. Warmup started at 50.02–50.06 s,
score at 63.17–63.31 s and the gap was 7.037–7.079 s. Both test
containers and their socket volume were removed.

| Stage | Offered | OK | Late unsent | Busy unsent | Command conflicts |
|---|---:|---:|---:|---:|---:|
| Seed |40000|39860|35|105|1|
| Warm |12288|12282|6|0|413|
| Off |12288|12283|5|0|260|
| Full |12288|12281|7|0|200|
| Eight |12288|12273|15|0|364|
| Wake |12288|12285|3|0|532|

All 101,264 successes replayed with original state, version and token
and no additional write attempt. The FDB audits reconciled outcomes,
heads, dense log, history and checkpoints with no active grants.
Independent SQL audits matched 202,528 receipts and 405,056 units.
No command or delivery errors. Both names joined all 49,122 scored
successes. All 512 scheduled burst writes passed both names. Zero
observed Pull commit conflicts (FDB 1020) across scored trials.
This excludes contention not reported as a commit conflict.

| Median trial statistic (ms except CPU) | Off | Full | Eight | Wake |
|---|---:|---:|---:|---:|
| Test cgroup CPU s |14.103|13.318|12.920|13.642|
| Scheduled write p95 / p99 |8.708 / 21.048|7.163 / 13.991|6.701 / 16.893|9.593 / 30.786|
| ACK RPC p95 / p99 |4.242 / 8.095|3.635 / 6.438|3.343 / 6.321|4.287 / 8.672|
| ACK lag p95 / p99 |49.750 / 129.592|41.477 / 60.793|40.223 / 51.026|45.379 / 96.377|
| U lag p95 / p99 |114.056 / 176.525|48.004 / 93.249|45.289 / 61.720|76.312 / 121.680|

CPU and writes summarize four trials per arm. Delivery summarizes
eight trial/name statistics. Each scan still issued 128 Gets.
Pulls/empties were 19,607/3,107, 19,725/3,172, 19,703/3,120 and
19,584/3,080 in table order. Full, eight and wake inspected 461,895,
68,137 and 68,989 additional pairs on successful grants, none pending
or unknown. These counts omit any work on losing attempts.

### Layout sensitivity

Full detected 4,799/4,999 two-lane opportunities. Its second hit was
beyond eight offsets 4,486 times. Eight detected 597/4,919 (12.1%),
including 551/4,777 in U and 46/142 in H2. There were no two-lane
opportunities in H1. Eight missed all opportunities in 24/48 sparse
one-second bins. Every signal had two observed spares and a different
next selection, 589/597 next selections among hints. It reached 50/88
of the slowest U ACKs and 51/88 of the longest U pre-Pull waits, with
36/88 lanes explicitly hinted for each ranking. Full passed both
detection screens in 8/8 cohorts and eight in 0/8. The two arms saw
different histories. A stride of 17 spreads consecutive arrivals
beyond the cap. This result rules out generalizing the [earlier
cutoff](LANE_CUTOFF.md) across layouts.

| Block | Primary signals | Busy drops | Nonempty / launches | Cold deliveries by helper | U p95 ratio 0 / 1 | U tail pre-Pull ratio 0 / 1 |
|---|---:|---:|---:|---:|---:|---:|
| F forward |4|0|4/4|4|0.963 / 0.935|0.599 / 0.587|
| R reverse |9|0|9/9|4|1.019 / 1.018|0.780 / 0.781|
| R forward |182|62|120/120|6|0.524 / 0.504|0.615 / 0.634|
| F reverse |155|56|99/99|4|2.491 / 2.594|4.346 / 3.975|

Ratios compare wake to eight. All 232 launches returned one event
each, with no empty or missing response. Helpers handled 18/256 cold
deliveries and 232/24,570 total deliveries in this arm. Of 533
two-spare observations, 183 were from helpers and ineligible for
recursion. Every primary signal matched. DISPATCH_NS measures primary
client return to helper client entry, with median/p95/p99/max
20.833/80.459/203.625/271.042 µs. The high hit fraction is conditional
on very selective admission. It says little about missed work.

Wake versus eight in the last block cost 17.8% more CPU and 3.17
times the write p99. In the preceding block the corresponding ratios
were 0.942 and 0.754. Against off, full passed cost in two blocks,
eight and wake in one each. No stable speedup or attribution follows.

### Qualification limits

Keep all trials. Trials 2 and 7 had 119 and 58 early wall sends.
In trial 2 two fired timers returned 101,264 and 88,722 ns before
their nominal wall deadlines. The original strict reader rejects
these. The diagnostic reader records the signed differences, rejects
qualification and uses only observed intervals. Added a regression
test after observing this, bringing the final Python total to 51.
The largest absolute scheduled wall versus monotonic write difference
was 1,713,736 ns. All arms had only two repeats per template and all
eight cells also exceeded the 1.2 range on at least one tail. Missing
steady layouts, clock failure, shared host variability and dependent
subscriber observations preclude adoption. No load was repeated.
