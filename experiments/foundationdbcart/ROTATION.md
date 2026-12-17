# Uniform delivery and rotation time

Follow-up to [event timing](EVENT_TIMING.md) at 36c4d1b. Keep the
original diagnostic cohorts separate from the single permitted retry.

## Saved data

Source (`raw/profile-event.log`) · breakdown (`raw/rotation-saved.log`)

Rank the 1,024 scheduled U successes in each traced trial separately
for each name by recorded-to-ACK lag in µs. Use the same descending
ID tie break and ceiling as before. Each cell below compares the 11
slowest with the remaining 1,013. Each event carries its own grant
position, subscriber, observed commit return and clock boundaries.
All times are ms. The six rows are dependent observations because
names share writes, and events in a grant share service.

| Trial/name | Median lag, tail / rest | Median intervening grants | Prior Pull, tail / rest | Prior project | Prior ACK | Uncovered |
|---|---|---|---|---|---|---|
|2/0|95.2 / 16.8|11 / 1|32.3 / 2.5|5.8 / 0.4|19.6 / 1.7|30.5 / 0.4|
|2/1|96.5 / 16.6|11 / 1|33.0 / 2.4|5.7 / 0.4|21.0 / 1.7|28.8 / 0.4|
|4/0|134.4 / 18.6|16 / 1|54.4 / 3.1|11.5 / 0.5|33.6 / 2.8|31.7 / 0.4|
|4/1|134.2 / 18.5|16 / 1|54.4 / 3.1|8.8 / 0.5|36.6 / 2.8|30.2 / 0.3|
|5/0|189.8 / 21.6|23 / 1|75.7 / 4.5|21.1 / 0.8|60.5 / 3.4|8.5 / 0.4|
|5/1|172.2 / 21.6|20 / 1|73.2 / 4.4|15.3 / 0.7|52.3 / 3.4|28.8 / 0.4|

These are marginal medians. Prior service is intersected with the
positive interval from observed commit to delivering Pull entry.
Count only earlier successful nonempty Pulls starting strictly inside
that interval. An already active grant can contribute time without
adding a start. Count each grant once by its shared timestamps.
Project includes SQL pool, transaction and application work. Uncovered
excludes handoffs within a nonempty batch. It includes time between
batches, empty polls, pauses, scheduling and RPC work that is not
individually observed. A 30 ms pause is plausible from client code.
We cannot count those pauses from these logs.

| Trial/name | Delivering Pull, tail / rest | Delivering project | Delivering ACK |
|---|---|---|---|
|2/0|2.32 / 2.16|0.32 / 0.30|1.45 / 1.36|
|2/1|2.38 / 2.17|0.32 / 0.30|1.48 / 1.38|
|4/0|2.37 / 2.31|0.34 / 0.31|1.58 / 1.57|
|4/1|2.25 / 2.32|0.32 / 0.32|1.54 / 1.58|
|5/0|3.32 / 2.43|0.54 / 0.35|2.21 / 1.62|
|5/1|3.70 / 2.45|0.64 / 0.35|2.00 / 1.60|

Before ranking, validate slot, attempt, name and position coverage
and arm tails with event_timing.py. Check nonoverlap of distinct
grants on a reactor. For each event verify exact elapsed time from
record creation through observed commit, signed overlap, prior service
and gaps, then delivering service including both handoffs. Rank with
original truncated µs, report from ns. Event-level clock skew and
the timing rejection in trial 1 remain as in the parent report.

## What a rotation measures

WINDOW64 uses the 64 preceding successful nonempty grant intervals
from first Pull start to delivering Pull start. LAP additionally
requires the same lane at both ends and each step to advance by one
modulo 64. SWEEP uses the last 64 grants including the target from
first Pull start to final ACK, requiring all 64 in cyclic order.
Exclude mixed or non-U grants anywhere in these windows. These are
observed durations, not extrapolations from per-grant averages.
Empty scans and the true cursor path between observations are unknown.

| Trial/name | WINDOW64 median tail / rest | Strict LAP median tail / rest | LAP events tail / rest | SWEEP median tail / rest |
|---|---|---|---|---|
|2/0|488 / 498|—|0 / 0|—|
|2/1|488 / 499|—|0 / 0|—|
|4/0|487 / 499|—|0 / 0|—|
|4/1|488 / 500|—|0 / 0|—|
|5/0|626 / 502|629 / 503|5 / 90|626 / 502|
|5/1|561 / 501|620 / 507|4 / 92|612 / 506|

Only trial 5 supplies strict laps. Below are mean **within-lap**
components in ms, computed over each observed 64-grant interval
for those same events. This accounting includes elapsed gaps and
uses no subtraction of percentiles.

| Name/cohort | Pull | Project | ACK | Handoffs | Between grants |
|---|---:|---:|---:|---:|---:|
|0 tail|294.3|87.1|220.9|16.1|10.2|
|0 rest|256.1|61.5|179.6|12.3|8.5|
|1 tail|302.6|85.6|203.6|17.3|10.9|
|1 rest|260.8|65.5|178.4|13.2|8.7|

For c000106141 on name 0 the 63 preceding starts and its own batch
form a 625.402 ms sweep. The preceding 64-grant interval of 645.896
ms fails the stricter return test. Total lag was 656.915 ms at
original precision. The sweep begins after observed commit. These
three windows overlap, so adding them would double count time.

The 64-grant elapsed window is near 500 ms in trials 2 and 4 even
for ordinary events. At 128/s, offering 64 events itself takes half
a second. Reader idle time is included. No strict lap was observed
there. Higher prior grant counts distinguish the tails even where
the 64-grant window barely changes. Trial 5 also shows longer
service during busy rotations. Overlapping rolling windows and
selection on the response preclude treating the laps as independent
experiments. Prioritize measuring ways to reduce successive Pull and
ACK costs while preserving progress and durable projection. A
projection-only change would leave most of this delay in place.

## Offline procedure

Use the existing shared host LOAD_LOCK and cached local images and
modules as in [the parent](EVENT_TIMING.md). From this directory run
the saved analysis independently. The optional execution below is
one launch using a fresh suffix and private build directory. Never
restart a stopped run under this protocol.

```sh
python3 -B -m unittest rotation_test event_timing_test settled_test history_test variance_test
python3 -B rotation.py raw/profile-event.log
test -f "$LOAD_LOCK" || exit 1
python3 -B lock.py bash rotation.sh fresh >raw/fresh-wrapper.log 2>&1
# Only if the guard admitted a launch and logs exist
python3 -B event_timing.py raw/profile-fresh.log
python3 -B rotation.py raw/profile-fresh.log
```

The watcher uses network none, pull never, one disposable sleeping
container and no global changes. The host flock spans preflight,
build, campaign and container cleanup. Each preflight row gives UTC,
monotonic elapsed seconds, host free KiB and free memory %, VM
available KiB and disk free KiB, full memory PSI avg10 % and quiet
seconds. Require strictly below 1% for at least 60 seconds within
ten minutes, resetting on a gap over four seconds. This samples
a rolling metric every ~2 seconds. It cannot exclude shorter spikes.
Keep the original resource stops, readiness checks, age limits and
all adoption gates. Compare the rebuilt binary SHA-256 with the
saved first line before database setup. Only one launch allowed.

The report prints EVENT for each tail member with trial, name, cart,
position, grant count, lag, prior components, own components, optional
WINDOW64 with LAP flag, and optional SWEEP. Component order is Pull,
project, ACK, handoffs and, for prior or full windows, uncovered
time. COHORT summaries include median and mean, signed overlap and
record-to-commit interval. WINDOW64 and LAP give event count, distinct
endpoints, min/median/max ms followed by MEAN64 component means.
SWEEP gives event count, median and component means. Empty groups
have no durations. Coverage varies at phase boundaries.

## One admitted retry

Watcher and wrapper (`raw/rotation-wrapper.log`) ·
monitor (`raw/profile-rotation.monitor`) · source (`raw/profile-rotation.log`) ·
qualification and event report (`raw/rotation-report.log`) ·
uniform breakdown (`raw/rotation-new.log`)

Thirty preflight readings spanned 60.661 s with peak 0.63%.
SHA-256 matched the original test executable
`d21ec1d72bd64329e9eb30d06c996e6f2a097c0844afcbed111abd84335d094d`.
All 16 restores completed in order without restart. All 64 status
checks passed. Warmup started at age 50.03–50.08 s and scoring at
63.17–63.35 s. The cleanup gap was 7.039–7.080 s. Across 500 guard
samples, minimum host and VM disk were 23,755,068 and 958,446,472 KiB.
Host memory free stayed at least 47% and VM available at least
3,101,728 KiB. Peak full memory PSI avg10 was 3.84%. No scored
throttling in the shared test cgroup. Idle SQL CPU ranged from 30 to
65 ms F and 159 to 207 ms R.

| Stage | Offered | Success | Late | Busy | Conflicts |
|---|---:|---:|---:|---:|---:|
|Seed|40000|39904|84|12|0|
|Warmup|12288|12280|8|0|235|
|Scored|49152|49118|34|0|365|

All 101,302 successes passed same-ID replay without new attempts
and FDB and independent SQL reconciliation (202,604 receipts). Misses
were unsent. All 24,560 traced successes joined both names. Maximum
wall versus monotonic write discrepancy was 1.508 ms.

| Cell | OK spread | Write p95 / p99 max/min | ACK 0 p95 / p99 | ACK 1 p95 / p99 |
|---|---:|---|---|---|
|F off|6|1.116 / 1.393|1.064 / 1.189|1.080 / 1.215|
|F on|2|1.171 / 1.686|1.030 / 1.128|1.046 / 1.117|
|R off|9|1.127 / 1.623|1.022 / 1.105|1.027 / 1.069|
|R on|9|1.118 / 1.530|1.043 / 1.103|1.040 / 1.084|

**Probe overhead remains indeterminate.** Each cell fails the 1.2
write p99 ceiling. F off also fails ACK 1 p99. In the eight reversed
and repeated pairs, on/off CPU ranged from 0.98749 to 1.01465 and
write p99 from 0.67881 to 1.41437. No consistent >5% CPU or >20%
tail penalty was flagged. These ranges do not bound the causal cost.

### Uniform results in the retry alone

Across the 16 traced trial/name cohorts (11 tail, 1,010–1,013 rest
each), ranges of medians in ms were as follows.

| Metric | Tail | Rest |
|---|---:|---:|
|Lag|86.42–157.83|15.71–17.66|
|Intervening grants, count|10–19|1|
|Prior Pull|28.51–64.07|2.19–2.73|
|Prior project|5.54–10.48|0.41–0.50|
|Prior ACK|16.35–43.31|1.49–2.03|
|Uncovered|28.02–30.82|0.32–0.94|
|Delivering Pull|1.95–2.65|1.99–2.19|
|Delivering project|0.27–0.40|0.30–0.32|
|Delivering ACK|1.21–1.69|1.18–1.46|
|WINDOW64|481.79–532.79|497.80–502.35|

No strict lap or sweep occurred in the eligible retry windows. The
prior trial 5 full rotation did not recur. Earlier Pull and ACK
accounted for 51.89–68.85% of each U tail's total elapsed time.
Earlier plus own project accounted for 6.41–10.34%. The replicated
finding is queuing behind preceding grants. The uncovered interval
also merits explicit empty-poll and wakeup timing before proposing
a scheduling change. Keep the original defaults and adoption gates.

Validation used the tagged Go build, vet and history tests, the
focused offline Python suite and byte-for-byte report regeneration.
Repository mise check requires installing missing console packages
and separate services outside this offline task. The watcher, test
containers, socket volume and private build directory were removed.
