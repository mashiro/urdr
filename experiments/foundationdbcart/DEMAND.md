# Can the subscriber recognize spare work?

## Plan frozen before scoring at 2b6642f

[Rotation](ROTATION.md) shows serial grants in front of slow events.
[Two Apps](SUBSCRIBER.md) improved uniform lag but increased empty
polls 2.42x and often regressed writes. Test for a useful wake signal
before changing code. Keep the first four complete #39 pairs for
development and the last four for validation (both histories and
orders, including trial 9). No random event split, tuning on validation,
dropping rejected runs or mixing names. Historical aggregate results
are already public. This is a retrospective screen.

At each serial client nonempty return, before SQL, predict work for a
second App of that name. Try consecutive hits (2 or 4), the last two
or four hits all on distinct lanes, and two distinct hits with current
oldest record age at least one empty wait (30 ms). Reset on empty.
Compare always waking on a hit. Also try a one-hit age rule to catch
the first response after idle. No phase, load, future outcome, other
App, grant duration or commit data as features. Test all decisions,
including drain. Do not replay a fictional helper as though its pulls
could leave the queue unchanged.

Score against other lanes already waiting at that instant. Count
distinct lanes with at least one observed successful commit return by
then and no grant yet started for that event. This conservative label
omits in-flight commits. One spare lane can race the next primary
Pull after SQL and ACK. Predict **two or more** spare lanes (a turn
each) on at least 75% of signals, and at least one on 90%, while
covering at least half of all two-spare opportunities per trial/name.
The 3:1 useful-to-thin and 9:1 work-to-empty targets allow some
speculation while screening out routine races. Require both names in
every validation trial, also report each development failure.
Measure whether signals precede at least half of the slowest 1% of U
events during their positive pre-Pull wait in each cohort, on another
lane. Require this too, to avoid waking too late. A pass warrants a
live test only. Report the best tradeoffs even on rejection.

Cross-check on actual always-two traces. At each secondary start
predict using only the primary's completed Pull history strictly
before it. Report actual secondary hits and misses conditional on
the rule. These are selected opportunities with feedback, not the
counterfactual cost or latency of a sleeping helper. Keep original
clock rejections visible. Existing logs lack monotonic Pull timestamps.
If justified, test private changes under the same offline guards,
fixed direct full-prefetch HUH protocol and adoption gates as #39.

## Development extension before opening validation

None of the seven rules passed a development cohort. However, two
different consecutive lanes caught all development tails while
losing precision. Check the position within a streak. The second
and third responses with a lane change were almost always useful
but together missed over half the two-spare turns. Explore caps
4 through 7 on the development set only. Respectively 6, 8, 4 and
0 of 8 cohorts passed. Freeze **early5**, a change from the last
lane on hits 2 through 5 after an empty or startup, as one further
candidate with identical gates. Report the development sweep and
test only the chosen cap alongside the original rules in validation.
Long uninterrupted runs can leave a helper asleep after a miss.
Do not relax coverage for those runs.

## Decision

**Keep one App. No rule qualified for a live trial.** The bounded
window found real backlog early but missed new arrivals deep in
the longest uninterrupted run. The unbounded two-lane rule covered
the tails but signaled even as work ran out. No change to the public
contract, direct writes, full prefetch, scheduling or durable state.

Validation ranges below span eight trial/name combinations from
serial trials 9, 11, 14 and 16. Each row compares the same turns.
Precision is the fraction of signals with at least one or two spare
lanes. Recall is the fraction of all two-spare turns signaled.
Tail counts are out of 11 per name. The names share the same writes.

| Rule | One precision % | Two precision % | Recall % | Tail | Passed |
|---|---:|---:|---:|---:|---:|
| any |39.8–41.9|27.4–31.1|100|11|0/8|
| run2 |43.2–47.4|27.7–34.1|80.8–86.9|11|0/8|
| run4 |54.0–62.4|26.1–40.8|42.3–60.6|11|0/8|
| diff2 |77.9–82.3|49.9–60.1|80.8–86.9|11|0/8|
| diff4 |71.1–78.4|34.4–51.3|42.3–60.6|11|0/8|
| old |10.9–33.7|6.9–31.0|5.2–28.7|1–11|0/8|
| diffOld |27.7–75.9|15.2–68.6|3.0–27.9|0–11|0/8|
| early5 |99.0–100|77.4–91.5|47.2–63.0|0–11|6/8|

Trial 9 reached 290/608 and 284/602 two-spare turns with early5.
It caught 1/11 and 0/11 tails, versus 6/11 for both names in trial
11 and all tails in 14 and 16. In a follow-up check, 21 of trial
9's 22 tails had a last early5 signal **467–676 ms before** their
observed commit in the same run. A helper could still be active
then. A single empty response would park it without another wake
until the primary resets. The serial log cannot tell which happens.
The coverage failure concerns fresh wake opportunities. It does
not establish a latency regression.

In validation trials 10, 12, 13 and 15, worker 1 returned empty on
4,056/13,322 completed calls overall (30.4%) and 548/1,896 with
early5 active at entry (28.9%). As a follow-up, restrict to calls
immediately following that worker's own empty response and pause.
The counts become 936/4,049 (23.1%) and 22/164 (13.4%). Only 142
of 3,113 actual hits after a pause coincided with the hint. These
pooled counts describe simultaneous activity. Worker 1 can drain
the queue itself, the signal can age between returns and the
30 ms timer differs from an immediate wake. Do not scale the
empty count or CPU by the selected fraction.

The [gateway](_dense/delivery.go) issues all snapshot Gets but
stops examining lanes at the first selection. The [client](../../cluster_client.go)
receives records for one grant. Reconstruct age from the oldest
RecordedMicros in that response, grouping by shared batch boundaries
only to recover membership. Neither the other counters nor their
availability at that read version appear in the log. For a future
study, record an additional available lane at the same snapshot
in a private probe and measure the cost of examining outstanding
futures. A hint cannot authorize delivery or divide a hot lane.
Keep tracked grant reads, ordered prefix validation and ACK fencing
as required by the [design](../../docs/FDB_DESIGN.md#delivery-and-fairness).

## Offline reproduction

From this directory with stock Python and assertions enabled, use
the saved rotation (`raw/profile-rotation.log`) and
subscriber (`raw/profile-subscriber.log`) trials. The initial plan
is 2a38e48 and the development extension is 35173fd.

```bash
set -eo pipefail
python3 -B -m unittest demand_test subscriber_test rotation_test event_timing_test settled_test history_test variance_test
python3 -B rotation.py raw/profile-rotation.log | cmp - raw/rotation-new.log
python3 -B subscriber.py raw/profile-subscriber.log | cmp - raw/subscriber-report.log
python3 -B demand.py raw/profile-subscriber.log development | cmp - raw/demand-dev.log
python3 -B demand.py raw/profile-subscriber.log validation | cmp - raw/demand-validation.log
```

Development (`raw/demand-dev.log`) · Validation (`raw/demand-validation.log`).
SERIAL gives name, rule, signals, one or more spare, two or more
spare, all two-spare opportunities, tails reached, tail size and
pass. TAIL gives name, lane, signed pre-Pull ns and last early5
return minus commit in ns in the same run before delivery, or none.
SECOND gives name, rule, hits and misses, then hits and misses
after a miss. Include only observed responses. The subscriber report
checks shutdown gaps and the original replay and audit totals.

All 38 tests passed and all four reports reproduced byte for byte.
Keep trial 3's 193 negative wall starts and monotonic scheduled
latency discrepancy in the development log. Wall time orders the
historical observations, with strict earlier returns for worker 1
features. No correction, exclusion or synthesized monotonic Pull
clock. The original stability failures still apply. There is no new
binary, race run, Docker load, database audit or candidate performance
claim. The full mise check would invoke npm ci for absent console
dependencies and separate services outside this offline analysis.
