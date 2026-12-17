# Scheduled write tails in saved subscriber trials

## Before computing at 4e0ccb4

Use completed scored arms only. Preserve log, trial, template, mode and
layout. Rank monotonic scheduled durations within trial and separately
within H and U by descending ns then slot ascending. Compare the first
ceil(n/100) with the remainder. Keep signed wall components, early sends,
skew and unsent counts. Use nearest-rank p99 in integer microseconds as
in the harness. Compare original blocks including reversals. Show repeated
cell ranges. Never pool requests across trials.

1. Predict a majority of H tail requests retried and a majority of H tail
   elapsed time spent **after** the first commit result through the final
   commit result. Reject each generalization on one traced miss. Expect
   U tails to spend over half in the first attempt, same rejection rule.
2. Predict every whole-arm p99 increase in traced comparisons disappears
   when subtracting those extra rounds on each ID and re-ranking both
   arms with unchanged denominators. Reject on any residual increase.
   Count crossings at the control p99 and how many would have to fall
   back to it. Test sensitivity to removing just one crossing and compare
   with removing the first attempt. Check actual no-conflict p99 too.
   These are accounting tests only. A failed first attempt is no
   substitute for a success. No causal or adoption inference.

## Findings

Reject all three majority rules and the retry-only explanation.
In [#45](PULL_PAIR.md) single and pair medians across eight trial
p99s were 12,068 and 11,418.5 µs. Those medians compare different
order statistics. The median **paired difference** was +779 µs.
H worsened in exactly the five blocks where whole-arm p99 worsened.
U worsened in 1, 3, 4 and 5. No traced U command in any campaign
encountered a 1020. A policy win cannot be inferred from the arm medians.

### Evidence and timing

Use raw/profile-NAME.log. Keep F and R restored templates separate.
Numbers below cover completed scored arms only (3,072 offers each),
including untraced controls for totals. Clock is maximum absolute
difference in ns between wall and monotonic scheduled durations on
traced successes. Conflicts count failed command commits, not distinct
commands or subscriber transactions.

| NAME | completed / traced | OK | late / busy unsent | conflicts | clock |
|---|---:|---:|---:|---:|---:|
| [event](EVENT_TIMING.md) |5 / 3|15350|10 / 0|255|766736|
| [rotation](ROTATION.md) |16 / 8|49118|34 / 0|365|1507111|
| [subscriber](SUBSCRIBER.md) |16 / 16|49139|13 / 0|638|1566028|
| [lanes](LANE_PROBE.md) |16 / 16|49124|24 / 4|2311|1949778|
| [wake](WAKE.md) |16 / 16|49122|30 / 0|1356|1713736|
| [pullpair](PULL_PAIR.md) |16 / 16|49125|27 / 0|399|3518945|

#38 event stopped in trial 6, event-repeat in trial 1. Trial 1 of
event failed the timing gate. Keep unpaired trial 5 for description.
The rotation rerun and event have EVENTS only with tracing enabled.
[#40](DEMAND.md), [#42](LANE_CUTOFF.md) and [#44](MULTI_GRANT.md)
reuse prior observations. They add no independent writes. Retain
193 early wall sends in subscriber trial 3, 329 in lanes 4, 119 and
58 in wake 2 and 7, plus two early subscriber timers in wake 2.
No wall repair. Component differences on the scale of skew are
especially uncertain. Unsent slots have due times only.

Within each trial use EVENTS stream ID, checking final position,
both deliveries, slot coverage, 1020 sequence, attempts, misses and
monotonic tails against ARM via [event_timing.py](event_timing.py).
Never join tentative positions or match commands across runs.
Partition wall duration into due to Execute, Execute to first callback,
first mutation preparation, first submit to observed commit result,
all retry gaps, later attempts and final return to Execute completion.
Extra = gaps + later attempts. The alternative #38 charge is gaps +
failed attempts, retaining the successful attempt instead of the first.
The signed wall sum differs from monotonic elapsed by skew. Subtract
observed intervals from monotonic ns before ranking. Neither convention
identifies the true time without conflicts.

### Tail vs ordinary successes

Each cell below is a median of trial percentages. Retry is the fraction
of commands with at least one conflict. Extra, first and pre are shares
of cohort monotonic time. First includes preparation and commit observation.
Pre runs from Execute to callback entry. H combines both concentrated
phases including scheduled cold bursts on stride. U is slots 1024–2047.
H0 retains only conflict-free members of the original H tail, omitting
empty subsets. Counts in the last column are trials above 50% for H
retry, H extra and U first respectively.

| Source | H retry tail / body | H extra tail / body | H0 pre / first | U first tail / body | U pre tail / body | majorities |
|---|---:|---:|---:|---:|---:|---:|
|event|47.6 / 0.25|48.5 / 0.43|42.4 / 50.9|52.9 / 51.2|38.7 / 35.3|1 / 1 / 3|
|rotation|66.7 / 0.15|41.7 / 0.28|45.8 / 49.3|45.0 / 47.3|46.5 / 35.4|5 / 3 / 1|
|subscriber|81.0 / 0.39|54.6 / 0.75|42.6 / 53.5|56.1 / 50.1|38.3 / 34.8|13 / 10 / 11|
|lanes|61.9 / 0.10|49.9 / 0.15|43.5 / 51.6|41.2 / 47.6|52.5 / 35.9|9 / 8 / 5|
|wake|90.5 / 0.96|75.5 / 2.29|37.4 / 56.3|52.1 / 50.5|40.7 / 34.4|13 / 11 / 10|
|pullpair|50.0 / 0.20|43.9 / 0.32|44.3 / 50.7|48.2 / 47.2|45.8 / 34.7|8 / 6 / 5|

H0 exists in 2, 8, 16, 13, 10 and 16 trials respectively.
The lanes F0 outlier alone had 1,412 conflicts and all four busy misses.
Its p99 was 1,466,502 µs against 11,156–14,560 in the three other
F0 repeats. Even wake R2 ranged from 8,629 to 59,254 µs.

### Paired checks

Original block numbers, always treatment minus control regardless of
order. Remaining counts positive differences among originally worse
blocks after subtracting extra on **both** sides. Clean re-ranks only
commands without conflicts, changing sample size and selection.

| Comparison | Worse | Improved | Remaining / clean worse |
|---|---|---|---|
|event trace on vs off|2|1|unknown|
|rotation trace on vs off|1,3,4,7,8|2,5,6|unknown|
|subscriber two Apps vs one|1,2,3,4,6,7,8|5|7 / 6|
|lanes inspection vs off|2,4,7|1,3,5,6,8|3 / 3|
|wake full vs off|1|2,3,4|1 / 1|
|wake eight vs off|1,3|2,4|2 / 2|
|wake helper vs off|1,3,4|2|3 / 3|
|wake helper vs eight|1,2,4|3|3 / 2|
|pullpair two vs one|2,3,5,6,8|1,4,7|4 / 4|

Wake contrasts share arms. In helper vs eight block 2 the 8,629 µs
control cutoff had 31 treatment exceedances. One retry crossing
removed on the treatment side alone lowered 8,680 to 8,501. Removing
all extra on both sides still left +16 µs. This is a rank effect.

### #45 detail

A = adjacent, S = stride 17 with sparse cold bursts. Each arrow goes
from single to pair. Retry IDs and 1020 counts cover all successes.
All durations are µs. Last three columns are paired p99 differences
after removing extra, removing first instead, or selecting clean IDs.

|Block|p99|Retry IDs|1020s|Unsent|H Δ|U Δ|−extra|−first|clean|
|---|---|---|---|---|---:|---:|---:|---:|---:|
|1 FA|18628→10023|39→10|61→10|5→0|-18007|1002|-3290|-7277|-1511|
|2 RS|9158→11875|4→17|4→27|0→0|5036|-793|2320|1863|1104|
|3 RA|8313→12976|0→26|0→36|0→2|7390|24|3121|3401|1612|
|4 FS|12217→10962|22→21|34→24|0→4|-3025|301|-22|1067|17|
|5 FS|12491→16472|25→36|38→55|0→0|7769|1151|608|2625|355|
|6 RA|7565→8525|4→6|5→9|6→0|1703|-1032|849|583|914|
|7 RS|11919→8917|12→5|16→7|2→0|-3524|-1533|-2835|-1774|-2724|
|8 FA|13254→13852|12→32|18→55|4→4|8092|-8555|-2231|275|-1697|

The effect changed direction between repeats in FA, FS and RS. RA worsened both
times but pair ranged from 8,525 to 12,976. Median H tail extra
share went from 51→50% in FA, 69→56% in FS, 21→38% in RS and
6→41% in RA. Two repeats per cell cannot establish stability.

At the single cutoff each pair arm permits 30 strictly higher
durations. Count crossings when removing extra from a treatment ID
brings its integer µs to or below that cutoff. Need is the minimum
number that must fall. One changes only one such ID. The final two
columns re-rank both arms with pre or #38 failed-plus-gap time removed.

|Block|Above|Of which clean|Need|Crossings|One p99|−pre Δ|−failed/gaps Δ|
|---|---:|---:|---:|---:|---:|---:|---:|
|2|55|40|25|6|11875|2173|1167|
|3|75|51|45|13|12976|3293|3701|
|5|42|15|12|23|14301|4076|503|
|6|50|44|20|4|8487|838|849|
|8|32|9|2|18|13569|3278|-1942|

In 2, 3 and 6 even clean exceedances alone exceeded the allowance.
In 5 enough crossings exist against the fixed cutoff, yet the control
also improves when re-ranked. In 8 retries plausibly move the boundary
but the +598 µs difference is comparable with observed clock skew.
No single crossing reverses a #45 loss. Component deletions select
different ranks and their changes cannot be added.

### Next measurement

Prioritize Execute to callback and first commit observation together
on conflict-free H, retaining U as a check. In #45 H0 median trial
shares were 44% pre, 12% preparation and 39% commit observation.
Even after removing first and extra together, blocks 2, 3, 5 and 6
retained +668, +1317, +535 and +244 µs. Split pre at request handling,
initial state reads and transaction entry, and record monotonic submit,
commit completion and goroutine resume. Reject a repeatable initial
path penalty if clean H p99 and these intervals do not increase together
in both orders on stable repeats per template and layout. Track 1020
gaps separately where crossings suffice. Reject a retry-only explanation
if clean exceedances alone exceed the rank allowance.

These logs cannot identify the conflicting writer, distinguish scheduler
delay from database or transport time, isolate OnError inside gaps,
or assign subscriber CPU to individual writes. A 1020 says a command
commit conflicted. It does not implicate a Pull. Keep the original
clock, stability, load and adoption failures. No production change.

## Reproduce offline

From this directory with standard-library Python and assertions enabled.

```sh
python3 -B -m unittest write_tail_test event_timing_test rotation_test subscriber_test demand_test lane_probe_test lane_cutoff_test wake_test multi_grant_test pull_pair_test
python3 -B write_tail.py
```

ARM gives OK, late, busy, conflicts and p99. CLOCK gives early sends
and max skew ns. COUNTS gives successes, retry IDs and conflicts.
PART gives n, retry IDs, conflicts, retry %, extra %, first %, seven
component shares in the order above, median µs and retry histogram.
A is whole arm in output. Suffix 0 selects clean cohort members.
SUMMARY gives trial count, counts over half and medians for retry,
extra, first and pre. STRATUM gives count and medians per template
and mode. CELL gives p99 min, median, max and repeats. MODE and BOTH
give trial medians by mode and across #45 layouts. PAIR gives original
p99s and difference. P99 and DELTA use observed, minus extra, minus
first, clean, minus pre, minus failed/gaps and minus the sum of first and extra. DELTA appends above, crossings, need, one and clean above.
