# How far to inspect after a grant?

## Plan at 3c87ba3, before scoring prefixes

Use only [#41](LANE_PROBE.md) scored enabled trials. Its aggregates
are known. Develop on 2/4/5/7 and validate once on 10/12/13/15
(first and last four complete pairs, both names together). Keep
clock failures. No fitting on validation. Expect stopping on the
second available shard to retain all signals but save too little.
Test stopping there or after 8, 16, 24, 32 or 48 additional pairs,
whichever comes first. Choose the smallest cap passing development
in every trial/name. If none qualifies, show 16 as a failed diagnostic
in validation. Always compare full and uncapped stop-two.

Require at least half the additional checks saved in each cohort,
[the original](DEMAND.md) 90% one and 75% two precision, 50% recall,
50% coverage separately for both U top 1% rankings (ACK lag and
pre-Pull), 90% next different and also 90% next in retained hints.
Require denominators. Report explicit tail lane inclusion separately.
Describe hot and uniform intervals by response time relative to the
scheduled 8 s H/U/H boundaries, including sparse opportunities and
drain separately. No phase or subsequent observation informs a scan.
A pass motivates a controlled experiment only.

In [_dense/delivery.go](_dense/delivery.go) full prefetch issues in
numeric order but selects cyclically. [_dense/spare.go](_dense/spare.go)
checks the remaining suffix once in cyclic order and appends successful
shards in that order. With selected shard j and Checked c, the suffix
is (j+d) mod 64 for d from 1 through c. Its last shard precedes the
original start. Verify every ordered Other offset and require zero
unknowns. Thus the prefix is exact conditional on unchanged observations.

## Development choice

All eight cohorts passed at 8, 16, 24 and 32 (47,380 / 81,979 /
116,210 / 150,398 checks, identical 3,215 signals). At 48, five
passed with 218,549 checks and 3,232 signals. Freeze **8** for
validation. Check clustering by selected shard and second offset,
and show sparse one-second bins (one to five opportunities) as
additional diagnostics after seeing equal counts. Keep all gates.

## Decision

**Test eight checks as a wake signal only.** It passed all 16
trial/name screens. Keep serial delivery and the probe off. The cap
lost 3,290 full signals and often omitted the delayed lane. There is
little margin over 50% recall in some trials. A controlled comparison
needs the full probe and off controls, new shard layouts and sparse
bursts, measuring actual wake misses, write and ACK tails, conflicts,
CPU, replay and durable audits under the original guards. A helper
must still acquire its own tracked grant and validate its prefix.

| Split | Rule | Extra pairs | Signals / two opportunities | Next in hints | ACK / pre reached | ACK / pre explicitly hinted | All gates |
|---|---|---:|---:|---:|---:|---:|---:|
| Development | full |474232|4758/4924|4744|88/88|88/88|0/8|
| Development | stop at two |273123|4758/4924|4744|88/88|88/88|2/8|
| Development | cap 8 |47380|3215/4924|3215|84/84|44/44|8/8|
| Validation | full |470214|4413/4635|4413|88/88|88/88|0/8|
| Validation | stop at two |301618|4413/4635|4413|88/88|88/88|0/8|
| Validation | cap 8 |50710|2666/4635|2666|88/88|14/12|8/8|

Each tail column gives two counts, each out of 88 (11 per name per
trial). For all rows every signal had at least two observed other
lanes and a following client call returning a different shard.
Both precision tests and next-different were thus 100%. All three
rules passed detection in every cohort. Stop at two preserves the
boolean by construction. It retains just the first two hits, enough
here to match the full set on these metrics. It saved only 39.1%
overall (574,741 vs 944,446). Cap 8 saved 89.6% (98,090 checks),
88.79–91.49% by cohort. Recall ranged from 53.25–78.19% in
development and 53.75–62.63% in validation. A correct next prediction
conditional on signaling says nothing about missed turns.

Every cohort selected all 64 shards but second hits clustered at
offsets 2–3 or 37–63 in development and 2 or 20–63 in validation.
For trial 2 name 0 at return 1797231767600304793 ns, shard 12 had
hits 13 and 7 at distances 1 and 59. Cap 8 saw only 13 and stayed
silent even though the next call returned 13. Conversely in trials
12, 13 and 15 both names signaled during every tail wait but **none**
of those tails had their own lane among the retained hits during
that wait. Coverage requires only another shard signaling between
commit return inclusive and gateway Pull start exclusive. The two
rankings overlap and both names share writes.

### Concentration and missing evidence

H1 had zero two-lane opportunities in 8,004 grants. Drain had zero
in 18. Recall there is undefined. In H2 cap 8 reached 91/94 in
development (85 hits in trial 7, zero of three in trial 5) and
2/4 in validation (all four opportunities in trial 15). Full and
stop reached all 98. These intervals can include the previous phase's
backlog. U accounted for 9,461 opportunities, with 3,124/4,830 and
2,664/4,631 caught by cap 8. Across one-second bins aligned to
scheduled start per name, only six had one to five opportunities.
Full and stop reached 13/13. Cap 8 reached 6/9 and 2/4, missing two
development bins entirely. No evidence of reliable sparse coverage
or ability to split a single hot shard.

All 32,228 grants joined uniquely by name and first position, zero
unknown or pending. No spare data exist for empty calls. Of 6,841
gateway empties, 6,827 client empties appear (at most one shutdown gap per
cohort). No signal lacks a next response. Keep 1,388 nonpositive
pre-Pull spans out of positive wait labels. In-flight commits may
already be visible. Trial 4's 329 early wall starts invalidate clock
qualification. All 14 next mismatches and four uncovered tails per
ranking occurred there. As sensitivity only, excluding it leaves
5,219/8,379 cap hits versus 8,044 full, 154/154 reached per ranking
and 58 ACK / 56 pre explicitly hinted by cap 8. No monotonic Pull
join can be recovered.

The counts are exact for these successful inspections only. With
unchanged observations each additional pair here reads two ready
futures. The original 128 snapshot requests per scan remain. Missing
attempts (including retries) could add zero to 63 checks each, or
zero to eight under the cap. No finite total upper bound follows
without their count. Per-offset times are absent. The removed part
of the original elapsed inspection lies between zero and the entire
inspection time of grants shortened, summed to at most 458.787 ms
for stop and 729.080 ms for cap 8. These loose bounds include
scheduling. They do not bound the change in CPU or latency. Earlier
commit submission or an active helper can change the observations,
contention and next selections. No counterfactual speedup is measured.

## Offline reproduction

Plan c800646, choice b39015d. From this directory with stock Python
and the saved log (`raw/profile-lanes.log`) and adjacent monitor run

```bash
set -eo pipefail
python3 -B -m unittest lane_cutoff_test lane_probe_test demand_test subscriber_test rotation_test event_timing_test settled_test history_test variance_test
python3 -B lane_probe.py raw/profile-lanes.log | cmp - raw/lanes-report.log
for split in development validation; do
  python3 -B lane_cutoff.py "$split" | grep -E '^(LANES |OBS |PREFIX |FIRST_LOSS |TOTAL |CHOOSE )'
done
```

The original campaign checks run across the file. Only the requested
split contributes prefix scores. LANES lists selected shards and
second offsets, OBS counts returned empties and nonpositive waits.
PREFIX gives trial, name and policy (numeric caps also stop at two).
Missing counter keys mean zero. Detection includes the next-match
gate and passed adds cost. FIRST_LOSS shows return ns, selection,
retained hits, full hits and next shard. TOTAL sums cohorts.
All 46 tests passed and the original report reproduced byte for
byte. No new load or full mise check under offline service restrictions.
