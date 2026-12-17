# Offline audit of the tuned cart experiment

## Predictions and clarified scope

1. For the two tuned r1 stages with four database hosts and two gateways at 256 VUs the same-window Pearson correlation of mean CommitDecision time with the largest host mean write time rounds to 0.96. Reject that numerical claim if the independently paired observations disagree. A durable log bottleneck should track log hosts, survive dropping a stage or extremes and outperform adjacent windows. Comparable non-log signals or weak within-stage association weaken that explanation. Look for reversals at 128 VUs.
2. If each retry explains one excess SQL receipt, the cumulative differences and interval increments should match. Reject that mapping on a mismatch or a retry path without a new receipt. Check deduplication and sampling order before interpreting the gap.

## Verdict

**The original r1 claim reproduces at r = 0.95832.** The source analysis
pools 18 individual windows across two visits without averaging by ordinal.
The earlier audit misidentified a similar correlation across nine ordinal
means as the original result. The source filter and the reconstructed
per-second I/O series resolve both the scope and window convention.

| r1 at 256 VUs | Windows | All hosts | Log hosts B, D | Other hosts A, C |
|---|---:|---:|---:|---:|
| Both visits, all intervals | 18 | .95832 | .98502 | .87642 |
| Drop first interval of each visit | 16 | .87205 | .95636 | .69575 |
| Drop first two of each visit | 14 | .53293 | .85750 | −.09955 |

The ramp contributes heavily to the all-host association. After removing
it, the two visits separately give .929 and .580 across all hosts and
.929 and .847 on log hosts (seven windows each). Shifting disk windows
by −1/+1 second gives .955/.954 across all 18 and .509/.479 after the
two exclusions per visit. Ack tracks commits at .992 and .972 for these
same subsets. The stronger remaining log-host association supports a
shared write-path delay. Both log hosts also run storage. These short
series cannot establish the cause of the delay or a node-count effect.

The interrupted audit has **27 more distinct SQL receipts than counted
gateway events**. The recovery coincides with 28 transaction retries.
The measurements reject a one-to-one mapping. They cannot tell us which
decisions, if any, committed with an ambiguous result.

## Reproduction

From this directory at the audit revision (experiment source at
`f729ad9`), use Python 3.10+ and a locally installed DuckDB CLI. Point
`PRIMARY` to the local 24-record directory containing
`commit-intervals.csv`. Keep the original sibling tuned directories in
place. No deployment, database server, package download or credentials
are needed. Keep Python assertions enabled.

```sh
python3 -B -m unittest offline_test
python3 -B offline.py "$PRIMARY"
```

Optionally pass the local per-second reference CSV as the second argument
(`python3 -B offline.py "$PRIMARY" "$IO_CSV"`). All 6,542 complete
host-second records match exactly for operations, write time, busy time
and weighted I/O time. The four initial rows lack a preceding observation.
The original analysis script was inspected only. Running it would replace
the interval CSV.

The script checks the saved audits and reads only measurements. It uses
DuckDB in read-only mode with one thread, no startup script and external
access disabled. The first output describes the full run. The smaller
comparison uses the eight-record archive. Counts below refer to these
local snapshots. The directory names and machine identities are omitted.

### Pairing and clocks

- The full run has four configurations. Each starts with 40 s at 128 VUs,
  then five 60 s stages at 128, 256, 32, 256 and 128 VUs. Use consecutive
  snapshot pairs starting with `before`, ending at most 60 s after that snapshot. Exclude warmups, 32 VUs, the drain and late tenth
  samples. Nine intervals remain per stage. They span about 55 s of load.
  The first boundary precedes the generator timestamp by 0.42–0.44 s.
- Pool gateway deltas in cumulative nanoseconds divided by pooled completed
  calls, then convert to ms. Weight windows equally for Pearson r. The
  72 keys, four RPC means and FDB commit probes match the CSV to rounding.
  Sampled CommitDecision spans grouped by end time give r = 0.995 with
  the counter means at 256 (10,564 spans), 0.985 at 128 (10,082 spans).
  Sampling and requests crossing boundaries prevent exact agreement.
- Join each sample to its numbered FDB status. The controller timestamp
  minus snapshot time ranges from −0.55 to +0.49 s at integer-second
  precision. The snapshot timestamps precede sequential HTTP and SQL
  reads, then status collection. This measures apparent alignment,
  including collection delay and clock differences. It cannot certify
  synchronization. Use epoch seconds throughout.
- For each whole NVMe device series divide successive counter differences
  by elapsed seconds at the original timestamps. Assign the resulting
  rates to the rounded epoch second of the later sample. Take the maximum
  of each metric per host and second separately, dropping incomplete
  records. For the 5.43–6.40 s windows include rounded times strictly
  after the lower snapshot and up to and including the upper one.
- Per host, compute 1,000 × mean(write operation time rate) divided by
  max(1, mean(write operations per second)). Take the maximum across all
  monitored DB hosts, including the idle fourth host in r3, as in the
  source. The log-only comparison uses status membership. This host-wide
  measure includes other work and cannot isolate log flush time.
  All four I/O maxima match all 72 CSV rows at five decimal places.

## Separate comparison across all configurations

| Pairing at 256 VUs | n | Host max | Log host max |
|---|---:|---:|---:|
| Individual windows | 72 | .702 | .844 |
| Mean across stages at each ordinal | 9 | .95828 | .974 |
| Same ordinal means, intervals 3–9 | 7 | −.013 | .685 |
| Mean within each stage | 8 | .275 | .762 |
| Subtract each stage's means | 72 | .842 | .891 |
| Individual intervals 3–9 | 56 | .374 | .720 |
| Drop four highest and four lowest commit means | 64 | .658 | .855 |
| Only FDB data state healthy | 42 | .784 | .894 |

The first three ordinal means move from 10.73 to 22.71 to 39.44 ms
for commits and 1.69 to 5.11 to 10.12 ms for writes. Averaging suppresses
differences between configurations. The near match to r1 disappears
when removing the ramp. Dropping one stage at a time gives .682–.784
for all hosts and .832–.869 for log hosts. Shifting disk boundaries by
−1/+1 s gives .692/.710 for all hosts. Using the previous/next interval
within each stage gives .315/.484 (log hosts .444/.621, 64 pairs each).
This favors contemporaneous association. Serial dependence, repeated
configurations and closed-loop load preclude treating 72 points as
independent trials.

## Which hosts were slow?

The launcher uses the same rank for the host metric label and hexadecimal
FDB machine ID. A–D denote the four ranks in ascending order. Roles were
stable in all 269 primary status files. All configurations used double
redundancy. Each letter in a timeline is the host with the largest mean
write time in one successive window. The slash separates first and second
visits at that load.

| Run | Build / gateways | Storage | Log | Commit proxy | GRV proxy | Resolver | Status count |
|---|---|---|---|---|---|---|---:|
| r0 | base / 2 | ABCD | AC | BC | D | A | 67 |
| r1 | tuned / 2 | ABCD | BD | BC | A | D | 69 |
| r2 | tuned / 1 | ABCD | AB | AC | D | B | 65 |
| r3 | tuned / 2 | ABC | ABC | B | A | C | 68 |

| Run | 256 timeline | 256 commit ms | 128 timeline | 128 commit ms | 128 AddItem/s | 128 p95 ms |
|---|---|---:|---|---:|---:|---:|
| r0 | ACCAAAADD / BDDDDDDDB | 28.08 / 20.09 | BCABAAAAA / DDDDDDDDD | 16.10 / 9.44 | 4025 / 4699 | 63.41 / 34.81 |
| r1 | ABBBBBBBB / CABACBBCB | 28.54 / 27.08 | CCDCBBBBC / AAAAAAAAA | 15.28 / 9.77 | 4654 / 5351 | 55.11 / 30.50 |
| r2 | CCAAABBBB / CBBBBBBBB | 26.19 / 33.75 | CBBBBBCBB / CBBBBDBBB | 17.51 / 15.93 | 3702 / 3759 | 76.09 / 53.68 |
| r3 | BBBBBBCCC / BBABBAAAA | 41.16 / 41.80 | ABBCBCBBB / BBBBBBBBB | 19.24 / 28.33 | 4053 / 3023 | 59.31 / 59.40 |

Commit times average the nine window means. AddItem figures use the
full generator stage. On four hosts, log hosts won 34/54 windows at
256 and 26/54 at 128. Correlations with log versus non-log maxima were
.896 versus .022 at 256 and .843 versus −.332 at 128. All log hosts
also served storage. In r3 every host ran a log, with only one commit
proxy. Even the matched tuned two-gateway comparison changes role
placement, run order and prior disk activity. Neither the effect of
adding a machine nor the effect of tuning alone is identified.

At 128, pooled r is .440 for all hosts and .876 for log hosts. Omitting
the first two windows gives .271 and .850. Two counterexamples matter.

- In the second r0 visit, D ran storage and the GRV proxy. In window 3
  it reached 10.41 ms while the log hosts stayed near 0.94 ms and commits
  took 7.76 ms. The second r1 visit likewise had a non-log winner throughout.
- During the second r3 visit, B stayed around 9.76–11.74 ms while commits
  fell from 37.23 to 25.87 ms. Within-stage r was −.117. Even the slowest
  log host fails to explain variation over this narrow range.

Ack shares the write path and tracks commits (.992 at 256, .997 at 128).
At 256 the point commit probe is weaker (.460), LookupDecision and
ReadHistory move oppositely (−.304 and −.393). This weakens a uniform
RPC slowdown explanation. Storage background work, queueing, proxy
contention, replication traffic and feedback from falling request rates
remain plausible. Filtering out repartitioning still leaves association.
Separating mechanisms would require per-role waits and matched placement
with controlled write capacity.

## Interrupted series and receipt accounting

All 55 saved records across four series pass the receipt, unit and total
checks with zero reported retries at their final snapshots. The 10- and
13-record partial series lack local telemetry databases. The eight-record
series has two four-host stages per load across base and tuned, in a
different order from the full run (32, 128, 256 after warmup). Its 18
windows per load give host/log r of .935/.935 at 256 and .992/.993 at
128. Keep those separate. One additional directory has no saved series.

The 13-record series ends after the three-host warmup with 165,372
receipts and matching gateway events. Its following 32 VU stage passed
358,183 generator checks with zero failures. The audit raised before
the JSONL append. The measurement lines in the run log and adjacent FDB
statuses preserve the following evidence.

- Just before load, generation 4 showed ABC fully recovered. At about
  +13 s through +57 s, five statuses showed generation 6, only A and C,
  each with two log entries, storage and commit proxy. The first status
  was incomplete. Reported additional zone failures tolerated without
  data loss fell from one to zero. Data state returned to healthy in the
  last sample while recovery still said all logs recruited. This bounds
  the observed transition without establishing why B disappeared.
- SQL counted 292,479 positions and the same progress, 265,821 item rows
  and units and zero mismatched totals. Gateways counted 146,230 and
  146,222 events, zero conflicts and 14 retries each. The stage therefore
  added 127,107 SQL positions versus 127,080 counted events. The gap is
  27. There is no saved per-interval gateway series for that failed audit.

In `_trial/main.go`, apply deduplicates by position and increments received
and totals only for fresh rows. Redelivery of the same position cannot
explain an excess. In `_trial/service.go`, transact counts every callback
re-entry across reads, Pull, Ack and decisions. CommitDecision writes
the outcome and event in one transaction. Only a new accepted decision
with a successful versionstamp future increments the in-memory events
counter. If a commit succeeds but its result is uncertain, a retry may
read the prior outcome and return without a fresh stamp. SQL could then
count a position missed by the counter. A stamp error after commit is
another possible path. Neither path was directly observed.

The 28 retries do not establish 27 ambiguous commits plus one other retry.
The failed stage lacks transaction errors, per-method retries, durable
outcome-to-receipt joins and a later counter reconciliation. Sequential
snapshots, a process restart or outstanding work cannot be excluded by
these aggregates. `spot.py` polls up to 30 times and then compares a
separate SQL query. The failed equality is real evidence of a counter
discrepancy. It proves neither duplicate business effects nor lost events.
A decisive check would compare unique durable log positions and outcomes
to receipts after drain, with per-attempt results and process lifetimes.
