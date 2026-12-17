# Spare lanes at selection, plan frozen at e72bdeb

Predict that two available other shards among already issued full snapshot
reads, examined after prefix validation at a fixed grant clock, will pass
[the history study](DEMAND.md) in every enabled trial/name. Also score
one spare without changing the primary rule. Require 90% one and 75%
two spare precision at client return against observed committed events
still awaiting Pull, half of two-spare turns and half of the slowest 1%
of U ACKs reached on another lane during positive pre-Pull wait.
Reject on any miss. Separately rank by pre-Pull wait itself, count next
client Pull hits on another shard and exact hinted shard matches.
Predict at least 90% next-call other-shard hits after two signals' worth
of spare work (two shards in one observation), excluding final calls.

Never wait for an unresolved future. Count unknowns, inspected pairs,
elapsed inspection and ready Get time. Measure issue and selection to
response as proxies only. Hints have no authority. No helper runs.

Repeat [subscriber](SUBSCRIBER.md) with one App throughout, both arms
traced, 0 off and 1 on through warm and score. Use the same eight reversed
pairs, F/R templates, settled timing, guards and audit. Reject negligible
cost on any extra unsent slots, worse scheduled write or either name's
ACK p95/p99 or over 5% more test CPU per pair. Report Pull, conflicts,
replay and durable audits too. Keep all settled stability and adaptive
adoption gates including missing layouts. No retries on pressure, no
replacement of failed trials and no adoption from observation alone.

## How to repeat

Plan 533073b, test binary sources d48cfdd. From this directory with the
existing shared host LOAD_LOCK, cached module tree, local Docker socket,
urdr-fdb748 and postgres:19.0 images, use fresh suffixes. Both wrappers
take the same lock through cleanup. All containers have network none,
pull never. The App uses loopback HTTP and the Gateway uses loopback FDB
in the same two-CPU test container. The one-CPU SQL container shares
only a socket volume. See [subscriber](SUBSCRIBER.md) for quotas, floor
checks, movement and timing gates. Require 13 GiB free on both disks to
leave 12 GiB, host memory free at least 15%, VM MemAvailable at least
1 GiB and full memory PSI avg10 below 5%. First require 60 sampled
seconds below 1% with no gap over four seconds within ten minutes.
Monitor about every three seconds thereafter. Stop on pressure without
retry. Short spikes between samples are invisible.

```sh
set -eo pipefail
test -f "$LOAD_LOCK"
python3 -B -m unittest lane_probe_test demand_test subscriber_test rotation_test event_timing_test settled_test history_test variance_test
python3 -B subscriber.py raw/profile-subscriber.log | cmp - raw/subscriber-report.log
python3 -B lock.py bash subscriber.sh fresh-race race >raw/fresh-race-wrapper.log 2>&1
python3 -B lock.py bash subscriber.sh fresh lanes >raw/fresh-wrapper.log 2>&1
python3 -B lane_probe.py raw/profile-fresh.log >raw/fresh-report.log
```

Both arms run direct full-prefetch YF2 at 128 slots/s, cap 64,
one App with two separate serial subscriber names. Restore stopped
empty F or seeded R databases before each trial. Run HUH with two
seconds per warm phase, eight per scored phase. No reset between
phases. Warm and score at server ages 50 and 63.25 s. Both arms use
the existing event and client instrumentation for score. Only 1
enables extra inspection through warm and score. It retains successful
samples in memory and dumps scored samples after replay and audit.
This comparison includes recording overhead.

The Gateway preserves the chosen tracked read, validated prefix and
unchanged grant. At the grant clock (expiry less lease) inspect only
the unexamined cyclic suffix. Earlier lanes skipped by the original
search are never reconsidered, including leases that expire during
selection. Count an unready pair as unknown without waiting. Use
non-panicking Get on ready futures only. Ignore malformed values,
inconsistent bounds, exhausted generations and wrong grant identities.
No new FDB requests, conflict keys or prefix reads. This cannot verify
the spare prefix. A fresh tracked selection is still mandatory. Reset
on every callback, publish only a committed nonempty response while
the context is live. Any additional local work can delay submission
or change contention. Losing attempts consume resources but supply no
observations. Hints never leave the experiment or change routing.

## Reading the report

Use the [subscriber](SUBSCRIBER.md) fields with PAIR now on/off.
COST gives test cgroup CPU µs including FDB, late, busy, command
conflicts and scheduled write p95/p99 µs. WORK separately gives
wall, test process, FDB and SQL µs over its census interval. DELIVERY
gives name, Pulls, empty, issued snapshot Gets, ordinary checked
pairs and p95/p99 µs for Pull, ACK RPC and recorded-to-ACK lag.
INSPECT gives name, grants, extra pairs, unknown including pending,
pending and summed ready Get and inspection ns. The four NS rows
give median/p95/p99/max per grant. GET measures both ready calls
including copying, INSPECT includes readiness and decoding, both
with monotonic durations. ISSUE and SELECT end at the App return,
using wall ns from just before issuing the snapshot reads and the
grant timestamp respectively. Neither timestamps FDB read-version
acquisition. They include commit and transport.

Join by subscriber and first event position, propagate membership
via the validated batch, and use every success for both names.
SIGNAL gives name, ranking (lag or pre), threshold, U tail size,
signals, one and two observed spare hits, all two-spare turns,
tails reached, signals with a following client call, next other-lane
hits, next hinted-lane hits, tails with their own lane explicitly
hinted during wait and pass. The next call includes empty results.
SLOW gives cart and position, signed pre-Pull ns, qualifying two-lane
signal count and earliest lead ns to Pull (zero when absent).
Observed work uses commit return through just before gateway Pull
entry. Commits in flight and races can disagree with a snapshot.
A different lane can be picked before a hinted lane. No other worker
acts on this information. It cannot divide a hot shard, move data,
survive loss of the single FDB cell or demonstrate parallel speedup.

## Decision

**Keep serial delivery and the probe off.** The two-spare rule passed
the diagnostic signal screen in 16/16 trial/name cohorts, including
the clock-rejected trial. Reject negligible cost. Reject qualification
for adoption. All four repeatability groups failed. These data support
a separate controlled wake experiment only.

Run (`raw/profile-lanes.log`) · monitor (`raw/profile-lanes.monitor`) ·
admission and cleanup (`raw/lanes-wrapper.log`) · report (`raw/lanes-report.log`).
Every status and movement check passed. Warm started at 50.03–50.08 s
and score at 63.15–63.30 s. Admission had 60.48 continuous quiet seconds.
Across 501 samples minimum host space was 23,615,124 KiB, minimum host
free memory 46%, minimum VM available 3,109,384 KiB and maximum full
memory PSI avg10 3.06%. Largest paired monitor gap was four seconds.

| Stage | Offered | OK | Late unsent | Busy unsent | Write conflicts |
|---|---:|---:|---:|---:|---:|
| Seed |40000|39957|43|0|0|
| Warm |12288|12285|3|0|307|
| Off |24576|24552|20|4|1670|
| On |24576|24572|4|0|641|

All 101,366 successes replayed with the original result and no additional
write attempt. FDB checks covered heads, history, contiguous log,
outcomes, subscriber progress and absence of active grants. The two SQL
projections reconciled 202,732 receipts and 405,464 units. All 49,124
scored successes matched both names. No command or delivery errors.

| Median trial statistic (delivery per trial/name) | Off | On |
|---|---:|---:|
| Test cgroup CPU s |12.734|12.822|
| Scheduled write p95 / p99 ms |6.213 / 12.949|5.871 / 9.932|
| Pull p95 / p99 ms |4.690 / 7.790|4.707 / 7.235|
| ACK RPC p95 / p99 ms |3.229 / 6.154|3.188 / 5.364|
| ACK lag p95 / p99 ms |46.014 / 88.603|39.203 / 72.450|

Across both names, Pulls went from 39,036 to 39,069, empty returns
from 6,748 to 6,841 and snapshot Gets from 4,996,608 to 5,000,832
(128 per scan throughout). Ordinary checked pairs were 1,551,286
and 1,555,970. Enabled grants checked another 944,446 pairs over
32,228 grants, none pending or invalid. Ready Get calls took 317.57 ms
summed, within 747.00 ms inspection. Per-grant median/p95/p99 were
1.69/24.33/37.75 µs for Get and 4.63/54.21/86.79 µs for inspection.
These are elapsed times, including scheduling.

Pairs 2, 4, 6 and 7 violated at least one cost gate. Pair 2 missed
three more slots. CPU grew 18.6% and 7.8% in pairs 4 and 7. Write
p99 on/off ranged from 0.00674 to 7.44514. Trial 1 alone had 1,412
conflicts and 1,466.5 ms write p99. Even F1 ranged from 9.8 to 83.1 ms.
No attribution to the probe from these changes. Trial 4 had 329 wall
starts before scheduled time. The largest absolute wall versus monotonic
scheduled duration difference across trials was 1.950 ms. Keep all
records and reject clock qualification. Monotonic write measurements
cannot repair the wall-clock joins. Missing steady layouts, unchanged
Gets per scan, unstable tails and clock rejection preclude adoption.

### Availability at response

Two-spare signals occurred on 9,171 of 9,559 observed two-spare turns
(92.48–98.66% recall per cohort). Every signal had two observed spare
lanes or more at return. All 9,171 next calls obtained another lane,
9,157 within the hinted set. All 14 mismatches were in trial 4.
The one-spare rule covered all opportunities but found two on only
9,559/12,783 signals and passed just 4/16 cohorts. The two-spare rule
reached 176/176 slowest U ACK observations and 176/176 longest U
pre-Pull waits, with the delayed lane itself among candidates in every
case. Median longest-cohort wait across those 176 observations was
126.10 ms and earliest signal led delivery Pull by a median 100.77 ms.
These overlapping rankings, shared grants and names are dependent.

POOLED_NS gives label, count, median/p95/p99/max. For the two-spare
signals the App received the response 2.19/5.39/9.70 ms after issue
and 1.00/2.46/4.73 ms after selection (max 23.39 and 19.72 ms).
Next client entry followed return by 1.85/4.91/9.55 ms. The exact
read-version age is unknown. A later arrival can change the next
choice. A second consumer would change this sequence, compete for
grants and add load. These rates cannot predict its hit rate or lag.

### Validation

Red (`raw/lanered-wrapper.log`) lacked the inspector and callback.
Race (`raw/profile-lanerace.log`) passed 12 tests including losing
selection retry, unselected ACK, invalid values, pending reads,
cancellation, takeover boundary, duplicate handling and two-App smoke.
Race wrapper (`raw/lanerace-wrapper.log`) includes cleanup. Both builds
used cached Go 1.27.5 with vet. All 40 Python tests passed and the
prior subscriber report reproduced byte for byte. Full mise check
would run npm ci for missing console dependencies and launch separate
services outside the offline scope.
