# Writer head reads and storage commits

[Five-second snapshots](SHARD_AUDIT.md) occasionally showed 70 active
storage reads and more waiting outside full audits. A new AddItem on
an empty stream starts with a conflict read of its head. It does not
need an outcome read on a miss in this layout. Pull starts with two
counter and lane pairs, then can expand its search. Each progress
sample issues 128 point reads. The storage counters cover all callers.

## Method

Take the [live exact-page setup](SHARD_AUDIT.md) on 5f46b07 without
the page patch or frozen scan. Keep 256 rows, four RocksDB readers,
512 MiB cache, 192 HTTP connections, one direct writer, two delivery
gateways and two workers with a shared Pull slot. Keep three stages
of 8,192 fresh cart commands/s for 50 seconds each, scoring seconds
10 through 50 exclusive of the end. Each run uses a fresh disposable
single-copy local database.

In a disposable experiment directory apply the [instrument](raw/read-budget.patch)
with `patch -p1 -F0 <raw/read-budget.patch`. Use the [visit overlay](ACK_VISITS.md)
and run the stamped race tests on ssd and ssd-rocksdb-v1, including
TestStampedHeadBudget. Append `--knob_storage_logging_delay 0.25`
to storage_args only. Include StorageMetrics in the trace extraction.
Keep the same instrumentation in both arms. The extra sampling and
shared host can affect scheduling. Stop the writer before printing
XML or remove idle HEADS lines embedded in that post-load output.
Verify consecutive storage commit counter deltas against the
reported rate times elapsed seconds rounded to the nearest integer.

Sample every two milliseconds inside the direct writer. HEADS gives
Unix microseconds, active and waiting counts. Active includes getting
a read version, waiting on the head future and client scheduling up
to the first MustGet return. Waiting includes entry to the semaphore.
The counts are separate atomic reads. A sample need not coincide with
a request arriving at storage. Match storage snapshots to the nearest
sample within three milliseconds. Record missing matches separately.
Use only snapshots ending in scored time. For interval totals require
both endpoints in the same scored stage.

## Limit outstanding head reads

Run freeheadA, capheadA, capheadB and freeheadB. Set PRIVATE_LIMIT=56
only on the direct writer in caphead. Release each slot before staging
or commit and reacquire on retry. Leave other reads alone. The choice
of 56 leaves a nominal margin of 14 relative to the observed 70.
It cannot reserve server slots. Require both capped trials to qualify,
a smaller fraction of storage snapshots with waiters, lower peak pending
and final HTTP p99 and at most 10% higher event-weighted mean age through
ACK against each corresponding control.

| Run | Storage samples waiting / scored | Samples with local waiters | Mean age ms | Peak pending | Final HTTP p99 ms | Qualified |
|---|---:|---:|---:|---:|---:|---|
| freeheadA | 5 / 477 | 0 / 59928 | 159.07 | 2580 | 59.25 | yes |
| capheadA | 0 / 477 | 19120 / 59845 | 217.87 | 5208 | 321.08 | yes |
| capheadB | 0 / 474 | 17836 / 59919 | 206.90 | 5548 | 135.39 | no |
| freeheadB | unavailable | — | unavailable | 7079 | 3088.60 | no |

All five freeheadA waits coincided with 99 to 192 active writer
heads. The peak storage wait count of 121 had 70 active storage
reads and 192 writer heads sampled 171 microseconds later. All
snapshots had a match in the first three runs. High concurrency
also appeared without visible storage waits. Neither sample stream
can identify the exact caller occupying a server slot.

Reject the cap. Both capped runs saw up to 136 requests waiting for
a head slot. In the last stage of the first pair the [selected
requests](WRITE_TIMING.md) spent 25.65 versus 114.56 ms acquiring
a connection. The second capped trial failed backlog in stage two.

### Failed control

freeheadB (`raw/read-bursts-failure.txt`) failed before tracing data
could be exported. Keep it as a failed run. The original wrapper
exits on a failed capacity role. Earlier PASS lines belong to setup.
Do not count those or the eventual zero pending as success.

Stage two grew pending. In the first scored ten seconds of stage
three there were no HTTP errors yet. The 26 selected requests spent
666.36 ms on average acquiring connections and 30.55 ms in the
handler. During the next ten seconds 52,948 calls failed. Between
25.406 and 26.411 seconds from stage start, cumulative TCP active
opens increased from 664 to 3,673, retransmissions from 475 to 850
and throttled periods from zero to three. The counters cover the
network namespace and cgroup. This does not isolate the first cause.

The final stage had 176,231 command errors. Of these 86,191 had
persisted despite missing confirmation and 90,040 had no stored
result. FDB, ACK and SQL agreed on 1,204,296 records including seed
and 2,408,592 units. All 1,118,105 confirmed records were present.
The driver had 24,876 dispatches over 50 ms late. Reject the arm
for capacity, timing comparisons requiring complete samples and
claims of loss-free operation under overload.

## Shorter storage interval

The [pinned storage process](https://github.com/apple/foundationdb/blob/3ce230b69616/fdbserver/storageserver.actor.cpp#L13610-L13620)
increments KVCommits on starting an engine commit. If bytes remain
in the budget it starts a delay before the next one. This is distinct
from committing a client transaction. In freeheadA, 262 complete
scored intervals contained at least one engine commit. Mean active
heads were 43.8 during those intervals versus 11.0 in the other 212.
The fraction of samples with at least 128 active was 16.75% versus
1.30%. This association motivated a separate experiment.

Use freeheadB, shortflushA, shortflushB, freeheadC in order. Append
`--knob_storage_commit_interval 0.1` only to storage_args in the two
shortflush trials. Run the RocksDB race suite with both knobs first.
Keep the writer unrestricted and all durability and transaction
settings unchanged. Require both new runs to qualify, fewer samples
with at least 128 active heads as a fraction of scored samples, lower
final HTTP p99 and no more than 10% regression in peak pending or
event age in each pair. The failed freeheadB leaves the first pair
incomplete. Additional comparisons must be identified separately.

Before shortflushA finished stage one, add an independent control-first
pair freeheadD then shortflushD. Keep the same instrumentation. For
these two runs only, retain the capacity exit code, stop the writer
before XML export, then return that code after collecting traces.

Engine commits and the percentage of samples with at least 128 heads
use complete scored storage intervals. CPU is mean cores used by the
storage process across complete scored ProcessMetrics intervals.
WAL syncs sum the second and third 60-second RocksDB reports ending
about 78 and 138 seconds after load starts. These include warmup and
drain. They do not establish physical device operations. freeheadA
provides context only.

| Run | Engine commits | ≥128 heads | WAL syncs | CPU | Age ms | Peak pending | HTTP p99 ms by stage | Min ACK/s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| freeheadA | 644 | 9.88% | 646 | 0.90 | 159.1 | 2580 | 47.4 / 51.6 / 59.2 | 8172.51 |
| shortflushA | 1193 | 2.26% | 1197 | 0.96 | 200.2 | 5787 | 55.9 / 42.1 / 85.6 | 8164.87 |
| shortflushB | 1189 | 4.11% | 1195 | 1.01 | 250.1 | 4922 | 20.9 / 476.8 / 65.6 | 8104.93 |
| freeheadC | 623 | 16.64% | 627 | 0.97 | 289.8 | 7217 | 44.9 / 91.8 / 242.8 | 8157.86 |
| freeheadD | 610 | 18.25% | 613 | 0.98 | 320.2 | 6723 | 46.0 / 135.3 / 142.1 | 8107.23 |
| shortflushD | 1186 | 4.64% | 1195 | 1.01 | 269.4 | 5501 | 101.4 / 44.5 / 75.5 | 8125.32 |

The 100 ms setting reduced the share of high-concurrency samples in
both complete pairs. In freeheadC and freeheadD, mean active reads in
intervals with engine commits were 59.7 and 63.3 versus 27.9 and 32.9
in those without. All complete intervals had commits in shortflushA,
B and D. WAL syncs increased 91% and 95% over freeheadC and freeheadD
respectively. All three short trials failed at least one qualification
check. Reject this setting. The lower final-stage p99 hides earlier
delays. In shortflushB the last ten seconds of stage two had 4,023
pending HTTP requests at the boundary. The 26 slowest sampled calls
in that window spent 476.27 ms on average acquiring a connection.
Stage two fell to 8,091.43 HTTP completions/s and 8,104.93 ACKs/s.

## Intermediate interval

The first and third unrestricted controls wrote 497 and 495 decimal
MB of logical commit data in about 120 scored seconds. At the same
rate 200 ms represents about 0.83 MB. Test whether intermediate
spacing can spread out the work with fewer syncs than 100 ms.
Choose this value before seeing scored results from freeheadD.
Repeat the patched race suite on RocksDB with the 200 ms option.
Reuse freeheadD, then run mediumE, mediumF and freeheadF. Apply the
same criteria as above plus a maximum 10% increase in WAL syncs per
pair. The shared control and shared machine limit independence.

| Run | Engine commits | ≥128 heads | WAL syncs | CPU | Age ms | Peak pending | HTTP p99 ms by stage | Min ACK/s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| freeheadD | 610 | 18.25% | 613 | 0.98 | 320.2 | 6723 | 46.0 / 135.3 / 142.1 | 8107.23 |
| mediumE | 595 | 5.71% | 603 | 0.92 | 176.7 | 5344 | 30.0 / 39.3 / 193.2 | 8168.02 |
| mediumF | 598 | 9.54% | 604 | 0.99 | 242.0 | 4620 | 27.8 / 46.7 / 73.9 | 8155.76 |
| freeheadF | 622 | 14.85% | 628 | 0.96 | 241.6 | 6183 | 49.6 / 63.3 / 130.0 | 8171.01 |

In both pairs 200 ms reduced high-concurrency samples and peak
pending without increasing sync counts. Keep the original setting.
Only mediumE qualified and it regressed on last-stage HTTP p99.
In the first scored ten seconds of its last stage, the 26 selected
requests spent 172.31 ms acquiring connections versus 36.10 ms in
the handler. In mediumF, as in freeheadF, stage two grew pending.
In the final stage of mediumF the mean age during the full scan
was 377 ms versus 296 ms outside. Pool acquisition and projection
delay remain material even when engine commits are spaced out.

Across the eleven runs with complete traces the final audits each
matched 1,294,336 events, ACKs and receipts and 2,588,672 units.
There were zero command errors, lost, invalid or unconfirmed events
in those eleven runs. Successful ACK observations covered all
1,228,800 unseeded events in each. The largest sum of adjacent
completed audit durations plus the pause was 65.52 seconds. This
lower bound cannot rule out unobserved scheduling delays. Only
freeheadA, capheadA and mediumE passed all load checks. These
measurements do not establish sustainable capacity.

## Data

Trial rows (`raw/read-bursts-local.jsonl`) use the [visit format](ACK_VISITS.md)
with the following changes. Relative times are microseconds from the
first offer and stages are zero-based. Replace the five-second storage
array with the following measurements.

* headStats contains active and waiting distributions across scored
  samples and the number with local waiters. Each distribution gives
  count, sum, median, p95, p99 and maximum.
* locks contains relative time, stage, total active, total waiting,
  normal priority waiting, matched writer time minus snapshot time,
  active heads and waiting heads. The last three fields are null
  for one unmatched snapshot in shortflushB.
* commitPeriods contains relative end time, stage, elapsed seconds,
  engine commit and logical byte counter deltas, QueryQueueMax,
  writer sample count, sum and maximum of active heads, and number
  of samples with at least 128 active. Select writer times in the
  interval open on the left and closed on the right.
* cpu gives relative end time, elapsed seconds, storage CPU seconds
  and storage main thread CPU seconds.
* wal gives relative end time, CountWalFileSyncs, CountWalFileBytes,
  FlushWriteBytes and CompactWriteBytes from RocksDBMetrics.

See [progress reads](PROGRESS_READS.md) for the collector contribution to short storage queues.
