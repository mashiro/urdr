# Read the progress counters without a burst of point lookups

The local capacity collector samples committed and acknowledged totals
once per second and again during drain. Before this change one sample
issued 64 counter and 64 delivery lane Gets before waiting for answers.
All used the same FDB read transaction. They could still compete for
storage read slots. In the two [capped diagnostics](READ_BURSTS.md)
the writer allowed only 56 active head reads. Of 235 scored storage
intervals containing a progress completion, 230 had QueryQueueMax
at least 128. Only 5 of 710 other scored intervals did.

## Change and checks

Read the counters and the projection's lanes with two exact bounded
range calls in the same transaction. Each starts at shard zero and
ends before the shard count. The positive integer suffixes sort in
numeric order under the FDB tuple encoding. Look up each expected
key in the returned rows. Missing entries still decode as zero.
Reject unconsumed keys. A limit one above the number of shards lets
the collector detect surplus rows. Decode every present lane and
counter with the same functions and check each checkpoint against
its own shard. The last drain, full log audit, SQL receipts, retry
policy and timing thresholds are unchanged. These counts refer to
Go binding calls. An FDB range call can issue more than one RPC.

TestStampedProgress runs on disposable databases with both counter
encodings and asserts the read counts. Cover the empty namespace,
partial and complete counter sets, sparse lanes, an unrelated
subscriber, an extra final row, malformed data and a checkpoint ahead
of its counter. Run the first-write race suite on both engines.

## Experiment

Follow the [head instrument setup](READ_BURSTS.md) with the original
11-byte prefix, engine commit interval and HTTP/1.1. Keep all other
options and 8,192 offers/s. The last [offer control](OFFER_PROTOCOL.md),
permitControl, is the initial baseline. Run progressA and progressB
with the change, then progressControl with the old binary. Use the
same single-copy local Docker fixture with a fresh database each time.

Use complete scored StorageMetrics intervals only. Select intervals
containing a successful progress completion by adding the logged
stage-relative integer milliseconds to that stage's start. Match
times after the start and up to and including the end of the interval.
These times are rounded down to milliseconds and include scheduling
delay. The sample can issue reads in the previous interval. Other
queries can overlap, so QueryQueueMax does not count collector reads
alone. The [pinned storage process](https://github.com/apple/foundationdb/blob/3ce230b69616/fdbserver/storageserver.actor.cpp#L2536-L2537)
uses all queries minus finished queries, which includes running work.
Distinguish this from the instantaneous ReadsTotalWaiting count.
Record the mean of these interval maxima and the number reaching
128. For comparison, measure the other complete intervals separately.

Require both new trials to reduce the mean peak in matching intervals
with all 120 scored progress samples, complete reconciliation and
no observed renewal bound of 90 seconds or more. For an end-to-end
improvement require both trials to qualify with lower final HTTP
p99 and aggregate event age and at most 10% higher peak pending.
Repeat once with the original 56-head cap. Require fewer than 10%
of matching peaks to reach 128 with full reconciliation. This is
a diagnostic only.

## Results

| Run | Read path | Matched peaks ≥128 / intervals | Matched mean peak | Other mean peak | Age ms | Peak pending | Final HTTP p99 ms | Min ACK/s | Qualified |
|---|---|---:|---:|---:|---:|---:|---:|---:|---|
| permitControl | points | 117 / 117 | 195.6 | 144.0 | 246.4 | 6433 | 106.6 | 8149.52 | no |
| progressA | ranges | 69 / 117 | 136.0 | 134.6 | 173.0 | 3322 | 67.0 | 8192.22 | yes |
| progressB | ranges | 74 / 118 | 141.2 | 139.4 | 207.3 | 5909 | 114.3 | 8165.89 | yes |
| progressControl | points | 117 / 117 | 190.4 | 152.0 | 289.9 | 6597 | 91.1 | 7996.69 | no |

Both full-load comparisons had lower mean peak queue length around
progress completion, down 30% and 26%. Intervals without progress
also improved by 7% and 8%. Compare the excess in matched intervals
over the rest of each run. With point reads the differences were
51.6 and 38.4. With range reads they were 1.4 and 1.8. Both new
runs qualified, including all 120 scored progress observations.
Each reconciled 1,294,336 events, ACKs and receipts, 2,588,672 units
and 1,228,800 unseeded events through observed ACK responses. The
largest adjacent scan sums including the pause were 50.14 and 57.51
seconds. The original controls also reconciled but missed load gates.

Retain the reduction in monitoring work. Mean age from RecordedAt
through ACK receipt fell in both comparisons. The final HTTP p99
increased 25% in the second pair. Progress sample completion offsets
from scheduled ticks also varied. Their p95 values in run order
were 18, 20, 31 and 20 ms. Do not infer greater sustained capacity
or a faster sampler from the queue results.

## Capped diagnostic

With the same 56-head cap, none of 117 intervals containing a progress
completion and none of 355 other scored intervals reached 128, down
from 230 of 235 and 5 of 710 respectively. Both mean peaks were 55.5.
This removes the once-per-second concentration in this diagnostic.
The new run reconciled the same counts and had 120 scored progress
samples. It still grew pending in stage two. Up to 136 callers waited
locally. Keep the writer unrestricted.

Data (`raw/progress-reads-local.jsonl`) extends the read burst format
with progress, one array per stage. Each row contains milliseconds
since stage start, committed, acknowledged and pending totals. Use
the samples in [10000, 50000) for scored tick delays and take the
remainder after division by 1000. Use all samples for interval
matching with commitPeriods. Rows capheadA, capheadB and permitControl
reuse earlier measurements with their progress samples included.

See [Pull audit overlap](PULL_OVERLAP.md) for the next delivery comparison.
