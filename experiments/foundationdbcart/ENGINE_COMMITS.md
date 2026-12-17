# Timing of storage engine commits

The [offer timeline](OFFER_TIMELINE.md) placed many delayed requests
in the same 250 ms intervals as engine commits. Inspect the sequence
within each interval at 5140e08. Keep the same two FDB processes on
one Docker host and the same two gateways, one subscriber Pull slot,
direct writer, 192 HTTP connections and 8,192 independent first writes/s.
Each trial uses a fresh database. Keep the audit deadline, durability,
SQL receipts, transaction limits and rejection criteria.

## Measurement

Repeat the sched runs from the timeline with the existing instrumentation.
On the storage process only append
`--knob_logging_complete_storage_commit_probability 1`. Include
UpdateStorageCommitStats in the XML export. Verify normal completion,
contiguous sequence IDs, no fetched bytes and no incomplete duration.
Keep events with completion after the first stage begins and through
one second past the last offer. The
[trace fields](https://github.com/apple/foundationdb/blob/3ce230b69616/fdbserver/storageserver.actor.cpp#L13291-L13320)
include the start times, but those fields round to 1.79744e+09 in these
runs. Subtract CommitDuration from the more precise event Time to
estimate the start. This cannot recover the preparation interval and
includes FDB scheduling. It is not a device service time.

For every complete scored StorageMetrics interval take the sequence
IDs ending at its cumulative KVCommits and covering the counter delta.
Check every estimated start against those boundaries with 2 microseconds
of rounding tolerance. Check the converse away from the edges. This
verifies agreement with FDB's own counters, not the accuracy of its
clock relative to the writer.

The [default budget](https://github.com/apple/foundationdb/blob/3ce230b69616/fdbclient/ServerKnobs.cpp#L1063-L1074)
is 10,000,000 estimated mutation bytes. FDB charges a version's mutations
[before testing the next version](https://github.com/apple/foundationdb/blob/3ce230b69616/fdbserver/storageserver.actor.cpp#L14048-L14081).
The budget can be exceeded. It differs from KVCommitLogicalBytes and
WAL bytes. FDB [starts the next delay](https://github.com/apple/foundationdb/blob/3ce230b69616/fdbserver/storageserver.actor.cpp#L13611-L13622)
only if the remaining budget is positive. Group successive commits
until the first below-budget commit inclusive. For counts and mean
duration, use groups starting in scored time. Measure from the first
estimated start to the last completion. For head samples use every
scored sample, including those in groups spanning a boundary.

## Change under test

First run engineclockA and engineclockB. The first control had 636
engine starts in about 120 scored seconds. Test 180 ms between starts
when budget remains, aiming for about 667 starts instead of repeated
groups with long pauses. Earlier [100 and 200 ms tests](READ_BURSTS.md)
failed load or latency checks. Append `--knob_storage_commit_interval 0.18`
only to the storage process for smoothA and smoothB. Repeat the RocksDB
race suite with those knobs first. Run engineclockC last. Compare
smoothA with engineclockB and smoothB with engineclockC. Require both
to qualify, reduce the share of samples with at least 128 heads, mean
acquisition across complete scored intervals and last-stage HTTP p99.
Reject increases above 10% in WAL syncs, peak pending or mean age
through ACK in either pair. Use the second and third minute reports
for WAL syncs as in the earlier comparison.

## Results

| Run | Groups | Single / double / triple / four | Mean group ms | Heads ≥128 | Acquisition ms | WAL syncs | Final HTTP p99 ms | Peak pending | Age ms |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|
| engineclockA | 215 | 0 / 10 / 203 / 2 | 90.26 | 11.99% | 4.29 | 632 | 115.71 | 4547 | 183.21 |
| engineclockB | 213 | 0 / 19 / 194 / 0 | 95.14 | 16.32% | 10.09 | 622 | 207.78 | 5827 | 276.73 |
| smoothA | 666 | 666 / 0 / 0 / 0 | 12.73 | 3.63% | 0.20 | 666 | 31.45 | 63641 | 467.29 |
| smoothB | 665 | 663 / 2 / 0 / 0 | 15.50 | 9.79% | 4.24 | 668 | 84.52 | 5302 | 256.32 |
| engineclockC | 214 | 0 / 16 / 198 / 0 | 93.83 | 15.34% | 12.56 | 625 | 233.68 | 6735 | 249.77 |

At the default 500 ms spacing, 595 of 642 groups contained three
commits. In the last stage 48 of 55 [acquisition episodes](OFFER_TIMELINE.md)
began during groups. The shorter spacing almost eliminated successive
commits. In smoothA and smoothB there were zero and three final-stage
episodes. The original comparison remains vulnerable to host drift.
In particular smoothB had a first-stage HTTP p99 of 288 ms.

Mean writer head reads in flight across the three scored stages
show that even isolated commits leave a burst after completion.
These are concurrent client calls, including scheduling time.

| Run | 25 ms before start | During | First 25 ms after | Next 25 ms | Remaining |
|---|---:|---:|---:|---:|---:|
| engineclockA | 9.0 | 106.5 | 107.6 | 57.4 | 13.9 |
| engineclockB | 17.0 | 114.0 | 113.8 | 64.5 | 25.3 |
| smoothA | 8.0 | 20.6 | 77.8 | 25.7 | 8.4 |
| smoothB | 17.9 | 37.4 | 100.2 | 58.8 | 22.4 |
| engineclockC | 16.9 | 113.3 | 113.8 | 60.7 | 22.3 |

Reject the change to the storage interval. All three controls and
smoothB passed the load checks. In smoothA a 65.133 s audit between
1.938 s and 6.567 s audits broke both renewal bounds (97.07 and
101.70 s including each 30 s pause). The ACK count stopped at 960,240
and later 1,222,461. The final scored ACK rate was 6,722.41/s. The
last sample at 50,009 ms had 71,875 pending, outside the scored
window. Drain took 4.85 s. SQL detected duplicate batches of 40 and
one event and applied no duplicate effects. All 1,228,800 unseeded
events appeared in successful ACK responses, with 1,228,841 events
offered to the projection. Do not infer the cause of the long scan
from this single occurrence.

Each run reconciled 1,294,336 durable events, ACKs and SQL receipts
and 2,588,672 units without HTTP errors. That reconciliation did not
qualify smoothA. Its age includes successful ACKs within scored time
and omits deliveries completed in drain. One smoothB storage snapshot
had no writer sample within three milliseconds.

## Recovery after a long scan

The preceding trials used the fixed pause. A 65 s scan left only
25 s on its new deadline. Waiting 30 s guaranteed a second expiry
even if the next scan completed instantly. The [auditor](STAMPED.md)
now reduces its pause after a successful long scan. TestStampedAuditSchedule
uses real FDB and a controlled clock. With a 65 s scan and a 7 s
follow-up the old schedule started at 95 s. The new schedule starts
at 65 s, renews at 72 s and permits delivery at 90 s. It still rejects
Pull at 155 s without another renewal. This addresses the avoidable
second expiry. It cannot prevent the first or guarantee a fast scan.
It can increase audit load when scans repeatedly exceed 30 seconds.
No measured performance improvement is attributed to this correction.

## Data

Trial rows (`raw/engine-commits-local.jsonl`) extend the timeline format
without scheduler deltas. engine.rows holds sequence ID, estimated
start and observed finish in microseconds relative to first offer,
mutation budget charge and Duration minus CommitDuration in microseconds.
engine.edge lists interval index, sequence and signed start offsets
from the left and right boundaries when rounding would misassign the
event. engine.p is by stage then phase (remaining, during, first 25 ms
after, next 25 ms, 25 ms before). Each row gives HEADS count, sum,
count at least 128, scheduled sample count, acquisition sum in
microseconds and count at least 50 ms. engine.hits gives stage,
relative episode onset, phase, first sequence of the current or
preceding group and offsets from its start and end in microseconds.
For acquisition in the results table divide the sum of flow field
four by the sum of field three and convert microseconds to ms.
For smoothA the rejected flag records failed qualification even
though the script exited successfully. No scan exposure calculation
is supplied for this trial.

See [audit timing by shard](AUDIT_SHARDS.md) for the repeated interval comparison and parallel scan test.
