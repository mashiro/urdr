# Timing live audits by shard

The [65-second pass](ENGINE_COMMITS.md) lost its deadline and left
no client-side breakdown. The retained TransactionMetrics in that
run were from the two FDB server processes. The longest gaps during
the first 150 seconds between writer head samples and between
scheduler samples were 9.75 and 8.28 ms. The evidence cannot
distinguish a stalled auditor from a slow read or a repeated scan.

## Method

Use e2f0b06, including the shorter pause after a long audit. Repeat
[the engine comparison](ENGINE_COMMITS.md) on the same local host
with new disposable databases, live 90-second deadline, 64 shards,
single Pull slot, two gateways and three stages of 8,192 independent
first writes/s. Keep the same writer, scheduler and engine probes.
In a disposable copy, after applying raw/read-budget.patch, apply
the [shard timer](raw/audit-watch.patch). For the second experiment
also apply the [two-shard patch](raw/audit-duo.patch) to that copy.

```sh
patch -p1 -F0 <raw/audit-watch.patch
# Build the serial test and gateway first.
patch -p1 -F0 <raw/audit-duo.patch
# Build again. Set PRIVATE_DUO=1 in the second container only.
```

Run the stamped race suite on ssd and ssd-rocksdb-v1. In the latter
use the 180 ms interval and complete commit tracing in the test
fixture. Use the original 500 ms interval for the two-shard load
experiment. Keep separate instrumented binaries for each arm.
Both add one SHARDWATCH line per nonempty range scan. Timings
include local scheduling, decoding in the Go binding and retries.
Only compare complete passes. Check all 64 shard indices exactly
once per pass and nondecreasing per-shard totals between passes.
Check that both sets of pages can cover the fixed count. A partial
pass has no renewal. Added logging and shared host load can affect
the comparison.

## Recheck 180 ms

Run watchDefaultA, watchSmoothA, watchSmoothB, watchDefaultB in order.
Apply the same acceptance criteria as the engine comparison.

| Trial | At least 128 heads | Acquisition ms | WAL syncs | HTTP p99 ms by stage | Peak pending | Age ms | Longest completed pass s |
|---|---:|---:|---:|---|---:|---:|---:|
| watchDefaultA | 10.09% | 2.32 | 640 | 47 / 55 / 93 | 3358 | 155 | 11.71 |
| watchSmoothA | 10.36% | 5.45 | 668 | 33 / 56 / 265 | 6221 | 273 | 21.55 |
| watchSmoothB | 7.04% | 2.47 | 669 | 29 / 67 / 139 | 5992 | 221 | 19.96 |
| watchDefaultB | 14.71% | 6.86 | 622 | 60 / 83 / 125 | 6109 | 244 | 21.76 |

Both controls qualified. Neither shorter-interval trial did. In A,
stage two grew pending and 683 stage-three dispatches were late.
The longest HEADS and scheduler gaps were 71.43 and 73.21 ms and
ended within 2.1 ms of each other. One 25 ms episode bin had no
head observations. In B, stages one and two grew pending. Neither
trial improved the final HTTP p99. Keep the original interval.

In the first four passes starting under load, calls for log and
history pages together accounted for 88.2%, 90.0%, 89.4% and 89.9%
of elapsed scan time respectively. For the longest watchDefaultB
pass, 1,173,933 events required 4,620 log and 4,620 history reads,
9.39 and 10.39 seconds respectively. Capturing the cut took 273 ms
across all shards. The remaining 1.71 seconds includes decoding,
building and matching the map, output and renewal.

## Compare two concurrent shards

Reuse watchDefaultB, then run duoscanA, duoscanB and watchControlC.
The temporary auditor starts two neighboring shards concurrently,
waits for both and checks both errors before starting the next pair.
Each still fixes its own cut. The two maps can use twice the original
per-shard memory. The renewal still follows verification of every
shard. TestStampedDuo failed on the old loop because the second
shard could not enter. It now blocks both reads, checks that Pull
is fenced, releases the pair, counts the odd final shard and deletes
a history record to verify the persistent halt on both engines.

Require both variants to pass the full load checks, reduce longest
completed live pass and elapsed microseconds per event, and keep
peak pending, mean age and final HTTP p99 within 10% of the matching
control. For live passes include only those with all 64 shard
measurements between first offer and end of last stage. Also show
the first four passes starting during the workload, including those
that ended just after offers stopped. Divide summed elapsed times
by summed event counts. Concurrent page times overlap.

| Trial | Live µs/event | First four µs/event | Longest live s | Final HTTP p99 ms | Peak pending | Age ms | Min ACK/s |
|---|---:|---:|---:|---:|---:|---:|---:|
| watchDefaultB | 13.85 | 13.85 | 21.76 | 124.5 | 6109 | 244 | 8174.9 |
| duoscanA | 6.07 | 6.07 | 6.39 | 81.7 | 5520 | 170 | 8199.4 |
| duoscanB | 7.98 | 7.98 | 11.40 | 460.0 | 7020 | 271 | 8045.8 |
| watchControlC | 13.27 | 14.68 | 13.86 | 151.4 | 6032 | 287 | 8057.6 |

The fourth watchControlC scan took 20.07 s and ended outside the
live window. Both parallel trials also completed a seventh pass
after offers stopped. Exclude those two drained scans from both
cost comparisons. The post-load duoscanB pass had a 418 µs discrepancy
between wall timestamps and elapsed times at one pair boundary.
The live passes had no pair boundary reversal beyond 2 µs.

Parallelism cut elapsed audit time per event by 56% and 40% in
these comparisons. Reject the change for service use. The last
three ten-second pending means in duoscanA stage one rose from
1,229 to 1,281 to 1,293. In duoscanB stage three ACK/s missed
8,110.08 and the HTTP tail and peak pending exceeded the limits.
The repeated serial control also missed the ACK threshold in
stage two and grew pending in stage one. These shared-host
observations do not isolate the effect on service capacity.

## Checks and limits

All seven runs confirmed 1,294,336 durable records, ACKs and SQL
receipts and 2,588,672 units each, including seed. Successful ACKs
covered all 1,228,800 unseeded events in each run. There were no
duplicate receipts or HTTP errors. The largest adjacent audit sum
including the pause was 63.94 s. There were no window expirations
or transaction restarts observed by the bounded shard reader across
44 complete passes. No scan exceeded 30 s, so the new recovery
schedule never shortened a pause here. The cause of the earlier
65 s scan remains unknown.

Data (`raw/audit-shards-local.jsonl`) retains the scored measures,
visits, progress, WAL samples and reconciliation fields from the
[engine runs](ENGINE_COMMITS.md). Each samples row gives total HEADS
observations, count at least 128, timed offers and summed acquisition
microseconds in a complete scored storage interval. Gaps gives the
maximum writer and scheduler gaps and their ends in microseconds
relative to first stage start within the offer span.
Each watch group has total scan duration, span from first shard
start to last comparison end and one row per shard in index order.
Times are microseconds. Rows give relative start, shard, cut count,
cut duration, comparison duration, log page calls and time, history
page calls and time, longest page call, transaction restarts and
window expirations. Only successful comparisons are admitted.
Partial contains 34 rows from watchDefaultA and is empty elsewhere.

## Read one page ahead within a shard

Keep the serial shard loop. Request the next page on the same
transaction before validating the current page if the current rows
cannot cover the remaining count. The last log page therefore never
starts a history request. Later history rows may sort inside the cut,
so the history count only gives a lower bound on work remaining.
Check the time window before using a pending result. A retry or
expiry discards that result and repeats the comparison from the
original cut with independent page transactions. The one extra
in-flight page adds memory outside the 8 MiB comparison budget.
The page timers now measure exposed wait and binding work. Some
of the request duration overlaps local validation.

Use 90b313a and the serial instrumented build above. In the second
disposable copy apply [the instrumented change](raw/audit-ahead.patch)
with `patch -p1 -F0 <raw/audit-ahead.patch` after audit-watch.patch.
Use the default storage interval throughout. Repeat the serial
race suite on both engines. Reuse watchControlC, then run aheadA,
aheadB and watchControlD. Require both changed trials to qualify,
reduce live elapsed audit time per event and keep peak pending,
mean ACK age and final HTTP p99 within 10% of the paired control.

| Trial | Live µs/event | Longest live s | Final HTTP p95/p99 ms | Peak pending | Age ms | Min ACK/s |
|---|---:|---:|---:|---:|---:|---:|
| watchControlC | 13.27 | 13.86 | 95.6 / 151.4 | 6032 | 286.9 | 8057.6 |
| aheadA | 7.71 | 8.43 | 46.7 / 79.9 | 4707 | 154.2 | 8186.6 |
| aheadB | 11.22 | 15.78 | 69.2 / 103.5 | 5005 | 204.5 | 8163.3 |
| watchControlD | 14.16 | 21.69 | 540.6 / 655.7 | 6983 | 238.8 | 8167.6 |

Both changed trials passed. Each scored stage had 40 progress
samples, no HTTP errors or slow dispatch and at most 234 ms of
drain. The last control grew pending in stage two. All four runs
reconciled 1,294,336 records, ACKs and SQL receipts and 2,588,672
units without duplicate receipts. There were no shard read retries
or expirations. Exclude the seventh aheadA pass after offers ended.
Three additional runs (`raw/audit-ahead-local.jsonl`) follow the same
format as watchControlC above. Shared VM variation and different
scan times limit attribution of HTTP latency and backlog changes.
The fixed offer does not measure maximum write throughput.

### Same data after drain

Use one fresh 8,192/s stage with the serial writer and
FDB_COMPARE_AUDIT=1. After stopping the subscriber and periodic
auditor, run TestAuditComparison eight times in that container,
switching the test binary in the order watch, ahead, ahead, watch,
ahead, watch, watch, ahead. Keep GOMEMLIMIT=128MiB. Require lower
mean elapsed time with shard reuse. Each invocation checks unchanged
commit and ACK counts and performs four full passes on 475,136
events. SCAN rows (`raw/audit-ahead-frozen.txt`) give reuse, read
transaction calls and elapsed microseconds.

With reuse, eight scans per build averaged 1.061 s before and
0.849 s after (20% shorter), all with 128 read transaction calls.
With independent pages the unchanged path took 1.488 and 1.444 s
on average with 3,838 calls. The first independent scan took 1.849 s.
The other 15 ranged from 1.422 to 1.464 s. Keep the change in the
experimental shard reader. The full scan still grows with retained
history, and the point-check fallback above the shard limits did
not run here.
