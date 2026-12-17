# Which earlier requests still used their connections?

The [six-stage test](AUDIT_PULSE.md) found that 89.5% of time to
headers for selected slow requests in stage five preceded HTTP
connection acquisition. Trace the earlier sampled calls at the
start of each delay. Test two changes that could reduce read and
write pressure without changing transactions or confirmation.

## Setup

Start from 6ad3738. Repeat fastRoom with fresh local databases
and both [audit probes](AUDIT_PULSE.md). The new ceiling is already
in the tree. Use normal priority, 8,192/s in six 50-second stages,
192 HTTP connections and the 1,024 MiB split RocksDB cache. Retain
the [offer timeline](OFFER_TIMELINE.md) in the exit trap and enable
[complete engine commit tracing](ENGINE_COMMITS.md) on storage.
Run the RocksDB stamped race tests before each new setting.
Use a single local host and a single storage process as before.

For each stage validate all 12,800 scheduled sample timestamps
against the 256/s sequence and reconcile each 10-second scored
window with WRITES counts and sums of time to headers, acquisition,
handler, head, commit and read version. Exclude invalid rows from
duration estimates and report them. Check the final original tokens,
ACKs and SQL receipts. Require both trials of a setting to pass the
[service checks](BLOCK_CACHE.md), including no rising backlog and
at least 8,110.08 ACKs/s in every scored window. Require lower
mean acquisition and worst stage HTTP p99 in both pairs, with peak
pending and mean age through ACK no more than 10% higher.

## Attribution

Sample every 32nd arrival, including warmup for possible earlier
holders. A sampled connection is active after GotConn and before
response headers on the offer clock. This excludes response body
time. Take the measured Read, Stage and Commit durations in order.
Split Read into time through getting the read version and the rest
through checking the head. The head request was already issued
when waiting for the version, so the latter part includes waiting
for a result and client work. It cannot measure pure device time.

Subtract the three durations from the active interval. Treat **all**
remaining time as uncertainty about placement. For each phase start
with its earliest possible offset from GotConn, add that uncertainty
and 5 microseconds, and use its earliest possible end minus 5
microseconds as an exclusive upper bound. Classify a call only if
the observation falls inside one such interval. The guard covers
rounding. This assumes comparable elapsed clocks within the VM.
All other active samples are unknown.

Select [acquisition episodes](OFFER_TIMELINE.md) across **all**
stages. Take the start of a 25 ms scored bin with mean acquisition
at least 50 ms, preceded by eight consecutive bins below threshold,
excluding the last eight possible starts. Omit bins with invalid
samples for onset and the preceding test. Count active samples at
four offsets from the start. Engine is the number of observation
times in a storage commit, estimated from completion and duration.
Check normal, consecutive engine events with no incomplete duration.
Audit is the number within a completed periodic scan. These two
counts can overlap. Timing cannot prove a particular commit caused
a particular request to wait.

## Write buffer

Keep the [default 64 MiB](https://github.com/apple/foundationdb/blob/3ce230b69616/fdbclient/ServerKnobs.cpp#L594)
for Single. In Double add `--knob_rocksdb_write_buffer_size 134217728`
only to the storage process. The [setting](https://github.com/apple/foundationdb/blob/3ce230b69616/fdbserver/KeyValueStoreRocksDB.actor.cpp#L208)
applies to the RocksDB write buffer. Require lower compaction output
in both pairs. Sum five-second reports ending from first offer up
to the end of stage six, including warmups and between-stage gaps.
Work can move past the window. The peak includes all memtables
sampled in these reports.

| Run | Peak MiB | Compaction output MiB | Flush MiB | Acquisition ms | Max p99 ms | Peak pending | Min ACK/s | Span s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Single A | 88 | 1,652 | 830 | 15.16 | 362 | 22,262 | 7,671 | 92.94 |
| Double A | 177 | 930 | 766 | 12.53 | 426 | 40,204 | 8,085 | 87.47 |
| Double B | 179 | 928 | 765 | 18.47 | 521 | 26,406 | 8,066 | 87.35 |
| Single B | 90 | 1,641 | 837 | 24.63 | 458 | 24,418 | 8,063 | 85.70 |

Reject the larger buffer. Compaction output fell about 44% and
mean acquisition fell in both pairs. Both regressed on worst p99
and missed the ACK threshold. Double A increased peak pending by
81%. Neither control qualified either. Single A missed renewal and
reported 106 duplicate SQL inputs. Each run had all 61,440 valid
scored samples, no HTTP errors or slow dispatches, 2,523,136
confirmed events, ACKs and SQL receipts, and 5,046,272 units.

## What changed first

For these four runs there were 56, 56, 53 and 70 episodes. Show
mean active samples per episode. Stage had one observation at
−50 ms and two at +50 ms.

| Offset ms | Active | Version | Head after version | Commit | Unknown | Engine / 235 | Audit / 235 |
|---:|---:|---:|---:|---:|---:|---:|---:|
| −100 | 2.31 | 0.14 | 0.66 | 1.00 | 0.50 | 41 | 157 |
| −50 | 3.98 | 0.21 | 2.08 | 1.13 | 0.55 | 148 | 158 |
| 0 | 5.90 | 0.20 | 3.01 | 1.83 | 0.86 | 180 | 159 |
| +50 | 5.98 | 0.10 | 3.40 | 2.03 | 0.44 | 95 | 159 |

At onset the connections in use were close to the expected six
samples for 192 busy connections. The largest early increase came
from the interval after getting a version and before finishing the
head check. Even assigning all 118 unknown observations at −100 ms
to that interval leaves at most 273, versus at least 489 at −50 ms.
Commit occupancy also rose by onset. Engine commits overlapped a
larger share of observations approaching onset. Audit overlap stayed
near two thirds throughout. This is consistent with a short burst
during storage work on top of longer pressure from verification.

## Negative lookups

Single A had 193,417 full filter positives and only 71,031 true
positives. Test if reducing false positives also reduces cache misses
and acquisition delay. Use Single B again as the first control.
Keep the 64 MiB buffer. For Bits A and B add
`--knob_rocksdb_bloom_bits_per_key 20` on storage, then run Single C
with the default 10. Keep whole-key filtering throughout. Use the
[filter policy](https://github.com/apple/foundationdb/blob/3ce230b69616/fdbserver/KeyValueStoreRocksDB.actor.cpp#L245-L257)
and [engine counters](https://github.com/apple/foundationdb/blob/3ce230b69616/fdbserver/KeyValueStoreRocksDB.actor.cpp#L1124-L1126).
Require at least 75% fewer false positives and fewer data block
misses in each pair in addition to the service and latency checks.
A filter positive can concern a cached block. The counters include
all storage work and cannot isolate writer reads.

| Run | False positives | Data misses | Acquisition ms | Max p99 ms | Peak pending | Min ACK/s |
|---|---:|---:|---:|---:|---:|---:|
| Single B | 124,018 | 279,121 | 24.63 | 458 | 24,418 | 8,063 |
| Bits A | 2,409 | 295,515 | 101.06 | 3,028 | 68,597 | 6,577 |
| Bits B | 2,524 | 287,709 | 12.71 | 230 | 38,724 | 8,069 |
| Single C | 123,077 | 293,163 | 13.08 | 347 | 23,480 | 8,116 |

Reject the change. False positives fell about 98% in both pairs
but misses rose 5.9% in A and fell 1.9% in B. Bits A had 45,607
request errors in stage four, 4,577 slow dispatches and a 99.42 s
renewal span. Its acquisition mean excludes 1,432 invalid samples.
Of the failed requests, 27,523 persisted and 18,084 were absent.
No confirmed event was lost. The final 2,505,052 stored events
had ACKs and SQL receipts with 5,010,104 units. The SQL input
included 460 duplicates. On exit remove idle HEADS and sleeping
PULSE lines interleaved into the exported traces before checking
timestamps, sums and commit sequences.

Bits B missed the ACK threshold, grew pending in stage six and
increased peak pending by 65%. Single C grew pending in stages
two and six. Both had 61,440 valid samples, no HTTP errors or slow
dispatch, and full reconciliation of all 2,523,136 events with no
duplicate inputs. The smaller filters and original buffers remain
in use. The next question is how much head waiting comes from
sharing the storage process with scan reads and commit work.
The overlap counts alone cannot distinguish those costs.

## Data

Rows (`raw/connection-holders-local.jsonl`) use the stage summaries,
passes, final checks and WRITES rows from [the pulse study](AUDIT_PULSE.md).
The run prefix fast denotes six stages. Scan contains the final
frozen pass call count and elapsed microseconds if it ran.
Peak RSS is in KiB. Span is the longest interval from one pass
start to the next renewal in microseconds. Rocks uses the
[block cache fields](BLOCK_CACHE.md) for the offer window. Bytes
sums compaction reads, writes and flush writes. Peak is maximum
AllMemtablesBytes. Metrics rows give relative milliseconds, useful,
full positive and true positive filter counts, data and filter
block misses. EngineCount includes the entire trace.

Stages groups valid samples by acquisition duration under 5 ms,
5 to under 50 ms, and at least 50 ms. Pooled sums over stages.
Count and wait give sample count and summed acquisition microseconds.
Active and the five phase counts cover observed earlier holders
at each dispatch. Engine and inside count dispatches during engine
commits and scans respectively. Events lists episodes per stage.
Each row gives relative onset microseconds and four lists at the
offsets above. Their fields are active, version, head after version,
staging, commit, unknown, engine and audit. All relative times
use the first stage start rounded down to milliseconds.

[Commit overlap](COMMIT_OVERLAP.md) separates audit activity from storage
commit timing and compares client and engine measurements.
