# Head reads after storage commits

Use the [deferred connection trials](CONNECTION_FILL.md#connection-limit-with-180-ms-storage-commits).
During offers keep only direct AddItem with its own stream reads.
Start delivery after all six stages and verify SQL, ACK and the frozen
log afterward. No diagnostic queries during offers. All measurements
here are local to the same Docker VM.

## Timing

Use [the eight native trace points](FLOW_YIELD.md#match-a-single-call).
Sum the time before storage receipt and after AfterRead for each
ticket. Call this sum edge time. The client and storage clock offsets
cancel. To intersect intervals, put both on the storage clock using
the midpoint of the observed bounds. Repeat at both ends. Take
[engine commit intervals](ENGINE_COMMITS.md#measurement) on the same
storage process. FDB logs these with its cached event-loop clock.
[Trace events](https://github.com/apple/foundationdb/blob/3ce230b69616/flow/Trace.cpp#L1420-L1434)
can use [the last loop refresh](https://github.com/apple/foundationdb/blob/3ce230b69616/flow/Net2.actor.cpp#L1735-L1742).
These boundaries estimate FDB's view of time. They do not identify a
physical disk completion or the executing task at each microsecond.

In Small B, Wide A, Wide B and Small C, select Head after Version
of at least 5 ms. Of the summed edge time, 2.0–4.5% fell within
logged commits. Shifting the same intervals 20 ms later covered
60.9–62.6%. Shifting them 20 ms earlier covered at most 2.6%.
This exploratory comparison motivated a second analysis. Merge
overlapping commits and count coverage in disjoint 5 ms windows
after each end, stopping at the next commit. The most concentrated
window in all four was 10–15 ms after completion.

## Rejected scheduler experiment

[After a commit](https://github.com/apple/foundationdb/blob/3ce230b69616/fdbserver/storageserver.actor.cpp#L13803-L13818)
the server advances the durable version and can yield between
[mutation log versions](https://github.com/apple/foundationdb/blob/3ce230b69616/fdbserver/storageserver.actor.cpp#L7734-L7775).
This is one possible source of work on the event loop. On this
24 MHz arm64 counter, test 120,000 ticks (nominally 5 ms) in place of
the default 1,000,000 for storage alone. Use Wide B settings otherwise.
The earlier [0.5 ms attempt](FLOW_YIELD.md#scheduling-hypothesis)
failed during startup.

Two stamped RocksDB race runs and a separate collector race run
passed on fresh instances. **Reject the configuration.** During
stage five, the port 4500 storage process received SIGSEGV. Output
immediately around the signal included head samples at 212.669 and
212.672 s. The final preceding RSS sample reported zero cgroup OOM
kills. The trace contained one unsymbolized address. It cannot
establish why the process crashed. Of 2,457,600 offers, 719,404
reported errors. The collector saw FDB error 1031 before it could
start delivery. Neither database contents nor the successful responses
could be reconciled. Exclude this run from performance comparisons.
The script stopped before starting another arm. The
failure record (`raw/commit-return-failure.json`) contains the stage
reports, relative times in µs, adjacent HEADS samples and last RSS
sample (time, storage KiB, cgroup bytes and OOM kills).

## Smaller updates with the default scheduler

Keep the 320 connection limit. With the stock scheduler compare
Wide B then HalfStep A, HalfStep B then Wide C. Wide B is the
existing run. Change only the storage process interval from 180 ms
to 90 ms with `--knob_storage_commit_interval 0.09` in HalfStep.
Run the stamped and collector RocksDB race tests before load.
Keep sync and durability enabled. Expect roughly twice as many
RocksDB WAL syncs. Unlike the previous interval trial, evaluate this
tradeoff against **all** traced sync calls. Require at most 10% extra
calls, mean handler time and final drain time. Require lower mean
native edge time, lower mean sampled Head after Version and lower
worst stage HTTP p99 in both pairs. Reject errors, slow dispatch,
missing checks or a crash.

| Run | Mean edge ms | Mean Head ms | Handler ms | Worst p95 ms | Worst p99 ms | WAL syncs | All syncs | Drain s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Wide B | 1.186 | 1.528 | 3.680 | 17.26 | 26.21 | 1,333 | 160,096 | 47.41 |
| HalfStep A | 0.906 | 1.198 | 3.295 | 15.49 | 124.19 | 2,665 | 161,297 | 45.54 |
| HalfStep B | 0.782 | 1.018 | 2.955 | 10.12 | 18.97 | 2,665 | 164,570 | 47.29 |
| Wide C | 1.357 | 1.852 | 4.453 | 25.70 | 37.81 | 1,332 | 155,334 | 45.79 |

Each run yielded 3,840 scored native tickets and 61,440 scheduled
HTTP samples. Edge uses tickets. Head and handler use HTTP samples.
All four runs sustained at least 8,188 in-window completions/s per
scored stage. No HTTP errors or slow dispatches. Each matched
2,523,136 events, SQL receipts and ACKs including seed, 5,046,272
units, zero duplicates and a successful frozen scan.

| Run | Head ≥5 ms tickets | During commit | 0–5 ms after | 5–10 | 10–15 | 15–20 |
|---|---:|---:|---:|---:|---:|---:|
| Wide B | 345 | 2% | 8% | 25% | 40% | 17% |
| HalfStep A | 310 | 3% | 31% | 49% | 8% | 1% |
| HalfStep B | 262 | 1% | 39% | 53% | 5% | 1% |
| Wide C | 416 | 2% | 8% | 22% | 32% | 20% |

Percentages divide overlap by all edge time in the selected tickets.
The peak moved to 5–10 ms in both HalfStep runs at either clock bound.
Mean edge time fell 24% and 42%. Reject the interval change because
HalfStep A regressed on p99. The two controls each had one sync
of at least 20 ms. HalfStep A and B had 11 and nine. Sync counts
are system calls, including concurrent calls on the same guest
device. They do not measure physical IOPS.

In both HalfStep runs, slow storage WAL syncs on file 000023.log
overlapped slow transaction log queue syncs near 75 s. Near 250 s,
a slow directory sync overlapped a slow queue sync and slow WAL
syncs followed on 000073.log. Three of four acquisition onsets in
HalfStep A and the one in B had a slow queue sync active within
the preceding 50 ms. The last onset in A at 272.729 s had none.
There is no evidence yet that WAL rotation alone caused the waits.

## Data

Rows (`raw/commit-return.jsonl`) include all seven completed trials.
Clock gives low, midpoint and high storage minus client offsets in
µs. Edge gives all, Head ≥20 ms, then Head ≥5 ms. Each row contains
count and summed µs for Head, native round trip, outbound, return,
Reader, outbound covered by the age of the cached clock at storage
receipt, and return covered by that age at client completion. Then
come overlap µs during commits, nine consecutive 5 ms windows and
commit intervals shifted by −60, −20, 0, 5, 10, 15, 20, 25, 30 and
60 ms. Limits repeats the first 18 fields for low and high plus
the unmatched age count. All, tail and events use the
[connection formats](CONNECTION_FILL.md#data). Slow lists scored
syncs ≥20 ms in the [sync format](CONNECTION_FILL.md#data).
See trial rows (`raw/local-deferred.jsonl`) and I/O (`raw/local-interference.jsonl`).

## WAL rotation and compaction

Sort successful sync calls by start. Use a change of RocksDB WAL
filename as a proxy for rotation. Check that no filename returns
after switching away from it. The first sync on a file is observable,
but its creation time is unknown. Count slow calls starting in the
250 ms following each change, clipping coverage to scored intervals.
The 26 changes during offers in each run below covered 5.25 of the
240 scored seconds. HalfStep A and B saw 5 of 11 and 6 of 9 slow
calls there. In both, a directory sync began about 1 ms after the
first sync on 000073.log. The overlapping slow calls near 75 s
occurred over three seconds before the next rotation.

Compare HalfStep B with Limit A, then Limit B with HalfStep C.
HalfStep A and B above motivated this test. Use fresh databases,
the same 90 ms interval, default scheduler, no live scans or delivery
and 320 connections. On storage alone add
`--knob_rocksdb_write_rate_limiter_bytes_per_sec 64000000` in Limit.
The [default ceiling](https://github.com/apple/foundationdb/blob/3ce230b69616/fdbclient/ServerKnobs.cpp#L548-L551)
is 200 million bytes/s. The [limiter](https://github.com/apple/foundationdb/blob/3ce230b69616/fdbserver/KeyValueStoreRocksDB.actor.cpp#L1356-L1363)
uses kAllIo, 100 ms refills and auto-tuning. Keep auto-tuning and
sync settings. Verify both Limit values in the storage RocksDB Open
event at exit. Run stamped and collector race tests first.

Require fewer syncs of at least 20 ms and lower worst p99 in both
pairs. Reject over 10% longer mean handler, drain or frozen scan,
any error, slow dispatch or failed verification. Check for deferred
storage work with RocksDBMetrics. Sum compaction output for reports
ending during offers (including warmups) and then through shutdown.
Record estimated pending compaction bytes at the last sample before
offers end and the last before drain completes. Samples are about
five seconds apart. A zero estimate does not establish quiescence.

| Run | Slow syncs near / total | Worst p99 ms | Mean handler ms | Drain s | Compaction MiB during / after | Pending MiB at end / drain |
|---|---:|---:|---:|---:|---:|---:|
| HalfStep B | 6 / 9 | 18.97 | 2.95 | 47.29 | 1,654 / 313 | 324 / 0 |
| Limit A | 1 / 13 | 474.55 | 3.99 | 49.77 | 466 / 807 | 681 / 743 |
| Limit B | 1 / 7 | 140.00 | 4.04 | 49.70 | 427 / 716 | 680 / 743 |
| HalfStep C | 0 / 3 | 22.13 | 3.58 | 48.41 | 1,651 / 311 | 323 / 0 |

Reject the lower ceiling. Both Limit runs had more slow syncs and
worse p99 and handler time than their controls. One Limit A dispatch
was over 50 ms late. In Limit A a 541 ms transaction queue sync
started at 21.095 s, followed at 21.180 s by a 463 ms storage WAL
sync. The surrounding guest device samples accrued 543 ms of flush
time for the first call. They cannot isolate the underlying hardware
or assign blame to either process.

All four reconciled 2,523,136 events, SQL receipts and ACKs,
5,046,272 units and the frozen scan, with no HTTP errors or duplicate
inputs. Even at the last RocksDB sample both Limit runs still had
two active compactions and about 740 MiB estimated pending. No
RocksDB stall time was reported during offers. Short tests that end
at successful ACK can miss this accumulating work.

Rotation data (`raw/rotation-local.jsonl`) lists observed cap and
auto-tune flags for Limit, rotation µs and filenames, scored coverage
µs and slow calls starting in those windows. Engine rows give report
count, stall µs, compaction read and write bytes, flush bytes and
peak memtable bytes during and after offers. Peak gives start and
end µs and FDB cgroup write bytes for the largest ten-sample interval
inside scored time. Last, post, peakPending and final give time in
ms, estimated pending bytes, running compactions, pending flag,
running flushes, immutable memtables and live SST bytes. Events are
acquisition onset µs. The remaining fields follow the formats above.

[Head cache trial](HEAD_CACHE.md) tests routing the transactional
stream head read to a separate FDB process.

The [short key comparison](SHORT_KEYS.md) caught one replayed
RocksDBMetrics report per run at log rollover. The rotation table
and engine arrays above now exclude TrackLatestType=Rolled after
matching each copy by original time, ID and all five counters.
This corrects the byte totals without changing the limiter decision.
