# Shared resources during a live audit

Use cd1c8ad and [the ACK visit instrument](ACK_VISITS.md). Run the
same generated command and two-worker projection on a fresh local
database each time. Offer 8,192/s in three 50-second stages, preserving
the original 10-second warmup, renewal and full reconciliation checks.
Keep the two FDB processes, two gateways, one direct writer, one Pull
slot, four RocksDB readers and PostgreSQL 19. The observer overhead
and shared host can affect timings.

## Shift the load start

Run alignA, shiftA, shiftB, alignB. Wait 40 seconds in stamped.sh as
usual for align and 55 seconds for shift before starting the driver
and capacity collector. This changes the phase of the workload relative
to the live auditor. Keep the 30-second pause after each audit and the
90-second validity period from its start. Include the auditor at the
end of the CPU role list. Change the sampler sleep from five seconds
to one and also read cpu.pressure, io.pressure and memory.pressure
from the same cgroup after each sample. PostgreSQL is outside it.

Match whole scored seconds by stage and second from stage start in
stages two and three. Use the [scan bounds](ACK_VISITS.md) separately
for each run. Censor time from 30 seconds after the last logged
completion in case another audit is still running at exit. Retain
matches exposed on just one side. Predict fewer completed grants/s
and higher event age during the scan in each direction of each pair,
with at least two matched seconds per direction. Reject incomplete
ACK observations. This phase shift is a diagnostic control only.

| Run being audited | Seconds | Grants/s during / outside | Mean age ms during / outside | CPU cores during / outside |
|---|---:|---|---|---|
| alignA | 12 | 216 / 271 | 173 / 140 | 3.43 / 2.80 |
| shiftA | 11 | 216 / 223 | 170 / 165 | 3.42 / 2.82 |

The CPU samples nearest the matched seconds included 11 / 12 and
9 / 11 usable observations respectively. During the alignA exposure
the auditor used 0.29 cores and storage used 1.10 versus 0 and 0.87
outside. During the shiftA exposure the figures were 0.28 and 1.10
versus 0 and 0.90. CPU some pressure rose from 8.06% to 13.00% and
8.91% to 12.69%. I/O some pressure rose from 0.98% to 2.06% and
1.10% to 2.40%. No measured memory pressure or quota throttling
appeared in those intervals. This separates extra storage work from
CPU used by the auditor, but does not apportion latency between them.

Pair B was inconclusive. shiftB had repeated long RPCs and missing
client ACK observations, detailed in [peer recovery](PEER_RECOVERY.md).
A local Go race test overlapped part of alignB. The sole complete
pair points in the predicted direction, with substantial differences
between directions. Do not infer an effect size or change the schedule.
Only shiftA passed all load checks. alignA grew a backlog in stage
one. shiftB missed the stage-two ACK rate and backlog checks. alignB
reached only 8,056 ACKs/s in stage three. All four runs reconciled
1,294,336 events, receipts and ACKs and 2,588,672 units each.

## Iterator reuse

The [pinned RocksDB implementation](https://github.com/apple/foundationdb/blob/3ce230b69616/fdbserver/KeyValueStoreRocksDB.actor.cpp#L612-L726)
can reuse an idle iterator across range reads and invalidates cached
iterators on a storage commit. For a separate local test add
`--knob_rocksdb_read_range_reuse_iterators 1` to the storage process
only. Check ReadIteratorPool for reuse enabled and bounded reuse
disabled. Run the stamped race suite on the same engine with the
knob before load. Keep the 40-second startup. Require both runs to
qualify, over 50% fewer iterator creations in the last complete
60-second interval, lower stage-three mean event age and at most
10% higher final HTTP p99 or peak pending against matching align runs.

| Run | Created | Reused | Mean age ms | HTTP p99 ms | Peak pending |
|---|---:|---:|---:|---:|---:|
| alignA | 41443 | 0 | 168 | 66.91 | 2140 |
| reuseA | 562 | 38807 | 277 | 78.68 | 4942 |
| alignB | 35042 | 0 | 375 | 309.96 | 6542 |
| reuseB | 583 | 38928 | 320 | 138.52 | 6837 |

Only peak pending covers the whole trial. Age and HTTP p99 cover
stage three. Iterator counters include all engine clients in the
last completed metrics interval. Reject the knob. Both creation
counts fell by over 98%, but pair A regressed on age, p99 and peak
pending. reuseB failed the first-stage backlog test. Both reconciled
the same event, receipt, ACK and unit counts as the controls.

## Data

Trial rows (`raw/audit-load-local.jsonl`) extend the ACK visit format.
The incomplete shiftB observations are stored with the incident.
Each iterator pair contains NoIteratorCreated and NumTimesReadIteratorsReused.
The seconds arrays replace scan. Each entry records stage second,
exposure (1 during, 0 outside), grants, events, total age, Pull,
apply and ACK microseconds, then a resource sample or null. Require
the same exposure for the resource interval and its boundaries within
500 ms of the beginning and 505 ms of the end of the selected second.

Resource entries contain the following values in order.

1. Sample start offset from the selected second in ms and elapsed ms.
2. Cgroup CPU microseconds and number of throttled periods.
3. User plus system ticks at 100 Hz for storage, both gateways, writer,
   subscriber, transaction process and auditor.
4. Pressure interval ms, then some and full stall microseconds for
   CPU, I/O and memory. Divide summed deltas by summed elapsed time.
