# Diagnostic writes on the database device

## Finding the burst

Start with the [short key runs](SHORT_KEYS.md). Of the 61,440
scored timing samples in Short A, 295 took at least 30 ms from
scheduled arrival through response. Group these by scheduled time.
Start a group when the gap exceeds 150 ms. In the three largest
groups, means in ms were as follows.

| Start s | Samples | Acquisition after dispatch | Version | Head after version | Commit | Longest queue sync |
|---|---:|---:|---:|---:|---:|---:|
| 65.459 | 71 | 32.2 | 5.1 | 15.1 | 17.1 | 17.5 |
| 74.647 | 85 | 16.8 | 4.3 | 12.7 | 19.8 | 64.8 |
| 140.065 | 65 | 31.5 | 5.6 | 14.3 | 13.9 | 6.6 |

Look for overlapping queue syncs from 50 ms before the first due
time to 100 ms after the last. The 75 s incident also occurred in
other runs. A transaction log SQLite sync nearby proved uninformative
because the file was syncing twice per second by then. In the same
interval FDB's container wrote over 12 MiB in about 100 ms. Some
large writes recurred roughly 31 seconds apart in both key layouts.
Test whether diagnostic files share the write path.

## Plan

Keep the original keys and the HalfStep D setup, including all
instrumentation and the [deferred load](CONNECTION_FILL.md#additem-without-concurrent-delivery).
Change only the filesystem for the FDB client and server XML traces
and the offer timeline. In the disposable FDB container add
`--tmpfs /traces:size=384m`. Point both server log directories
(`-L`) to /traces and collect their XML there. Before launching the
client and offer driver in the fresh container run

```sh
mkdir -p /traces/client
ln -s /traces/client /tmp/client
ln -s /traces/write-timeline /tmp/write-timeline
```

At exit record `du -sb /traces` and check
`stat -fc "%n %T" /traces /tmp/data /tmp/txn`. The trace directory
must be tmpfs, both database directories overlayfs. Retain the same
memory limit. Keep fsync, SQL, storage and transaction queue settings
unchanged. Leave the sync probe in /dev/shm in both arms. This
changes writeback and memory pressure together.

Compare HalfStep D against Trace A and Trace B against HalfStep E.
Take the increase of the FDB cgroup wbytes over ten consecutive
sample intervals, about 100 ms. Use windows entirely inside offers,
including warmup. Select windows of at least 8 MiB. Within one second
of the current peak retain the larger value and its time. Start a new
peak at or beyond one second. Count queue syncs taking at least 20 ms
by start time in the 240 scored seconds. Omit negative durations.
Count sampled requests taking at least 30 ms from scheduled arrival
during the same scored intervals. Require fewer peaks, fewer long syncs,
fewer slow samples and lower worst stage p99 in both orders. Reject
errors, sampled retries, slow dispatch, failed reconciliation and
over 10% longer mean handler or drain time.

## Results

| Run | Peaks | Max MiB | Written MiB | Slow queue syncs | Samples ≥30 ms | Worst p99 ms | Mean handler ms | Drain s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| HalfStep D | 9 | 15.64 | 5,794 | 4 | 261 | 22.17 | 3.06 | 43.93 |
| Trace A | 0 | 6.34 | 5,677 | 4 | 404 | 75.22 | 3.38 | 48.02 |
| Trace B | 0 | 7.22 | 5,675 | 3 | 662 | 367.09 | 3.61 | 50.59 |
| HalfStep E | 8 | 14.45 | 5,798 | 4 | 167 | 22.22 | 3.00 | 42.37 |

The measured large writes disappeared in both orders. The trace
directories held 113 and 114 MiB at exit. The reduction in writes
during offers was of similar magnitude. Reject this as a latency
fix. Tail latency worsened in both comparisons. E was launched after
a space preflight declined the first start. Each run completed with
no HTTP errors, slow dispatches or sampled retries and reconciled
2,523,136 events, receipts and ACKs, 5,046,272 units and a frozen scan.

### When the queue formed

In Trace B, 400 of the 662 slow samples came from a single group
starting at 298.754 s. Among 25 samples due from 298.7 to 298.8 s
the mean connection wait was 3.76 ms. Mean head after version was
18.41 ms and mean commit 36.56 ms. The sample due at 298.754 s
waited only 19 µs for a connection, read for 39.73 ms and spent
36.39 ms committing. The first sampled acquisition over 40 ms
in this group was due at 298.793 s. The 91.86 ms WAL sync began
later, at 298.850 s. It cannot explain the onset by itself.

Queue sync calls had gaps of 20.68 and 42.47 ms starting at
298.760 and 298.781 s. From 298.9 to 299.0 s no sampled response
completed. Samples due in the following 100 ms averaged 370.69 ms
waiting for a connection. Timing by due time includes work that
happened later. An interval between calls does not establish why
they were absent. There was no guest discard in the surrounding
1.73 s. The initial stall remains unexplained.

### Large guest discards

Across the four runs above and HalfStep C and Short A and B, group
increases in the VM vda discarded-sector counter separated by at
most 100 ms. Keep groups of at least 512 MiB. All seven runs had
two such groups. The original keys put them at 167–168 and 249–250 s.
With shorter keys they moved to 194–195 and 287–288 s.

Select samples due from 100 ms before to 400 ms after the left
edge of the first affected device sample interval. Count requests
of at least 30 ms including warmup. Compare the same windows one
second earlier and later. Stage gaps reduce the later sample size.

| Offset | Slow / sampled | Fraction |
|---|---:|---:|
| −1 s | 3 / 1,792 | 0.17% |
| 0 | 522 / 1,792 | 29.13% |
| +1 s | 6 / 1,556 | 0.39% |

This exploratory association warrants tracing which files are removed
during compaction. It cannot identify the issuer. The VM device is
shared and the FDB cgroup discard counter did not advance. Two of
the 14 groups had no slow samples. Neither moving diagnostic writes
nor removing these discards would explain every long queue.

## Data

Run rows (`raw/trace-writes-local.jsonl`) extend the [key trial](SHORT_KEYS.md).
Maximum and trace are bytes. Peaks give relative end µs, bytes,
duration µs and slow queue starts within 100 ms either side. Sums
give elapsed µs, cgroup write bytes, guest write and discard bytes,
cgroup discard bytes and guest flush ms. Q counts scored queue
syncs, slow lists relative start and end µs with class q. Steps count
negative sync durations. Tall and count give slow samples and
acquisition waits of at least 50 ms.

Discard groups (`raw/large-discards-local.jsonl`) give start and end
µs, cgroup and device write bytes, guest discard bytes, discard and
flush ms, cgroup discard bytes and flush count. Counts give sample
count, slow count and maximum total µs in offset order.

Short groups (`raw/short-bursts.json`) retain groups of at least eight
samples. Ph gives sums in µs for dispatch, acquisition after dispatch,
version, head, staging, commit and remaining time. Ms gives means.
Sync gives maximum queue, WAL and other sync durations in µs. Gap
and engine are maximum intervals between queue calls and maximum
storage commit duration. Trace B onset (`raw/trace-onset.json`) gives
the largest group, bins of 100 ms (start µs, due and completed
samples, mean wait, version, head, commit and total µs, queue sync
count, maximum queue and WAL syncs by start and maximum storage
commit by end in µs), gaps over 10 ms, WAL intervals, engine ends
and durations, FLOW rows and [native traces](COMMIT_RETURN.md).

[File removals](FILE_REMOVALS.md) follows the discard timing with
a local RocksDB compaction trigger comparison.
