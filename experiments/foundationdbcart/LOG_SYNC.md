# What overlaps a slow commit?

Revisit [Original A and B](RENEWAL.md). Group valid [FLOW samples](OFFER_TIMELINE.md)
by GotConn in the 100 ms before the first scheduled request with
over 500 ms of acquisition. The 13 samples in A averaged 8 ms in
Read minus Version and 22 ms in Commit. One bin earlier the six
samples averaged 76 and 19 ms. The 20 samples in B averaged 26 and
123 ms immediately before the crossing. These requests may finish
after the crossing. There is no consistent ordering of the two
delays. The queue was already forming before callers in that cohort
could reach the three second HTTP timeout. Later invalid samples
cannot tell us how much retries or new connections amplified it.

Onset rows (`raw/queue-start-local.json`) give A and B in order.
Each bin contains its start relative to the crossing in ms, valid
count by schedule, mean acquisition, count by GotConn, mean Version,
Read minus Version, Commit and Serve by GotConn in ms, and mean
concurrent head reads by HEADS time. Null means no observations.

## Local probes

Repeat [Half](RENEWAL.md#live-comparison) at 51e9423. Use a new
single-replica RocksDB database per trial, 1,024 MiB block cache,
separate storage and transaction processes in the same Linux guest,
192 HTTP slots, direct AddItem writes, two delivery workers and one
Pull slot. Keep all six 50 s stages at 8,192 offers/s, dropping the
first 10 s of each for latency and rate comparisons. Keep SQL, ACK,
live audit and frozen verification enabled.

In a disposable copy apply [the path filter](raw/local-sync.patch)
with `patch -p1 -F0`. Build with
`gcc -O2 -Wall -Werror -fPIC -shared server_sync.c -ldl -o sync.so`
in the trial image. Mount at /diag and set LD_PRELOAD=/diag/sync.so
on both fdbserver commands only. Check a 4 KiB dd with conv=fdatasync
under each data directory and one outside them. The original yielded
zero records and the changed filter yielded the two expected successes.
Dump /dev/shm/syncs before exit. The probe times real fsync and
fdatasync calls. It adds measurement overhead and does not observe
other I/O paths or attribute a sync to an individual transaction.

Group by txn/logqueue-*, data/storage-* ending in .log (WAL), other
data/storage-* and remainder under /tmp. Merge overlapping intervals
within each class. Verify all 76,800 scheduled sample positions and
reconcile every scored ten-second bin with WRITES. For one attempt,
Commit can start no earlier than GotConn + Read + Stage and no later
than receipt of headers minus Commit. Use the intersection of possible
commit intervals trimmed by 5 µs at each end for the lower overlap
estimate. Use the union padded by 5 µs, capped at Commit duration, for
the upper estimate. These allow for rounding and assume aligned guest
clocks. Repeat with each request shifted by ±250 ms. Divide by summed
commit time, counting concurrent requests separately.

## Initial observations

| Control | Queue syncs | Syncs ≥20 ms | Commits ≥20 ms in sample | Sum of long commits (s) | Queue overlap | −250 ms | +250 ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| Sync A | 136,887 | 35 | 295 | 14.32 | 72.8–75.4% | 13.3–14.2% | 11.9–13.1% |
| Sync B | 133,958 | 35 | 304 | 13.63 | 67.6–69.6% | 11.0–11.7% | 12.3–13.2% |

Each control had 61,440 valid scored samples. In B, the 502 queue
syncs starting during a storage WAL sync averaged 807 µs versus 307 µs
otherwise. Only two of those 502 took at least 20 ms. Overlap makes
the log worth testing but cannot establish how much waiting a change
will remove. A shared VM stall can delay both operations.

## Two independent changes

1. Sync B, Buffer A, Buffer B, Sync C. Set
   `--knob_rocksdb_use_direct_reads 0` on storage alone. Verify
   use_direct_reads changes from true to false in OPTIONS-* while
   use_direct_io_for_flush_and_compaction stays true. This allows
   [OS caching of reads](https://github.com/facebook/rocksdb/wiki/Direct-IO).
   Require fewer storage process read_bytes.
2. Sync C, Batch A, Batch B, Sync D. Restore direct reads. Use
   `--knob_commit_transaction_batch_interval_min 0.002` on the
   transaction process alone. Double the [1 ms minimum](https://github.com/apple/foundationdb/blob/3ce230b69616/fdbclient/ServerKnobs.cpp#L713-L717)
   for [adaptive batching](https://github.com/apple/foundationdb/blob/3ce230b69616/fdbserver/CommitProxyServer.actor.cpp#L2823-L2832).
   Require at least 15% fewer queue syncs and lower summed time in
   sampled commits of at least 20 ms.

In both comparisons require lower mean acquisition and lower worst
stage HTTP p99 in each adjacent pair. Allow at most 10% more peak
pending or mean age through ACK. Keep the same service checks,
including 99% of target for both HTTP and ACK, no growing backlog,
no errors or slow dispatch, complete reconciliation and renewal under
90 s. No change to sync policy or delivery guarantees.

## Results

Read is the storage process read_bytes delta in MiB over the whole
offer period. File is peak sampled cgroup file memory in MiB during
that period. Wait is mean acquisition over valid scored samples.
Age is mean recorded-to-ACK age. HTTP p99 is the worst scored stage.
Growing lists stages flagged by the existing backlog check. It
compares the last three ten-second means within each stage.

| Run | Read | File | Wait ms | HTTP p99 ms | Pending peak | Age ms | Growing |
|---|---:|---:|---:|---:|---:|---:|---|
| Sync A | 2,885 | 230 | 7.22 | 145.9 | 26,684 | 317 | none |
| Sync B | 2,970 | 236 | 12.77 | 503.7 | 40,521 | 425 | none |
| Buffer A | 2,283 | 870 | 9.50 | 172.4 | 36,766 | 439 | 1, 4 |
| Buffer B | 1,914 | 972 | 27.23 | 589.2 | 9,810 | 305 | 1 |
| Sync C | 2,971 | 228 | 27.41 | 503.9 | 37,143 | 446 | none |
| Batch A | 2,758 | 218 | 9.00 | 338.5 | 18,035 | 322 | 4 |
| Batch B | 2,859 | 254 | 18.34 | 427.4 | 11,419 | 352 | none |
| Sync D | 3,085 | 239 | 17.63 | 469.8 | 50,284 | 523 | 1 |

Buffer reduced process read_bytes by 23% and 36%. The second pair
had a higher p99 and both Buffer runs failed the backlog check.
In B the stage 1 means were 1,085, 1,143, 1,333 and 1,419 pending.
The same direct-read controls varied from 146 to 504 ms in worst
p99 even before the batching test. Keep direct reads.

Batch reduced queue syncs from 124,807 to 90,328 and from 127,516
to 83,527. Counts taking at least 20 ms barely moved (38 to 37 and
36 to 36). Sampled time in long commits fell from 16.51 to 13.85 s
in A but rose from 13.40 to 14.79 s in B. Mean acquisition rose in
the second pair. Keep default batching.

## Shared disk follow-up

During Batch B, slow queue syncs often recurred roughly four or six
seconds apart. Sample both container cgroups separately. From inside
each container read /sys/block/vda/stat and /sys/fs/cgroup/io.stat
on persistent descriptors with pread at offset zero. Record guest
CLOCK_REALTIME µs before reading and elapsed µs for the pair, write
the row to docker exec stdout and sleep 10 ms. Use the single 254:0
line's wbytes. Both processes share the Linux guest disk. PostgreSQL
stores the application's projection and receipts here. It is absent
from the AddItem transaction but writes on the same device.

Use every sliding ten-interval window. Select the largest wbytes
delta fully inside a scored stage. Merge windows with at least
32 MiB of writes and count scored logqueue syncs taking at least
20 ms that intersect the union. Keep calls with both ±250 ms
controls covered. Window overlap is coarse and includes the time
around a burst. The PostgreSQL sampler started about 64 seconds
into Batch B. Treat it as exploratory. Confirm independently in
Sync D with both probes running before scored load. The other
earlier runs lacked this extra instrumentation.

In Batch B the PostgreSQL windows covered only 4.61 s of scored
load, yet overlapped 31 of 34 eligible slow syncs. Neither shifted
control overlapped any. The trial cgroup containing FDB peaked at
15 MiB per window and had no such bursts. At one live check,
pg_stat_io reported 1,662,083,072 bytes of normal client relation
writes with zero writebacks. The background writer had written
258,965,504 bytes and requested 31,552 blocks of writeback.
These are PostgreSQL counters, distinct from cgroup I/O.

Compare Sync D to Flush A and Flush B to Sync E. On Flush alone
add `-c backend_flush_after=512kB` to the postgres:19.0 command.
[PostgreSQL documents this setting](https://www.postgresql.org/docs/19/runtime-config-resource.html#GUC-BACKEND-FLUSH-AFTER)
as a request for earlier writeback by individual backends. The
default of zero failed the settings check. Verify the new setting
and keep shared_buffers at 32 MB, fsync and synchronous_commit on.
Keep the original FDB batching and direct reads. Require at least
50% less peak PostgreSQL write volume per window and fewer slow
queue syncs, plus the same wait, p99, pending, age and service
criteria as before.

| Run | PG peak MiB | PG total MiB | PG writes | Slow syncs | Overlap | Wait ms | Worst p99 ms | Peak pending | Age ms | Growing |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| Sync D | 159 | 9,316 | 536,776 | 36 | 30 | 17.63 | 469.8 | 50,284 | 523 | 1 |
| Flush A | 29 | 17,176 | 1,901,474 | 32 | 0 | 103.78* | 3,037.9 | 10,085 | 462 | 4 |
| Flush B | 33 | 17,727 | 1,966,302 | 23 | 0 | 12.28 | 689.6 | 8,105 | 435 | 4 |
| Sync E | 155 | 9,233 | 514,078 | 38 | 31 | 14.32 | 358.5 | 24,813 | 370 | 2 |

PG totals and write counts are cgroup wbytes and wios over the
entire offer period. All shifted counts were zero. Flush eliminated
the overlap and reduced the peaks but nearly doubled write volume.
In Flush B, time with cgroup I/O pressure (some) in the FDB container
rose to 9.98 s from 4.96 s in Sync E. Keep backend_flush_after off.

\* Flush A had 57,550 valid scored samples. Its final stage had
124,463 HTTP errors, 4,180 slow dispatches and 4,917 in-window
successes/s. Valid timings omit failed requests. Of the failed
requests 75,817 persisted and 48,646 were missing. All 2,398,673
confirmed requests including seed persisted. SQL and ACK matched
2,474,490 persisted events. Renewal reached 90.99 s. The incomplete
workload failed before the frozen comparison. Do not count this
as success or assume all errors were caused by earlier writeback.

## PostgreSQL buffer pressure

Sample PostgreSQL every five seconds with a persistent psql connection
starting partway through Flush B, then for the full subsequent runs.
The first sample after offers in Sync E had 263 MiB of receipts,
200 MiB of position index and 147 MiB of unique cart index.
Normal client relation writes had reached 14,409 MiB with 1,981,948
client relation evictions. Repeated page writes are plausible but
the counters do not distinguish individual pages.

Compare Sync E to Pgcache A and Pgcache B to Sync F. Set only
shared_buffers to 256 MB for Pgcache. Verify it with SHOW, retaining
backend_flush_after at 0, fsync and synchronous_commit on, container
limit 900 MiB and unchanged FDB settings. Require at least 50% fewer
normal client relation write bytes, lower PostgreSQL cgroup wbytes,
fewer slow queue syncs and the same service and latency criteria.

| Run | Client MiB | Evictions | PG total MiB | Slow syncs | Overlap | Wait ms | Worst p99 ms | Pending peak | Age ms | Growing |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| Sync E | 14,409 | 1,981,948 | 9,233 | 38 | 31 | 14.32 | 358.5 | 24,813 | 370 | 2 |
| Pgcache A | 99 | 67,060 | 3,850 | 14 | 8 | 8.94 | 247.6 | 6,134 | 237 | 1, 3 |
| Pgcache B | 101 | 67,510 | 3,839 | 12 | 6 | 6.76 | 125.7 | 5,544 | 239 | none |
| Sync F | 14,287 | 1,968,115 | 9,305 | 42 | 32 | 38.94 | 534.9 | 11,198 | 377 | 4 |
| Pgcache C | 103 | 67,904 | 3,869 | 11 | 4 | 12.72 | 426.3 | 6,886 | 236 | 1 |

The larger buffer reduced PostgreSQL cgroup write volume by 58%
and 59%, and the worst p99 by 31% and 77% in adjacent pairs. In
Pgcache B exclude one queue sync with a backwards CLOCK_REALTIME
interval of 499 µs at 285.585 s. Clock adjustments can affect these
measurements. Compare totals as well as backend counters. The
checkpointer wrote about 273 MiB by the first sample after offers
in both larger-buffer trials versus 6 MiB in both controls. Some
dirty data may still be cached at the end. This five-minute test
cannot establish sustained gains once the working set grows further.

Pgcache A failed the backlog trend criterion even though its worst
drain was under 300 ms. Keep 32 MiB as the local compact default.
To reproduce the larger buffer set FDB_PG_SHARED_BUFFERS_MIB=256
for stamped.sh direct-built or burst-built. It accepts a positive
decimal MiB count. Choose a size that leaves room for other memory
in the 900 MiB container. Test arguments with
`bash stamped-cache-test.sh`. The first two trials replaced the
literal 32MB in a disposable script. Repeat as Pgcache C using the
new environment variable, with all probes and the same six-stage
diagnostic overlay. The ordinary driver still accepts up to three
stages. No change to Fleet or the application database contract.

The extra run confirmed the reduction in writes and long syncs,
but stage 1 tripped the backlog check. Stage 4 had a 426 ms p99.
In its first scored ten seconds the slowest 26 of 2,560 sampled
requests spent 11.364 of 12.083 aggregate seconds acquiring HTTP
connections. Handler time was 0.615 s including 0.385 s in Read
and 0.229 s in Commit. These requests waited behind earlier ones.
Their timing alone cannot explain why those connections stayed busy.
An audit ran from 161.965 through 184.642 s, starting 775 ms into
that bin. The driver recorded the following WRITES totals in µs
in the [original order](WRITE_TIMING.md).

```text
WRITES 1 26 0 [12083014 12204 11363716 614944 385148 206 229417 26 53199]
```

All three Pgcache trials had zero HTTP errors, 2,523,136 confirmed
events, matching ACK and SQL receipts, 5,046,272 units, zero duplicate
inputs and a successful frozen scan. The lowest scored stage across
them reached 8,174 HTTP successes/s and 8,150 ACKs/s rounded.
Only B passed every service check. The local I/O improvement does
not establish higher capacity or predict behavior with a separate
projection disk.

See [the connection occupancy analysis](CONNECTION_FILL.md) and the
[diagnostic without concurrent monitoring queries](CONNECTION_FILL.md#no-concurrent-diagnostic-queries)
for the remaining connection waits.

## Data

Trial rows (`raw/log-sync-local.jsonl`) keep the [renewal](RENEWAL.md)
pass, stage and audit summaries. Phase gives valid count and summed
acquisition µs per scored ten seconds. Device contains samples
bracketing load within 1.5 s, including warmup and gaps. Sample once
per second in this order:

- Relative ms, storage /proc/PID/io syscr, syscw, read_bytes, write_bytes.
- Cgroup memory.stat anon, file, workingset_refault_file, pgmajfault.
- Cgroup pressure totals in µs for I/O, memory and CPU, some then full.

Peak is the file high sample and rss is the largest two-second
memory.current sample over the whole run, both in bytes. These
include other processes in the container. Guest read_bytes cannot
measure physical SSD traffic on the host.

Times gives statistics by file class for calls starting in scored
windows. Each array holds count, sum, median, p95, p99, p99.9, max
in µs and count ≥20 ms. Cross splits queue syncs by whether the start
falls in a storage WAL sync (inside then outside), with the same
statistics at shifts 0, −250 and +250 ms. Groups covers valid samples,
Commit ≥20 ms and Read minus Version ≥20 ms. Each includes sample
count, summed Commit µs and results by file class then shift. Triples
are lower and upper summed overlap µs and count with positive lower
overlap. Rejoin records split by concurrent metric lines during dump.

Writeback rows (`raw/writeback-local.jsonl`) give slow queue sync
intervals in µs relative to the first offer. Data gives PostgreSQL
then FDB container sample bounds, peak window start, end and bytes,
merged burst intervals intersecting scored time, covered scored µs,
overlap count and µs at shifts 0, −250 and +250 ms, maximum scored
window duration, mean sampler read time in µs and eligible count.
Totals gives whole load then scored stages, null when unavailable.
Each has start and end ms, PostgreSQL cgroup MiB written and write
operations, guest vda MiB written, write and flush time counters
in ms and MiB discarded. Use the first sample at or after each
boundary. Device counters include other containers.

Where present, sql in the writeback file gives the last sample before
load, first after offers and final sample before teardown. Each has
relative ms, receipts, position index and cart index bytes, then
pg_stat_io write_bytes for normal client relation writes, background
writer relation writes, checkpointer relation writes and WAL, client
relation evictions and pg_stat_checkpointer.num_requested. Null
means the sample was outside the observation interval.
