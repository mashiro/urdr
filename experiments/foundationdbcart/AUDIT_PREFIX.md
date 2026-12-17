# Crossing the shard audit limit

At b81acd7, 32,768 small events fit in the [bounded shard
comparison](SHARD_AUDIT.md). One more event switched the entire
shard to 256-row log pages and one history lookup per event.
Exceeding the 8 MiB comparison budget also discarded every row
already decoded. Test whether the verifier can reuse that work
without carrying any state between audits.

## One shard

In disposable copies of the experiment before and after the change,
apply [the fixture](raw/audit-prefix.patch) with
`patch -p1 -F0 <raw/audit-prefix.patch`. Build the densesystem test
binary as in stamped.sh with the first-write overlay. Run
`-test.run '^TestCliff$' -test.v` once on a fresh local FDB 7.4.8
single database per build and engine, with three CPUs, 3 GiB
container memory, 2 GiB server memory, 128 MiB cache and 256 MB
reserved. The fixture writes only the log, history and counter via
stageRecord and a counter set in the same transaction. It uses up
to 512 distinct stream IDs per commit, in a different order from
their history keys. No application traffic or delivery runs here.

Rows (`raw/audit-prefix-local.txt`) give build, engine, cumulative
count, pass, ReadTransact calls and elapsed microseconds including
renewal. Show medians of passes 1 through 3 after pass 0 at each size.
The call counts include the cut read and exclude the renewal write.

| Events | Calls before → after | ssd-rocksdb-v1 ms before → after | ssd ms before → after |
|---:|---:|---:|---:|
| 32,768 | 2 → 2 | 45.5 → 45.1 | 38.2 → 37.8 |
| 32,769 | 130 → 3 | 352.1 → 45.0 | 308.3 → 46.0 |
| 49,152 | 193 → 66 | 531.8 → 228.1 | 472.0 → 206.4 |
| 65,536 | 257 → 130 | 821.3 → 439.4 | 808.8 → 372.3 |
| 65,537 | 258 → 131 | 990.7 → 429.0 | 846.4 → 389.7 |

## Verification boundary

Retain at most 32,768 entries within the same 8 MiB encoded comparison
budget. Verify the prefix against the history range, then use point
checks from the next log entry through the original count and last
key. The final token must still identify that last key. A prefix has
no durable effect by itself. A retry or expiry restarts the prefix
from the original cut. If the byte limit interrupts a log page, its
pending successor cannot serve as a history page.

TestStampedRangeTail previously saw 32,769 history point checks.
It now requires one while another stream commits after cut selection.
Removing the tail history record must halt delivery. TestOwnerRangeByteLimit
checks for a missing final prefix record after a partial page with a
pending request. This budget bounds encoded comparison data. Map and
page overhead are additional. History is sorted by stream, so the
range can also read tail entries. As history grows the individual
tail lookups still dominate. Repeating a full history scan for each
prefix would introduce quadratic work.

## Extended AddItem workload

Use the [read-ahead setup](AUDIT_SHARDS.md) with fresh databases,
the same direct writer, two delivery gateways and the prefix auditor.
Keep the 512 MiB storage cache, separate transaction process, 64 shards,
192 connections, default storage commit interval, whole-key filtering,
one Pull slot and two workers. Retain the HEADS, VISIT and offer probes.
Omit the scheduler sampler and engine tracing. In a disposable copy of
stamped.sh allow six rates by changing the upper repeat count from two
to five and raise the outer timeout to 800 seconds. Repeat 8,192/s six
times. Each stage includes ten warmup seconds and forty scored seconds.
The 65,536 seed plus 2,457,600 offers covers 2,523,136 different carts.
Keep the per-stage checks from [the shorter test](TAILS.md). ACK/s
uses the first and last one-second progress observations in scored time.

For the frozen comparison, run TestAuditComparison with only the true
entry in its reuse loop. Use the two test binaries in prefix, base,
base, prefix order after full reconciliation and stopping the periodic
auditor, subscriber and writer. Require lower elapsed time in both
pairs on unchanged data. Each arm retains the 128 MiB Go memory target
for that comparison. Do not infer live capacity from drained scans.

The first extended run (`raw/audit-prefix-timeout.txt`) used a 768 MiB
collector target. Stages one, two and four grew pending. Stage six
completed 8,191 HTTP requests/s with p99 372 ms but only 7,440 ACK/s.
A 32.505 s audit left a 27.495 s pause, then the next scan needed
40.088 s. Renewal missed its 90 s deadline by about 10 s. The ACK
count stayed at 2,483,696 from elapsed 46.005 to 55.523 s. The
subscriber reported 91 and 85 duplicate inputs to SQL. Delivery
caught up 6.532 s after offers ended. All six scored windows had
40 samples and no HTTP errors. Even though final progress showed
2,523,136 committed and acknowledged, walkDense failed with FDB
error 1031 before reconciliation. SQL totals and token equality
are unverified for this run. No frozen comparison ran on this data.

The repeat (`raw/audit-prefix-repeat.txt`) raised the collector target
to 1,280 MiB. Stage six had 6,747 ACK/s and peak pending 55,409.
The 24.72 s and 44.99 s audits plus a 30 s pause also missed renewal.
The subscriber reported 209 duplicate inputs. SQL matched 2,523,136 receipts and 5,046,272 units and the full
indexed audit confirmed all records. The final progress read failed
with error 1031, so this run also failed.

Both logs reported out of memory and loss of the first process
sampled by the CPU loop (storage). The final scored status snapshots
showed 2,406 and 2,429 MiB used by storage against its 2,500 MiB
limit. RSS was lower. Status samples (`raw/audit-prefix-status.txt`)
give trial, stage, second, then used, limit and resident bytes and CPU
cores for storage and for the transaction process, followed by
cumulative reads and conflicts. The snapshots precede the failures.
They do not identify an allocation responsible for either exit.

In the third run (`raw/audit-prefix-memory.txt`) restore the 768 MiB
collector target. Raise the storage process limit to 3,500 MiB and the
container limit from 5 to 6 GiB. Keep the 512 MiB cache. Sample RSS
every two seconds (Unix milliseconds, storage KiB, container current
bytes, container OOM kills). No OOM kill was recorded. This time
stage five had 182,777 HTTP errors and 29,912 slow dispatches. Stage
six missed the ACK threshold. The two slowest adjacent audits took
40.12 and 39.77 s, separated by about 19.88 s. The subscriber reported 291 duplicate inputs. Final progress matched
2,425,033 commits and ACKs, including seed. SQL matched the same
receipt count and 4,850,066 units. Of the failed requests, 84,674
were persisted and 98,103 were absent. The direct workload failed
its confirmation check. No frozen comparison was run. Do not
attribute the HTTP errors to the changed limits from one trial.

Repeating those limits (`raw/audit-prefix-large.txt`) produced 40,257
HTTP errors in stage four. Of these, 23,317 persisted and 16,940
were absent. The subscriber reported 44 duplicate inputs. FDB
progress and SQL matched 2,506,196 commits, ACKs and receipts with
5,012,392 units. No confirmed record was lost in either run with
the larger limits. Neither run passed. In the third and fourth
runs the first HTTP failures occurred before the entire database
could hold 32,768 events on every shard. Fixing the abrupt change
in reads per shard cannot by itself remove this overload.

## Same total at a lower offer rate

Keep the larger process and container limits. In a fresh database
run eight stages (`raw/audit-prefix-paced.txt`) of 6,144/s instead of
six of 8,192/s, allowing seven rate separators. Use the same pre-set
threshold of 99% (6,082.56/s) and all other checks unchanged.

| Stage | HTTP/s | p95 ms | p99 ms | ACK/s | Peak pending |
|---|---:|---:|---:|---:|---:|
| 1 | 6143.8 | 16.9 | 28.7 | 6173.8 | 2293 |
| 2 | 6143.8 | 19.2 | 31.4 | 6167.4 | 3105 |
| 3 | 6143.7 | 25.3 | 46.4 | 6147.7 | 1759 |
| 4 | 6143.3 | 36.5 | 58.3 | 6117.5 | 2422 |
| 5 | 6143.0 | 39.9 | 57.4 | 6150.3 | 2352 |
| 6 | 6143.6 | 61.0 | 165.2 | 6132.5 | 3915 |
| 7 | 6143.7 | 36.5 | 58.0 | 6161.1 | 2606 |
| 8 | 6142.2 | 33.7 | 52.2 | 6133.1 | 2272 |

There were no HTTP errors, slow dispatches or reported duplicate
inputs. Each stage had 40 scored progress samples. All stages drained
within 433 ms and all completed audit pairs renewed within 84 s.
Stage four failed the growth check with consecutive pending means
889.2, 955.5 and 1,708.3. This run does not qualify as sustained
capacity. All 2,523,136 records, SQL receipts and ACKs matched and
SQL reported 5,046,272 units. Storage RSS reached 2,654 MiB during
the run including the frozen comparison. No container OOM kill
appeared in the samples.

Each frozen scan verified the same committed and ACK counts before
and after. The prefix build took 10.709 and 10.775 s, the original
38.081 and 38.141 s. That is 72% shorter on average. Calls to
ReadTransact fell from 9,949 to 1,821. The result measures a drained
database on one local host. The four higher-rate failures and the
remaining individual tail lookups rule out extrapolating this
improvement to end-to-end throughput or arbitrary log sizes.

See [RocksDB cache measurements](BLOCK_CACHE.md) for the storage memory investigation and updated split driver default.
