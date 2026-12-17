# RocksDB block cache and the split storage limit

The [extended tests](AUDIT_PREFIX.md) lost a process during final
verification. The split storage server has a 2,500 MiB memory limit.
Passing `--cache-memory 512MiB` still left the RocksDB block cache
at 4 GiB. The [engine default](https://github.com/apple/foundationdb/blob/3ce230b69616/fdbclient/ServerKnobs.cpp#L518-L523)
sets a separate [LRU capacity](https://github.com/apple/foundationdb/blob/3ce230b69616/fdbserver/KeyValueStoreRocksDB.actor.cpp#L155-L163).

The local stamped.sh driver now sets FDB_BLOCK_CACHE_MIB=1024 by
default for split RocksDB. Set it to 0 to omit the knob and repeat
older runs. Positive values set the RocksDB block cache in MiB for
direct or burst runs using ssd-rocksdb-v1. Leave room for other
allocations. The unsplit default and ssd are unchanged. Check the
command without starting containers with `bash stamped-cache-test.sh`.
The test initially failed on the missing option and again when the
split default still inherited the engine setting.

## Reproduction

Start from fd9960b with the driver change. Repeat the
[eight-stage setup](AUDIT_PREFIX.md#same-total-at-a-lower-offer-rate)
on fresh databases, using the prefix auditor throughout. Include one
frozen prefix comparison after successful reconciliation. Keep the
512 MiB server cache setting in all runs. Add
`--knob_rocksdb_metrics_delay 5` to storage_args. Save RocksDBMetrics
from /tmp/trace*.xml on exit, including failure. Check BlockCacheSize
on every sample for port 4500. Keep the same two-second memory sampler.

Run base and cap with a 3,500 MiB storage limit and 6 GiB container.
Only change the block cache from the engine default to 1,024 MiB.
Then repeat cap with the normal 2,500 MiB limit and 5 GiB container
(small). In again also sample storage /proc/PID/io, cgroup memory.stat
and pressure every second. Use the latter setup for fast with six
stages at 8,192/s. All target 2,523,136 events including seed.
Require lower peak RSS and peak process memory reported by status,
no memory exits and full reconciliation. Score workload eligibility
separately with the [previous gates](AUDIT_PREFIX.md), including
at least 99% HTTP and ACK rates, no errors or slow dispatch, backlog
trend, drain and renewal.

## Memory

[The engine](https://github.com/apple/foundationdb/blob/3ce230b69616/fdbserver/KeyValueStoreRocksDB.actor.cpp#L1251-L1264)
aggregates BlockCacheUsage across column families. In cap it reached
2,048 MiB while BlockCacheEntryStats for the cache itself reported
about 1,024 MiB. Use the latter for occupancy. Entries are sampled
and rounded, sometimes several seconds old. Do not add their size
to RSS. The previous [bloomMax](TAILS.md) figure was the aggregate.

| Run | Cache limit MiB | Final occupancy MiB | Peak RSS MiB | Peak status used MiB | Data hits | Frozen s |
|---|---:|---:|---:|---:|---:|---:|
| base | 4096 | 2222 | 2667 | 2921 | 83.34% | 10.64 |
| cap | 1024 | 1022 | 1621 | 2312 | 83.20% | 10.73 |
| small | 1024 | 1024 | 1603 | 2115 | 80.18% | failed before scan |
| again | 1024 | 1021 | 1633 | 2346 | 83.39% | 10.77 |
| fast | 1024 | 1022 | 1655 | 2198 | 82.36% | 10.81 |

Data hits divide summed hits by summed hits and misses for data
blocks in metrics intervals ending between the first stage start and
the last offer window end. This includes warmup and between-stage
drains. Status used is sampled three times per stage. RSS covers the
entire run, including final reconciliation. In base, peak RSS during
offers was 2,284 MiB. Near the last offer, the cache reported 1,710
MiB. The last sample after the offers reported 2,222 MiB, including
2,130 MiB of data blocks. In cap the corresponding readings were
1,024 and 1,022 MiB. Maximum RSS fell by 39% across that pair with
little change in the pooled data hit fraction. Neither the memory
sampler nor the logs showed a memory exit in any trial. All reported
zero RocksDB StallMicros. This does not exclude slow reads.

## Delivery and errors

| Run | Min HTTP/s | Min ACK/s | Worst stage p99 ms | Peak pending | Longest audit s | Largest renewal span s |
|---|---:|---:|---:|---:|---:|---:|
| base | 6141.9 | 6116.9 | 442.4 | 6058 | 35.64 | 85.46 |
| cap | 6140.1 | 6114.2 | 159.4 | 3171 | 32.86 | 85.01 |
| small | 1417.1 | 887.7 | 5203.9 | 219137 | 85.39 | 135.20 |
| again | 6140.2 | 6118.6 | 205.6 | 3705 | 34.60 | 85.89 |
| fast | 8133.6 | 8031.5 | 540.5 | 17187 | 30.36 | 89.54 |

The span estimate adds two adjacent successful audit durations and
the scheduled pause between them. It excludes scheduler delay. Only
cap passed all gates. Base grew pending in stages three and four.
Again grew pending in stages one, four and eight. Fast grew pending
in stages two and four and missed 8,110.08 ACK/s in stages three
and six. Its worst p99 was in stage three. The I/O some pressure
fraction for the whole container was 1.59% in that scored stage
and 3.00% in stage five. Neither again nor fast showed memory
pressure in those scored intervals. These observations do not
identify the cause of the latency spikes.

Small failed the direct confirmation check. Stage seven had 185,081
HTTP errors. Of those, 50,624 were persisted and 134,457 absent.
The subsequent drain after stage eight took 51.66 s. SQL reported
956 duplicate inputs across four batches. Reconciliation found
2,388,679 receipts and 4,777,358 units. Confirmed writes had no
loss. Final progress recorded 2,388,679 ACKs. Successful client
visit logs plus seed came up 256 short. The logs alone cannot explain
that difference. The 85.39 s scan started about 26 seconds into stage seven,
after transaction progress had already slowed. Do not attribute
the start of that slowdown to the long audit. Its late renewal
contributed to the separate delivery stall. This run had no device
sampler. In each other trial 2,523,136 events, ACKs and SQL receipts
matched with 5,046,272 units, no duplicate inputs and no HTTP errors.

The cache setting corrects a memory budget mismatch on this local
fixture. It does not bound total process memory or establish sustained
capacity. Keep the previous audit deadline, failure checks and storage
durability settings.

## Data

One row per trial (`raw/block-cache-local.jsonl`) records first stage
start in Unix milliseconds. Other timestamps are relative milliseconds.
Summary gives each stage start, warmup, measured cohort, backlog,
drain nanoseconds, ACK/s, successful visit count by event and summed
age in microseconds, and progress observations (stage ms, committed,
ACKed, pending). The top-level acked field sums successful client
visits excluding seed. Final holds the last two database progress
observations, independent of the client logs. SQL
gives receipt and unit counts. Scan gives frozen read transaction
calls and elapsed microseconds. Audit pairs give wall finish truncated
to seconds and elapsed ms. RSS rows give time, storage KiB, container
current bytes and OOM kills. Status rows give second within stage,
storage used, limit and RSS bytes, CPU cores and cumulative cluster
reads and conflicts. Rocks rows start with time followed by fields
in the listed order. Entries contain time, cache usage, data, filter
and index sizes in MiB and seconds since collection. Missing sizes
are null. Device rows give time, storage syscr, syscw, read and write
bytes, cgroup anonymous and file bytes, file refaults and major faults,
then cumulative some and full stall microseconds for I/O, memory
and CPU. Use differences from first to last observations within each
scored interval for pressure fractions.

The [audit priority test](AUDIT_PRIORITY.md) compares periodic low-priority reads with the same cache limit.
