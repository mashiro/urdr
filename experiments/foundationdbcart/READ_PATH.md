# Storage reads behind first AddItem decisions

Use the [mode 2 direct write trial](WRITE_TIMING.md) at ecc58c6.
Each fresh local database has 65,536 seeded events. Offer 8,192 independent
AddItem calls/s through three consecutive 50-second stages with a
10-second warmup each. Keep all 64 shards, both gateways for delivery,
the two workers, the single Pull slot, the 192-connection budget, the
live full audit and final reconciliation. The local Docker container
shares five CPUs and 5 GiB across the driver, application, gateways,
auditor and both FDB processes. PostgreSQL 19 runs separately.
These results measure a single copy on one host.

Compare A and B with the matching readBase letter. Require all
[load checks](TAILS.md) including ACK progress in each stage, a lower
mean Read minus Version in the final selected requests and at most
10% higher last-stage HTTP p99 and whole-run peak pending in both
comparisons. The mean uses the same 104 requests selected by time
to headers in each stage. It includes client scheduling and storage.
The HTTP percentile covers all scored calls including response bodies.

## RocksDB readers

Run four, eight, eight and four readers in order. For eight append
`--knob_rocksdb_read_parallelism 8` to storage_args next to the existing
whole-key filter in a temporary copy of stamped.sh. After reconciliation
and before the container exits, run the following inside it.

```sh
ps -T -p "$storage" -o tid,time,comm
grep -hE 'RocksDB|StorageMetrics|ReadLatency|CommitLatencyMetrics|GRVLatencyMetrics|ProcessMetrics' /tmp/trace*.xml
```

Check RocksDBReadThreads and the number of fdb-rocksdb-re threads.
Each of the four threads used 9 or 10 whole CPU seconds over the
process lifetime. Each of the eight used 5. The sampled flow locks
showed no read waiters and RocksDB reported zero StallMicros.
The last complete 60-second storage ReadLatencyMetrics p99 was 5.86,
6.34, 6.47 and 9.06 ms in run order. These intervals include other
queries and do not coincide with scored stages.

| Trial | Last HTTP p99 ms | Selected acquisition ms | Selected Read minus Version ms | Peak pending | Growing stages |
|---|---:|---:|---:|---:|---|
| readBaseA | 61.52 | 28.63 | 22.32 | 2482 | 1 |
| readEightA | 70.15 | 40.27 | 22.77 | 3092 | 2 |
| readEightB | 87.68 | 72.74 | 11.71 | 3463 | 2 |
| readBaseB | 123.88 | 94.22 | 20.49 | 5700 | 1, 2 |

Keep four. The second pair improved against a slower control, while
the first regressed. Both eight-reader runs failed the backlog test.
The optional subscriber phase tick at the end of readEightB landed
exactly at 50,000 ms. The preceding ten-second window had nine such
ticks. Omit subscriber phase estimates throughout. The separate
progress and WRITES windows were complete.

## Reads during update processing

In the [pinned storage server](https://github.com/apple/foundationdb/blob/3ce230b69616/fdbserver/storageserver.actor.cpp#L713-L766),
atomic additions collect keys for eager reads. Repeated keys within
an update group are deduplicated. The server then
[reads value prefixes](https://github.com/apple/foundationdb/blob/3ce230b69616/fdbserver/storageserver.actor.cpp#L7699-L7729)
through the storage engine. The stamped writer increments a shard
count on each successful new event. In the last stage, the two
controls averaged 6,695 and 5,564 eager keys/s alongside 15,335
and 13,947 engine gets/s. These server counters include other work.
They do not measure physical disk operations or latency saved by
removing a read. The slower control actually processed fewer update
batches per second and fewer eager keys.

## Transaction client

Build a temporary writer with the first-write overlay. At the start
of every commitStamped callback before the first Get, return any
error from `tx.Options().SetReadYourWritesDisable()`. All reads here
precede mutations. Keep normal head conflicts, replay checks, stale
decision rejection and returned commit stamps. Run the first-write
race binary with `-test.run '^Test(Stamped.*|CombinedRead)$'` on both
ssd and ssd-rocksdb-v1 before load. Both suites passed.

| Trial | Last HTTP p99 ms | Selected acquisition ms | Selected Read minus Version ms | Peak pending | Growing stages |
|---|---:|---:|---:|---:|---|
| nativeA | 59.17 | 41.63 | 25.72 | 2938 | 1 |
| nativeB | 79.14 | 45.20 | 24.33 | 4607 | 1 |

Reject this variant. HTTP p99 fell against both controls but the
selected residual rose in both comparisons. The first-stage backlog
grew in both trials. Controls ran before this pair, so timing drift
is a possible confounder.

All six trials above reached at least 8,141.85 HTTP completions/s
and 8,142.70 ACKs/s in every scored stage. Each reconciled all
1,294,336 committed events, ACKs and SQL receipts and 2,588,672
units. No HTTP errors, invalid, lost or unconfirmed events were
reported. All 184,320 scored write samples were valid and entered
the callback once. None of these runs passed every load check.

## Evidence

The trial data (`raw/read-path-local.jsonl`) uses the WRITES schema
from [write timing](WRITE_TIMING.md). readerCPU holds whole seconds
per thread. Server event end times are milliseconds since the first
warmup began. FDB latency fields are seconds. mainCPU is storage
main thread CPU seconds per elapsed second in five-second samples.
Storage rows retain the following StorageMetrics fields for complete
intervals inside each scored stage. Use the arithmetic mean of their
reported rates for comparisons.

1. End milliseconds since the stage started and elapsed seconds.
2. Rates of AtomicMutations, EagerReadsKeys, KVGets, GetValueQueries,
   GetRangeQueries, EmptyQueries, KVScanBytes, UpdateBatches and ReadsRejected.
3. QueryQueueMax and VersionLag as reported.

## Two local writers

Start a second copy of the original direct writer on port 8081 inside
the same container. Check both processes before and after load.
In an isolated driver use one HTTP client with both connection limits
set to 96 per host. Route index i to port 8080 plus `(i ^ (i >> 5)) & 1`.
The distribution test checks each 10-second interval for 40,960
arrivals and 1,280 timing samples per process. Simple alternation
would send every timing sample to the same process. Keep the original
ID permutation, workload, FDB options and combined CPU quota. Use the
same acceptance criteria and original single-writer controls above.

| Trial | Last HTTP p99 ms | Selected acquisition ms | Selected Read minus Version ms | Peak pending | Growing stages |
|---|---:|---:|---:|---:|---|
| dualA | 89.96 | 62.71 | 25.62 | 5563 | 2 |
| dualB | 115.28 | 80.13 | 24.72 | 4908 | 2 |

Reject this change. Both selected residuals increased. Both runs grew
a backlog in stage two. The first stage of dualB had 300 slow dispatches
and the driver flagged it as limited. Both runs reached the rate
thresholds and reconciled all expected counts with zero HTTP errors,
lost, invalid or unconfirmed events. Splitting the pool also prevents
one process from borrowing idle slots from the other. The comparison
does not isolate native client CPU time.

## Sharing physical counter keys

Test whether deduplicating the keys used by atomic adds reduces
storage work. Keep the original four readers, writer, 64 independent
log positions, 64 checkpoint lanes and per-shard counts. Require
both comparisons to pass every load check, reduce final-stage eager
reads/s by over 25%, lower selected acquisition plus Read and limit
regressions in final HTTP p99 and peak pending to 10%.

Use an isolated Go overlay on a fresh database for each run. Replace
layout 7 with trial layout 807. For the seed and commitStamped, encode
the increment for shard j as follows.

```go
delta := make([]byte, 64)
binary.LittleEndian.PutUint64(delta[(j%8)*8:], n)
tx.Add(g.key("counter", j/8), delta)
```

Read the same key for Pull, Passed, auditLog and sysProgress. Require
64 bytes when present and pass only the selected eight bytes to the
original count decoder. Keep the existing read conflict modes.
During final reconciliation require all eight physical keys and
compare the 64 individual totals with logs and ACK checkpoints.
Rebuild the gateway and all test roles with the same mapping. The
driver is unchanged. A new race test submits two identical proposals
per shard concurrently through two gateway handles with 1 through 7
events depending on shard. Require a passing audit, eight 64-byte
values, the expected counts and rejection of a different layout.
The original binary produced 64 keys. The overlay passed on both
engines, including the existing stamped race suite.

This technique depends on the fixed trial bound. Even if all 1,294,336
events occupied one lane, its sum would fit in eight bytes. FDB adds
the entire little-endian value. Overflow could carry into the next
lane. The experiment provides no general overflow protection. Eight
shards now share a physical key and a hot shard adds traffic to that
key. Moving existing data would require fencing writers, transforming
the counts and validating each checkpoint before reopening.

| Trial | Eager keys/s | Engine gets/s | Selected acquisition + Read ms | HTTP/s | ACK/s | HTTP p95 / p99 ms | Peak pending |
|---|---:|---:|---:|---:|---:|---|---:|
| readBaseA | 6695 | 15335 | 52.44 | 8191.58 | 8195.37 | 41.21 / 61.52 | 2482 |
| vectorA | 3553 | 12203 | 53.48 | 8191.40 | 8193.41 | 38.29 / 53.39 | 3109 |
| readBaseB | 5564 | 13947 | 117.56 | 8173.18 | 8206.32 | 84.56 / 123.88 | 5700 |
| vectorB | 3479 | 12093 | 52.57 | 8191.45 | 8186.81 | 41.65 / 59.65 | 2803 |

Only peak pending covers all stages. The other columns cover stage
three. Eager keys fell 47% and 37% while atomic mutations stayed near
8,192/s. Total engine gets fell 20% and 13%. Both HTTP tails fell,
but the controls differed substantially and ran before this pair.
With the offered rate fixed, these runs cannot establish a gain in
maximum throughput.

Reject adoption. The first trial increased peak pending by 25% and
slightly increased selected acquisition plus Read. Its last three
ten-second means in stage one were 942.9, 1,005.0 and 1,310.9.
The second trial failed in stage two with 1,024.2, 1,094.7 and
1,104.5. Both trials passed the rate checks and reconciled all
1,294,336 events, ACKs and receipts and 2,588,672 units without
HTTP errors, slow dispatches, lost, invalid or unconfirmed writes.
The original layout and all load thresholds remain unchanged.

See [ACK visits](ACK_VISITS.md) for the time spent waiting between grants.

## Fixed prefix and negative head reads

Use the unrestricted [head read instrument](READ_BURSTS.md) on
7ba6336, the original HTTP/1.1 offer path and normal commit interval.
Compare plainB, prefixA, prefixB and prefixControlB. The first control
also followed the [HTTP/2 trials](OFFER_PROTOCOL.md). Each trial has a
new database. Run the stamped race tests on RocksDB with the new
prefix before load. Add `--knob_rocksdb_prefix_len 40` only to the
storage process in prefixA and prefixB. Keep whole-key filtering in
all arms. Check the stored OPTIONS files after load. Do not change
prefix settings on a populated database from this experiment.

The [pinned engine](https://github.com/apple/foundationdb/blob/3ce230b69616/fdbserver/KeyValueStoreRocksDB.actor.cpp#L235-L256)
configures a fixed prefix and memtable prefix filters as well as
whole-key filters for point lookups. The default 11-byte prefix is
shared by all cart heads. For the fixture, packed string elements
dense, shop, shop-1 and head use 7, 6, 8 and 6 bytes. The next tag
and 12-byte ID end at byte 40, counting from one. This setting
depends on the test keys. The change can also affect unrelated
families. MemtableHit and MemtableMiss count lookup outcomes and
do not directly count negative lookups saved by the prefix filter.

Require qualification and lower mean Read minus Version on all
10,240 final-stage samples in each pair, lower final HTTP p99 and
at most 10% growth in peak pending or event-weighted mean age at ACK.
This uses the same requests for both elapsed durations. It includes
client scheduling and validation and does not measure disk latency.

| Run | Bytes | Read minus Version ms | Last HTTP p99 ms | Age ms | Peak pending | Qualified |
|---|---:|---:|---:|---:|---:|---|
| plainB | 11 | 6.05 | 146.1 | 243.3 | 6068 | yes |
| prefixA | 40 | 4.26 | 229.7 | 188.1 | 6027 | no |
| prefixB | 40 | 5.56 | 163.2 | 271.9 | 6806 | no |
| prefixControlB | 11 | 6.94 | 726.2 | 276.8 | 6655 | yes |

Keep 11. The measured read component fell 30% and 20%. The direction
of HTTP p99 changed between pairs. In prefixA, 160 calls started
over 50 ms late in stage three. In prefixB pending rose in stage two.
In prefixControlB, 273.54 ms of the selected final calls' 307.39 ms
to headers was spent acquiring a connection. All four trials confirmed
1,294,336 events, receipts and ACKs and 2,588,672 units, including
seed, with zero errors or duplicates and complete visit timing.
The largest adjacent renewal lower bound was 62.97 seconds.

Rows (`raw/fixed-prefix-local.jsonl`) extend the read burst format.
The prefix array contains the three extracted lengths. Each bloom
entry gives relative end microseconds, MemtableHit, MemtableMiss,
BloomFilterPrefixChecked, BloomFilterPrefixUseful, BloomFilterUseful,
BloomFilterFullPositive, BloomFilterTruePositive and BlockCacheDataMisses.
Both prefix counters were zero in the final intervals across all
four runs. They do not establish a mechanism for the timing change.
Each offers row contains offsets in ms from stage start of the last
CPU samples at or before start and before second 50, then deltas in
TCP opens, retransmissions, CPU microseconds and throttled periods.
