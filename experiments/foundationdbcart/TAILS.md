# Repeated direct writes on one local FDB

See [storage and delivery](STORAGE.md) for the single-process RocksDB
setup and build. Use fresh containers for each arm. Send three consecutive
50-second stages to the same database. The driver waits for every ACK
between stages and restarts only the HTTP generator. Each stage has ten
seconds of warmup and forty scored seconds. IDs continue across stages.
Keep the periodic full history audit, SQL and final reconciliation enabled.

```sh
RATE=6400,6400,6400 FDB_SAMPLE=1 ../../bin/fleet-lock bash stamped.sh direct-built
```

For each stage require HTTP and sampled ACK rates at least 99% of
offered load, no missed or failed commands, complete progress samples
and no sustained backlog growth. Calculate ACK/s from the first and last
samples inside the 40-second interval. A stage can drain successfully
and still fail these conditions. Evaluate tail latency in both run orders.

## Diagnosis

With the original 128 MiB Go soft limit per client process, the third
stage missed the ACK threshold and the backlog grew. The shared container
was throttled in 210 CPU periods between the first and last CPU samples
of stage three. FDB reported zero conflicts in the sampled portion of
that stage. All 1,025,536 events including seed reconciled to 2,051,072
units after draining. The initial diagnostic shell failed while selecting
trace lines after the audit passed. The FDB trace was also collected
directly before shutdown.

| Stage | HTTP/s | ACK/s | p95 ms | p99 ms | Peak pending | CPU periods throttled |
|---|---:|---:|---:|---:|---:|---:|
| 1 | 6,399.7 | 6,443.4 | 38.31 | 58.59 | 2,813 | 0 |
| 2 | 6,399.6 | 6,412.9 | 45.06 | 76.50 | 5,845 | 0 |
| 3 | 6,387.7 | 6,277.1 | 64.81 | 92.78 | 9,376 | 210 |

In two successive 60-second FDB trace intervals overlapping the load,
commit proxy p99 was 32.84 and 29.18 ms. Storage read p99 was 4.36
and 6.60 ms and read version p99 was 1.86 and 2.50 ms. These server
distributions cover different requests. They cannot be summed or
matched to particular HTTP responses.

For repeated stages, give the receipt collector 512 MiB of Go heap
budget because it retains the entire trial for reconciliation. Keep
the writer, subscriber, gateways, generator and live auditor at their
original 128 MiB each and keep the 5 GiB container limit.

The larger collector budget alone did not solve overload. In the next
run, the second stage opened 176,088 TCP connections between CPU
samples and hit the CPU quota in 432 periods. 28,139 warmup and 212,324
scored requests failed. The final audit found 785,073 confirmed writes,
136,602 stored without a confirmed reply and 103,861 missing after a
client error. No confirmed write was lost. The old audit test accepted
these counts because it classified failures. The direct trial now fails
on incomplete confirmation after printing the audit.

The bounded generator limits active connections to 128, matching its
idle pool. Each request is still scheduled independently. Waiting for
the transport counts against the three-second timeout and the reported
latency. Compare this change separately before testing grouped commits.

## Single-server writer comparison

The rejected grouping experiment combined queued requests across streams in
the same cell. It used eight local queues, each serving a subset of
shards. A drainer takes a prefix of up to eight distinct streams,
256 events or 1 MiB of requests, whichever bound comes first. It
never waits to fill a group. The queue and grouped commit are local
to one writer. Each log key, stream history, command outcome and
counter still uses its original shard or stream. New events share a
transaction stamp and receive unique ordinals. A replay keeps the
original token. Audit and delivery still compare full positions.

A stale member or invalid encoding contributes no writes. An FDB
conflict can retry the whole transaction. Hot streams may delay other
shards on the same queue. An interrupted client must retry the same
command ID because the shared commit may outlive a request. No
transaction crosses cells. The private switches do not migrate existing
data or change the public adapter or Fleet defaults.

The grouping tests covered lost replies, retries after a concurrent
write, multiple events per stream, a duplicate and stale or invalid
members. They passed with the race detector on both SSD engines.
Grouping lowered transaction starts but raised p95 in every stage.
The implementation was removed. Keep independent writes.

| Generator | Grouped | Stage | HTTP/s | ACK/s | p95 ms | p99 ms | Starts | Peak pending |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| Bounded | No | 1 | 6,399 | 6,397 | 40.75 | 93.44 | 270,748 | 3,098 |
| Bounded | No | 2 | 6,399 | 6,399 | 66.81 | 124.84 | 265,426 | 5,078 |
| Bounded | No | 3 | 6,399 | 6,360 | 45.00 | 96.28 | 272,498 | 3,391 |
| Bounded | Yes | 1 | 6,400 | 6,425 | 51.31 | 77.72 | 93,599 | 2,674 |
| Bounded | Yes | 2 | 6,399 | 6,403 | 106.97 | 149.28 | 87,243 | 3,021 |
| Bounded | Yes | 3 | 6,397 | 6,341 | 94.88 | 163.41 | 76,757 | 3,214 |

Transaction starts are FDB cluster counter differences from status
samples at 10 and 49 seconds and include other clients. In the
ungrouped bounded run each stage added just three TCP opens between
the first and last five-second CPU samples. The container had no
throttled periods between these samples. All events reconciled.

## Role separation

Use FDB_SPLIT=1 with the bounded driver to assign one FDB process to
storage and one to transactions. Both have the same machine and zone
ID. The processes share five container CPUs and 5 GiB. Their server
limits are 2,500 and 1,500 MiB. The storage cache remains 512 MiB and
the second process uses a 128 MiB cache setting. This changes process
placement and memory distribution within one shared budget. It adds
no failure domain or replica.
The [current split RocksDB driver](BLOCK_CACHE.md) also sets a
1,024 MiB block cache. Use FDB_BLOCK_CACHE_MIB=0 for the historical
comparisons here.

The [shared disk comparison](LOG_SYNC.md#postgresql-buffer-pressure)
varies the PostgreSQL projection's shared buffers independently with
`FDB_PG_SHARED_BUFFERS_MIB=256`. The compact default remains 32 MiB.

Check all nine status samples for the storage role on port 4500 and
the commit proxy, read version proxy and log on 4501. The first run
lowered the transaction process main-thread CPU share to around 30%
of one core. Storage used about 74% of one core in the last interval.
The final HTTP p99 reached 258 ms with both roles split. The repeated
split run also tripped the growing-backlog check in the first stage.
Separation alone failed the acceptance criterion.

## Full history range checks

The previous live audit reads each log page, then fetches one history
value per event. A million retained events require a million point
reads every pass. Layout 6 groups history keys by shard before stream
ID and version. A full audit captures the same immutable cut, then
reads that log and the corresponding history in bounded ranges.
Each expected key must have the exact stamped bytes. The count and
final log key must match the cut. A later append can sort before the
last history key, so new keys outside the expected set do not count
towards it. As in layout 4, independent settled reconciliation also
checks for unexpected rows. The renewal deadline stays 90 seconds
from the beginning of a full scan.

The map is released after each shard. Above 32,768 events or 8 MiB
of expected keys and values in a shard the auditor falls back to
point verification of the entire cut. The byte limit excludes map
overhead and temporary pages. A hot shard may lose the scan speedup.
This layout requires fresh data. Opening an older database with the
new flag, or opening layout 6 with it disabled, fails. A real migration
would require fencing old writers and rebuilding and verifying history
before switching clients. Changing the shard count still requires
explicit migration. The new setting is local to the experiment.

## Reproduce and interpret

Use the same builds and host lock as in STORAGE.md. Start a new database
for every row. Keep the bounded generator on for all commands below.
The split controls ran in the order bounded, splitA, splitB, boundedB
with the rejected grouped experiment after bounded. Split A used the
experimental writer build with grouping disabled. Split B and bounded B
used the original independent writer. Rate lists request fresh arrivals
on the same database, with a short drain between stages.

```sh
export FDB_BOUNDED_OFFER=1 FDB_SAMPLE=1 RATE=6400,6400,6400
../../bin/fleet-lock bash stamped.sh direct-built
FDB_SPLIT=1 ../../bin/fleet-lock bash stamped.sh direct-built
export FDB_RANGE_AUDIT=1
../../bin/fleet-lock bash stamped.sh direct-built
RATE=8192,8192,8192 ../../bin/fleet-lock bash stamped.sh direct-built
```

| Trial | p99 by stage (ms) | Sum of sampled FDB reads | Peak pending | Confirmed |
|---|---|---:|---:|---:|
| bounded | 93 / 125 / 96 | 3,028,557 | 5,078 | 1,025,536 |
| splitA | 52 / 58 / 258 | 3,053,112 | 5,498 | 1,025,536 |
| splitB | 82 / 51 / 102 | 3,379,762 | 3,821 | 1,025,536 |
| boundedB | 51 / 192 / 181 | 3,217,564 | 5,391 | 1,025,536 |
| scanA | 65 / 54 / 109 | 2,120,242 | 3,364 | 1,025,536 |

Read counts sum cluster operation counter differences from seconds 10
through 49 of each stage. They include deliveries and the live auditor.
Range verification reduced these reads by 30–34% relative to the two
bounded single-server controls. It completed six passes including seed,
the last in 18.59 seconds. It cleared all throughput and correctness
checks at 6,400/s. It did not consistently reduce both latency percentiles
in every stage. Changing the history key order can affect writes too.

At 8,192/s (scanMax) the first two measured intervals succeeded. In
the third 192,802 requests failed and the audit took 51.19 seconds.
The last successful renewal had started around 07:17:20 UTC. ACKs
stalled near its 90-second deadline until renewal at 07:19:00. SQL
reported 64 duplicates during recovery. Reconciliation found 1,101,534
confirmed events, 84,695 stored without confirmation and 108,107
missing after errors. All 1,186,229 stored events were acknowledged.
The direct trial failed as intended.

Local measurements (`raw/tails-local.jsonl`) include failed attempts.
The script exit flag alone cannot establish success. Times for the
stage starts are Unix milliseconds, drain is nanoseconds, ACK and HTTP
rates are per second, and audit completions are seconds from first
arrival. Status entries hold process class, run-loop utilization and
CPU cores in chronological order. The CPU column in each stage covers
the shared container between CPU samples, excluding PostgreSQL.

## Repeated arrivals at 8,192/s

All arms below use the range audit, 512 MiB fdbserver --cache-memory setting and
ssd-rocksdb-v1. Each starts with a new database. The workload creates
a fresh cart for every command. Its point reads for an absent stream
and command outcome are negative lookups. The generated RocksDB OPTIONS
file showed a fixed 11-byte prefix extractor. This prefix does not reach
the cart ID. During the second 60-second RocksDB metrics interval of
scanMax, only 1,034 of 3,181,610 prefix checks were useful. Enable
whole-key filtering on the storage process and check the generated
OPTIONS after seeding. The corresponding bloomMax interval had
3,338,155 useful filters for 1,396,113 keys read. A lookup can check
multiple tables. These counts are neither physical IOPS nor a ratio
of requests served from cache.

The filter avoided the large timeout runs in both 128-connection trials,
but both missed the third-stage HTTP and ACK thresholds. We also tried
raising both active and idle limits to 512 in a temporary generator
build. Single-process FDB then fell behind by 203,703 events at peak.
The checked-in bounded generator retains the limit of 128.

The server flag and the RocksDB block cache have separate measurements.
The third bloomMax interval reported a 4 GiB block cache capacity with
949,063,168 aggregate BlockCacheUsage bytes across column families
and zero write stall microseconds. Increasing
the configured capacity would not have addressed a full block cache in
that sample.

### First decisions

Layout 7 preserves layout 6's shard history and requires an atomic
head for every stream with a saved outcome. A first decision with no
events, including a rejection, writes an explicit empty head together
with its outcome. A first append writes its positive version as usual.
The writer reads the head with conflict tracking. Only a proposal at
version zero with an absent head may omit the outcome read. Two first
decisions race on the same head and the loser rechecks the outcome
on retry. An existing head at version zero still requires checking the
command ID. Other versions issue both reads concurrently. A retry at
expected version zero on an existing stream can cost a second read
round trip. This workload does not measure that penalty.

This assumes FDB atomicity and exclusive use of these writers. Removing
heads out of band could hide prior outcomes. Never mix the two layouts.
The layout check refuses to reopen a domain with a different setting.
A migration would need to fence writes and restore and verify a head
for every outcome-bearing stream, including streams without events.
This experiment uses fresh databases only. A hot stream still serializes
on its own head. No cross-cell state or background cache is introduced.

Run the following after the two builds in STORAGE.md. For the controls
omit FDB_HEAD_PROBE. Set FDB_SPLIT=1 for the separate transaction
process. Omit FDB_WHOLE_KEY to use the original prefix filter.

```sh
export FDB_BOUNDED_OFFER=1 FDB_SAMPLE=1 RATE=8192,8192,8192
export FDB_RANGE_AUDIT=1 FDB_WHOLE_KEY=1
FDB_HEAD_PROBE=1 ../../bin/fleet-lock bash stamped.sh direct-built
```

### Delivery and live audit

With FDB_STAGED=1 the two gateways initially probe just two shards per
Pull. They expand to eight and then to all 64 when necessary. A single
available shard at the end of the scan must still yield its grant.
The rejected 1,024-row variant changed only the live range auditor. Each read
transaction
collects up to 1,024 entries and stops after reaching 1 MiB of keys and
values, including the entry crossing the threshold. The size limit
does not bound the driver's own prefetch. The next page resumes strictly
after the last returned key. The per-shard cut, exact comparison,
fallback and expiry are unchanged. The original auditor uses 256 entries.

A short reply tail can hide a late audit renewal. The audit starts
a 90-second validity interval at the beginning of its scan and waits
30 seconds after finishing before scanning again. The sum of consecutive
scan durations plus 30 seconds is therefore a lower bound on the
time from the first start to the second completion. In pageA the last
two scans took 35.13 and 34.95 seconds. That left a gap of at least
10.08 seconds after the workload. All commands and ACKs had completed.
The throughput test passed, but the variant was discarded. Its private
build used the Large streaming mode with an iterator. A larger row limit
does not force the FDB client to retrieve that many rows in one batch.

The next experiment uses FDB_EXACT_AUDIT=1. It requests Exact streaming
mode from the first read for the original 256-row page, without changing
the 8 MiB fallback threshold or any integrity checks. The default Go
binding starts the request before GetSliceWithError changes the mode
for subsequent batches. The range auditor consumes the entire page.

```sh
export FDB_HEAD_PROBE=1 FDB_STAGED=1
../../bin/fleet-lock bash stamped.sh direct-built
FDB_EXACT_AUDIT=1 ../../bin/fleet-lock bash stamped.sh direct-built
```

### Results at 8,192/s

Trial summaries (`raw/ceiling-local.jsonl`) extend the earlier scanMax
record. Storage metrics (`raw/filters-local.jsonl`) cover completed
60-second intervals where trace data was collected. The bloom512 and openA
failures have no storage trace. The split prefix means separate storage
and transaction processes in the same container. All arms except scanMax
and splitScanMax use whole-key filtering. Only the 512 rows raise the
connection limit. All rows from headA onward use layout 7.
All rows from stageA onward also use staged shard probes. The
rejected page variant ran between stageA and stageB. Exact followed stageB. Subsequent runs kept Exact enabled.

Read counts include the subscriber and auditor. Compare them only
when similar amounts of work completed. The minimum sampled ACK rate
is rounded for display. Errors count failed measured HTTP requests.
Renewal is the largest lower bound in seconds across completed scans.
Reject any observed bound reaching 90 seconds in addition to the
throughput, backlog and reconciliation criteria above. Small bounds
alone cannot prove continuous availability between observations.

| Run | Reads | Errors | Min ACK/s | p99 by stage (ms) | Peak pending | Renewal (s) | Pass |
|---|---:|---:|---:|---|---:|---:|---|
| scanMax | 2073145 | 192802 | 5003 | 81 / 87 / 3048 | 13051 | 99.9 | no |
| bloomMax | 2353895 | 0 | 8002 | 87 / 180 / 735 | 6769 | 76.8 | no |
| splitScanMax | 1859869 | 366400 | 4948 | 58 / 3040 / 3062 | 7541 | 91.2 | no |
| splitBloomMax | 2395897 | 0 | 8068 | 185 / 74 / 466 | 4627 | 70.1 | no |
| bloom512 | 2008830 | 87279 | 3522 | 101 / 3037 / 246 | 203703 | 108.1 | no |
| splitBloom512 | 2325674 | 0 | 6706 | 146 / 109 / 197 | 64245 | 93.5 | no |
| headA | 1504263 | 0 | 8173 | 65 / 80 / 87 | 3200 | 62.1 | no |
| splitHeadA | 1448916 | 0 | 8158 | 44 / 165 / 401 | 4811 | 79.6 | yes |
| stageA | 1204355 | 0 | 8144 | 58 / 71 / 282 | 6938 | 64.9 | no |
| pageA | 1299825 | 0 | 8162 | 143 / 73 / 66 | 2931 | 100.1 | no |
| pageB | 1222671 | 0 | 8091 | 80 / 90 / 418 | 64038 | 96.7 | no |
| stageB | 1212351 | 0 | 8095 | 74 / 73 / 184 | 6149 | 63.7 | no |
| exactA | 1225626 | 0 | 8179 | 56 / 80 / 109 | 3448 | 60.4 | no |
| exactB | 1227464 | 0 | 8147 | 70 / 76 / 78 | 4153 | 62.6 | no |
| fourA | 1160451 | 0 | 7976 | 66 / 435 / 476 | 7053 | 78.1 | no |
| fourB | 1205258 | 0 | 7864 | 64 / 68 / 1166 | 7392 | 68 | no |
| openA | 1283047 | 27453 | 7564 | 73 / 281 / 3007 | 4238 | 85.8 | no |
| parallelA | 1230902 | 0 | 8172 | 66 / 100 / 73 | 4118 | 61.7 | no |
| parallelB | 1231879 | 0 | 8166 | 64 / 81 / 130 | 4078 | 61.8 | yes |

The new head check cut sampled reads by 36% compared with bloomMax
on one server and by 40% in the split pair. The first single-server
trial still failed the final backlog trend. In splitHeadA all three
stages met the rate and backlog checks, but p99 reached 401 ms.

With staged probes, changing only the first audit range request from
Large to Exact reduced third-stage p99 from 184–282 ms to 78–109 ms.
Both Exact runs still failed the backlog trend. In temporary builds
we tried four subscriber workers instead of two (fourA and fourB).
Both missed the ACK target. Disabling the single in-flight Pull limit
with four workers (openA) resulted in 893 sampled FDB conflicts and
27,453 HTTP failures. Of those requests 18,133 were stored and 9,320
were missing. No confirmed request was lost. The experiment stopped
on that failure. Keep two workers and the existing Pull limit.

A second discarded variant (parallelA and parallelB) kept two workers
and one in-flight Pull. It initiated lane probes before waiting for the
audit key and used AddReadConflictKey on the selected snapshot lane
instead of fetching it again. Both engines passed the interleaved grant
conflict test. One trial met all checks, the other still showed a rising
backlog in the last stage. Both reached about 1.23 million sampled reads,
similar to Exact, and neither consistently reduced the peak backlog
or HTTP tail. The retained implementation still performs the ordinary
conflict read.

### Follow-up at 7,680/s

Use the retained two-worker setup with the same 64 shards. Both runs
used the previous comparison binary with parallel Pull disabled.
Keep the 99% minimum (7,603.2/s), all three stages, audit deadline
and backlog checks. A complete run must reconcile 1,217,536 events
including seed and 2,435,072 units.

```sh
export FDB_BOUNDED_OFFER=1 FDB_SAMPLE=1 RATE=7680,7680,7680
export FDB_RANGE_AUDIT=1 FDB_WHOLE_KEY=1 FDB_HEAD_PROBE=1
export FDB_STAGED=1 FDB_EXACT_AUDIT=1
../../bin/fleet-lock bash stamped.sh direct-built
```

| Run | HTTP/s | ACK/s | p95 ms | p99 ms | Peak pending | Last drain ms |
|---|---|---|---|---|---:|---:|
| steadyA | 7678.6 / 7678.4 / 7678.7 | 7680.9 / 7659.6 / 7635.7 | 40 / 48 / 180 | 51 / 62 / 213 | 7122 | 419 |
| steadyB | 7679.1 / 7673.9 / 7679.1 | 7717.3 / 7688.7 / 7633.0 | 43 / 44 / 78 | 57 / 67 / 140 | 5157 | 433 |

Both trials met all stage checks and reconciled all events, units and
ACKs with zero HTTP errors, lost or unconfirmed writes, invalid records
or duplicate receipts. The largest observed renewal bounds were 66.2
and 63.3 seconds. This is a 20% higher passing offer than the earlier
6,400/s run. The trials do not isolate a 20% improvement in maximum
capacity since the earlier configuration was not tested at every rate.

The third-stage tail still rose in both runs. At 8,192/s neither
retained Exact run passed the backlog check even though all events
settled. This is an unresolved latency and delivery limit under
repeated fresh-cart writes. These measurements do not cover updates
on existing carts, larger datasets, multi-host FDB or AWS.

See [delivery timing and projection trials](DELIVERY_PHASES.md) for the
follow-up at 8,192/s.
