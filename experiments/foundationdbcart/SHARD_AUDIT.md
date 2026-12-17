# One read version per bounded audit shard

The [delivery timing runs](DELIVERY_PHASES.md) exposed a late renewal
during a long scan. Test whether repeated read transactions for adjacent
pages can be removed while keeping the full comparison. Use the same
[load and backlog criteria](TAILS.md), including the original 90-second
validity period from scan start. At 8,192 offered/s each scored stage
must sustain at least 8,110.08 HTTP completions and ACKs/s.

With FDB_SHARD_READ=1, first read the count and last log key together
as before. For the original trials on nonempty shards of at most 32,768 events, use one
additional read transaction for the log and history pages through that
cut. If the callback retries or a page starts at least one second into
the attempt, discard the comparison and restart at the original cut
with independent page transactions. The one-second check cannot cancel
an in-flight read. Keep the 8 MiB comparison budget and the original
point checks on overflow. A mismatch still fences delivery. No claim
of one simultaneous snapshot across shards is made.
The [updated reader](AUDIT_SHARDS.md#read-one-page-ahead-within-a-shard)
overlaps one page request with local verification and checks the
window again before consuming it. The trials below predate this change.
For larger shards the [prefix reader](AUDIT_PREFIX.md) now retains the
checked prefix and uses point checks only on the remainder.

## Frozen database

After the first new trial drained and passed final reconciliation, stop
the subscriber and periodic auditor in the disposable container. Compare
four passes on the same 1,294,336 events. Verify unchanged commit and ACK
totals. Count calls to ReadTransact, including cut selection. These counts
exclude internal retries and do not measure physical I/O.

| Order | Read version | Calls | Elapsed µs |
|---:|---|---:|---:|
| 1 | per page | 10244 | 4484177 |
| 2 | per shard | 128 | 3366087 |
| 3 | per shard | 128 | 3950371 |
| 4 | per page | 10244 | 4787510 |

The new passes used 98.75% fewer calls and took 25% and 17% less time
than the adjacent controls. The same records still pass through the
binding, tuple and protobuf codecs and history comparison.

## Reproduction

Use the offline images and host lock from [storage](STORAGE.md).
Run each arm on a fresh database. Only the first new trial needs the
extra comparison after the final audit.

```sh
../../bin/fleet-lock bash stamped.sh sql-test
../../bin/fleet-lock bash first-write.sh
export RATE=8192,8192,8192 FDB_SAMPLE=0 FDB_BOUNDED_OFFER=1
export FDB_RANGE_AUDIT=1 FDB_WHOLE_KEY=1 FDB_HEAD_PROBE=1
export FDB_EXACT_AUDIT=1 FDB_STAGED=1 FDB_SPLIT=1 FDB_STATEMENT=1
../../bin/fleet-lock bash stamped.sh direct-built
FDB_SHARD_READ=1 FDB_COMPARE_AUDIT=1 ../../bin/fleet-lock bash stamped.sh direct-built
FDB_SHARD_READ=1 ../../bin/fleet-lock bash stamped.sh direct-built
../../bin/fleet-lock bash stamped.sh direct-built
```

## Under load

Stage data (`raw/shard-audit-local.jsonl`) follows TAILS.md. BaseA used
the preceding build. Subsequent trials used the new binary with shard
reads enabled only for ShardA and ShardB. The script pass field reports
completion and reconciliation, not the stricter load criteria.

| Run | HTTP p99 ms | ACK/s | Rising backlog | Last drain ms |
|---|---|---|---|---:|
| splitBaseA | 84 / 78 / 66 | 8197.28 / 8169.86 / 8204.56 | false / false / false | 205 |
| splitShardA | 45 / 81 / 144 | 8192.2 / 8204.27 / 8175.34 | false / false / false | 206 |
| splitShardB | 57 / 95 / 458 | 8176.1 / 8183.84 / 8058.82 | false / true / true | 502 |
| splitBaseB | 44 / 229 / 103 | 8208.7 / 8119.83 / 8208.65 | false / true / false | 209 |

All four runs reconciled 1,294,336 events and ACKs with 1,294,336 SQL
receipts and 2,588,672 units, with zero HTTP errors, lost, invalid or
unconfirmed writes. The largest sums of adjacent scan durations plus
the 30 s pause were 57.86, 47.20, 53.35 and 66.47 seconds in run order.
These are lower bounds. Live passes covered different amounts of data.

Only BaseA and ShardA passed all load checks. In ShardB the last scan
ended around second 39 of stage three. Committed events rose from
1,260,983 to 1,265,949 between seconds 46 and 47 while the backlog
grew from 2,769 to 4,086. The final ten-second HTTP p99 reached 486 ms.
The status probe at second 49 measured a 1.75 ms commit and a 2.93 ms
read. It cannot explain the earlier stall. Reducing scan overhead alone
did not reliably improve delivery or response latency.

## Comparison cost

A local CPU benchmark uses 16,384 records in memory, one event per
stream, ordered by stamp with permuted stream IDs. The transaction
double serves 256-row pages. The tuple and protobuf codecs are real.
Run from this directory, with the offline Go module cache and host lock.

```sh
GOMAXPROCS=3 ../../bin/fleet-lock bash owner-test.sh -run '^$' -bench '^BenchmarkRangeComparison$' -benchmem -count=3
```

For the original comparison, run the benchmark file with range.go
from 943983e. The profiled measurements below used only the first
ownerfake build, with CPU and memory profiling enabled. In that run
the key builder accounted for 32.7% of sampled allocated bytes
including its callees. The previous implementation rebuilt the shared
key prefix and recomputed the shard after validation on every row.

Compute the history prefix once. Keep the packed stream ID and version
as the map key and the binding's Go-owned value alongside its stamp.
Charge the full key and stamped value against the original byte budget.
Compare the history prefix, suffix, stamp and complete payload. Tests
include embedded zero bytes in stream names, different versions,
truncated stamps and mutations to the transaction version, ordinal
and payload.

| Comparison | ms per pass | Bytes per pass | Allocations per pass |
|---|---|---:|---:|
| Full keys and copied values | 8.793 / 8.783 / 8.699 | 14775478 | 311501 |
| Suffix and retained values | 5.925 / 5.896 / 5.899 | 8484060 | 180430 |

The medians on an Apple M3 fell 33% in elapsed time and 43% in
allocated bytes. This excludes FDB, transport, cgo and storage.

On a new frozen database with the same event count, elapsed microseconds
were 4,262,898 / 3,098,200 / 3,345,931 / 4,542,554 in the same page,
shard, shard, page order. These are separate databases across builds.
The faster isolated comparison does not establish an equivalent
end-to-end improvement.

| Run | HTTP p99 ms | ACK/s | Rising backlog | Last drain ms |
|---|---|---|---|---:|
| splitSuffixA | 44 / 138 / 197 | 8203.42 / 8186.79 / 8214.51 | true / false / false | 220 |
| splitSuffixB | 42 / 56 / 73 | 8174.68 / 8177.40 / 8165.59 | false / false / true | 416 |

Every stage passed the HTTP and ACK rate criteria. Both trials still
failed the backlog criterion. The last three means grew from 901.7 to
981.5 to 1,126.5 in A's first stage and from 1,394.5 to 1,452.1 to
1,586.1 in B's third stage. Both trials reconciled the full event and
unit totals with no HTTP errors, lost, invalid or unconfirmed events.
The largest adjacent scan duration sums including the pause were
52.76 and 46.14 seconds. Keep the comparison optimization independent
of the experimental shard read option.

## Driver concurrency

The local driver schedules every request independently and includes
connection waits in the reported HTTP time. At 8,192 requests/s, a
pool of 128 connections can spend an average of 15.625 ms per request
holding a connection at full occupancy. With 192 connections this
becomes 23.4375 ms. This arithmetic is a budget, not measured service
time. An earlier 512-connection trial on a different build overloaded
delivery. Try a smaller increase and retain every delivery check.

Build as above and keep the exported flags. Replace only the driver
setting for the shard-read trial.

```sh
FDB_BOUNDED_OFFER=192 FDB_SHARD_READ=1 ../../bin/fleet-lock bash stamped.sh direct-built
```

The two exploratory trials used a temporary driver build setting both
active and idle limits to 192. The confirmation uses the selectable
limit in the repository. Value 1 still selects 128 and 0 leaves the
active pool unrestricted. The server, subscriber, 64 shards, CPU,
memory, audit frequency and request deadline are unchanged.

| Run | HTTP p99 ms | ACK/s | Peak pending | Last drain ms |
|---|---|---|---:|---:|
| splitLimitA | 44 / 64 / 81 | 8178.18 / 8184.06 / 8217.95 | 5321 | 210 |
| splitLimitB | 62 / 65 / 71 | 8199.73 / 8170.13 / 8175.06 | 3831 | 210 |
| splitLimitConfirm | 43 / 185 / 75 | 8200.99 / 8193.61 / 8196.84 | 6102 | 233 |

All nine stages sustained at least 8,188.7 HTTP completions/s and
8,170.1 ACKs/s. No HTTP errors, lost, invalid or unconfirmed events
were seen. The three final audits matched 1,294,336 events, ACKs and
receipts and 2,588,672 units each. The largest sums of adjacent scan
durations with the pause were 57.93, 52.26 and 46.18 seconds.

Both exploratory runs passed. The confirmation failed the stage-one
backlog criterion with successive means of 1,077.1, 1,115.6 and
1,154.2. Peak pending was higher in the confirmation than in either
128-connection suffix run. The larger pool remains an experimental
option. These trials neither establish stable capacity at 8,192/s
nor isolate a change to the underlying FDB commit rate.

See [subscriber stalls](PULL_STALL.md) for the follow-up on ACK progress.

## Exact page size at b9bdd06

The [previous 1,024-row experiment](TAILS.md) used Large mode and
an iterator. Now vary only the row limit of the Exact request with
per-shard read versions. Keep full byte comparison, restart after
a one-second window, 8 MiB fallback and the original expiry.
The limit bounds row count. An individual page can exceed the
comparison budget before fallback, particularly for wide records.
Use the small cart fixture only.

In a disposable copy of this directory apply the [test patch](raw/audit-pages.patch)
with `patch -p1 -F0 <raw/audit-pages.patch`. Use the [audit load](AUDIT_LOAD.md)
instrumentation with the [visit patch](ACK_VISITS.md), 40-second
startup and no fault injection. TestStampedGridBoundary writes 1,280
records and expects two pages before removing history entry 1,025.
It observed five pages on the original. Both ssd and ssd-rocksdb-v1
passed the patched race suite and detected the missing record.

### Repeated scans with writes stopped

Only for grid enable FDB_COMPARE_AUDIT=1. After all stages and
reconciliation, stop the subscriber and periodic auditor. Retain the
1,294,336-event database. Run the six permutations of the three
limits. Each block includes a fresh 256-row baseline. Require at
least five wins, median elapsed ratio below 0.90, median allocated
bytes ratio at most 1.10 and unchanged ReadTransact counts to
advance to a live trial. Choose the lowest median ratio.

| Rows | Wins | Median seconds | Median paired ratio | Median allocated MB | Median allocations |
|---|---:|---:|---:|---:|---:|
| 256 | — | 2.869 | 1.000 | 1115.53 | 15697638 |
| 512 | 5 | 2.514 | 0.848 | 1114.92 | 15619342 |
| 1024 | 6 | 2.223 | 0.773 | 1087.75 | 15579710.5 |

Each SCAN (`raw/audit-pages-local.txt`) gives limit, ReadTransact
calls, microseconds, allocated bytes, allocation count and GC cycles.
The last three are process-wide Go runtime deltas. They exclude native
allocation and do not measure peak memory. All passes used 128 calls
and the final progress totals were unchanged. This is a repeated
comparison on one database with warm caches.

### Live comparison

Use the load portion of grid as the first control. Run wideA, wideB
then normalB with independent databases. Prefix only the periodic
gateway command containing -audit-log with PRIVATE_PAGE=1024 for
the two wide trials. Keep the ordinary 256 limit for controls.
Require both new trials to pass rate, backlog, drain, renewal and
integrity checks. Require lower event-weighted mean age through ACK,
lower mean pending over all twelve scored windows and a shorter
longest completed periodic audit in each pair. Reject more than
10% regression in either overall peak pending or final HTTP p99.

| Run | Rows | Longest audit s | Mean age ms | Mean pending | Peak pending | Final HTTP p99 ms | Min ACK/s | Pass |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| grid | 256 | 15.29 | 180.96 | 1431 | 5000 | 106.57 | 8175 | yes |
| wideA | 1024 | 13.51 | 229.68 | 1839 | 5983 | 113.83 | 8151 | no |
| wideB | 1024 | 13.14 | 227.05 | 1831 | 5437 | 111.10 | 8170 | no |
| normalB | 256 | 20.61 | 239.54 | 1943 | 6747 | 131.54 | 8164 | no |

Keep 256. Both wide scans finished sooner but age and pending went
in opposite directions across pairs. Stage one in wideA and normalB
and stage two in wideB had rising backlog. In wideB 708 stage-one
requests were sent over 50 ms late, further limiting interpretation.
The largest adjacent scan sums including the pause were 52.22,
49.42, 49.43 and 59.46 seconds. Each trial reconciled 1,294,336
events, SQL receipts and ACKs, and 2,588,672 units. Each captured
1,228,800 unseeded events through ACK without duplicate receipts,
command errors, lost, invalid or unconfirmed events.

Load rows (`raw/audit-pages-live.jsonl`) extend the [visit data](ACK_VISITS.md).
The locks array records each storage process StorageMetrics snapshot
as milliseconds since the first offer, zero-based scored stage or -1,
ReadsTotalActive, ReadsTotalWaiting and ReadNormalWaiting. Each run
had 24 scored snapshots. Only three had waiters, all at 70 active
reads. There were 55 waiting in wideB stage three and 76 and 9 in
normalB stages two and three. Five-second snapshots can miss short
queues. They do not establish the cause of the delay. The 55-waiter
observation was outside the stage with slow dispatch.

All three occurred after a scan had finished, by about 8.3, 3.2
and 2.2 seconds respectively, before the next scheduled scan.
Lowering only the auditor's read priority would not directly remove
those queues. The command and subscriber read paths also need
attribution outside the scan windows.

See [writer read bursts](READ_BURSTS.md) for higher-frequency sampling and storage commit intervals.
