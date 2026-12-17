# Normalize the SQL history copy

The history-copy table repeats the same source as text in both
indexes. Its position key contains the source again. Bind each
source once to a generated bigint inside this projection and keep
the position as source-local binary data in its unique index.
Keep the complete source-scoped record and checksum in the body.
Both uniqueness constraints, rejection of changed duplicate writes
and SQL durability must survive. Reject a foreign or noncanonical
position before COPY. On a retry after restart use the same integer
mapping and original typed result.

Run on a new table and subscriber so that an existing checkpoint
cannot be reused against an empty copy. Rebuilding requires replay
from the authoritative log and validation before redirecting reads.
Restore the mapping together with its data. Never reassign its IDs.
This has no impact on the application API, FDB, or another cell's
recovery. A shared SQL volume remains a bottleneck for local copies.
Measure table plus index sizes and WAL after drain. Compare both
orders with the same default WAL trigger, checks and duration.

## Independent SQL verification

The history reader can recover from a missed prefetch by reading FDB.
The aggregate verifies row count and event kind but cannot detect a
changed body. A settled verification must scan the SQL copy directly
after load, including the 32,512 carts with only a creation in this
workload. Check stream, version, event, original HTTP token, saved
position column, checksum and cardinality without FDB fallback.
Count the scan separately from HTTP and ACK times. Deliberately
alter a creation token, damage a cold row and remove it in isolation.
Exercise both SQL layouts. Keep the original FDB checks as well.

## Reproduction

Use the [WAL control settings](HYBRID_WAL.md), unchanged PostgreSQL
command and the local images and bindings from [hybrid.sh](hybrid.sh).
Replace the duration and run in this order on fresh databases.

```sh
export HYBRID_DURATION=medium HYBRID_SQL_STATS=1
for compact in 1 0 0 1; do
  HYBRID_COMPACT_SQL=$compact ../../bin/fleet-lock bash hybrid.sh
done
```

SQL_BYTES records total bytes of the selected history relation
including indexes, index bytes alone and the change in the PostgreSQL
WAL insertion position. Both LSN samples are outside live delivery.
The relation total includes a few integration test rows. It excludes
the small source mapping and its sequence. The WAL delta is for the
whole disposable cluster from after schema setup through drain.
Autovacuum and full-page images can affect it.

Wall rates include block boundaries. Late covers the last four blocks.
Latency is the largest block p95 and p99. Read and commit are mean
times per packet member. MiB counts FDB storage process reads during
appends. Lag is pending rows at the last append boundary.

| Trial | Relation | Appends/s | Late/s | ACK/s | p95 ms | p99 ms | Read ms | Commit ms | MiB | Lag |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| A (`raw/hybrid-compact-a.txt`) | compact_history | 27216 | 26128 | 27216 | 21.51 | 32.39 | 3.00 | 4.65 | 0.00 | 2 |
| B (`raw/hybrid-compact-b.txt`) | history_copy | 25512 | 23449 | 25512 | 25.98 | 41.35 | 3.21 | 4.93 | 0.49 | 6 |
| C (`raw/hybrid-compact-c.txt`) | history_copy | 26100 | 24255 | 26095 | 20.39 | 33.79 | 3.09 | 4.86 | 0.00 | 54 |
| D (`raw/hybrid-compact-d.txt`) | compact_history | 27425 | 25853 | 27425 | 19.54 | 29.21 | 2.96 | 4.63 | 0.00 | 6 |

| Trial | Total bytes | Index bytes | WAL bytes | Peak pending | Direct scan ms |
|---|---:|---:|---:|---:|---:|
| A | 117964800 | 40247296 | 135379808 | 33 | 294 |
| B | 179150848 | 82321408 | 203956888 | 79 | 273 |
| C | 179224576 | 82386944 | 203964264 | 54 | 240 |
| D | 117932032 | 40214528 | 135362328 | 55 | 293 |

Each run reconciled all 294,912 rows, including the original call
tokens, and passed the audit and progress checks. No packet member
retried during appends. Pooled wall throughput rose from 25,803/s to
27,320/s (5.9%) and late throughput rose from 23,845/s to 25,990/s.
Total size fell 34%, index size 51% and WAL 34%. The four workers
spent 13.19 s saving across A and D vs 19.81 s across B and C,
including local tail updates. The direct post-load scan was slower
with compact keys. Only two trials per layout ran on one shared VM.
Retain the smaller copy for a 40-block test with HYBRID_DURATION=sustained
and HYBRID_COMPACT_SQL=1. Keep the original audit deadline and count
every block below 20,000/s. Inspect lag peaks separately from throughput.

## Forty blocks

The longer run (`raw/hybrid-compact-hold.txt`) passed direct SQL,
history, FDB audit and Passed checks on a fresh database. The driver
completed 1,310,720 appends in 53.179 s after the 32,768 creations.
Wall throughput was 24,647/s with 24,646 ACK/s and no packet retries.
Rates across consecutive groups of eight blocks were 27,979, 25,104,
24,499, 24,117 and 22,220/s. Only block 37 fell below 20,000/s at
18,894/s. The maximum block p95 and p99 were 27.27 and 55.98 ms.
Pending rows peaked at 98 at the sampled boundaries and the final
43 drained in 5.245 ms. The container logs (`raw/hybrid-compact-hold-pg.txt`)
show a WAL checkpoint starting near the end of the run.

Total SQL bytes were 539,303,936 including 184,410,112 of indexes.
WAL grew by 816,132,552 bytes. Direct verification of all 1,343,488
SQL rows took 1.470 s after drain. The four workers spent 35.93 s
saving across 14,679 pages during appends. The earlier [unpacked
control](HYBRID_WAL.md) took 60.65 s across 13,742 pages. The control
also started more slowly. This is a separate single run with less
than a minute of appends. Do not attribute the entire throughput
difference to the schema or extrapolate past the audit or index limits.
