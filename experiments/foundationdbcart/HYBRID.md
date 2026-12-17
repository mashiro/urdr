# A single event body with a rebuildable read layer

## Design and acceptance plan

[Snowflake hybrid tables](https://docs.snowflake.com/en/user-guide/tables-hybrid)
separate operational storage from asynchronous copies for scans.
Adopt that separation within one cell. FDB determines command outcomes,
versions, stable positions, order and delivery. The read layer belongs
to this experiment. Application projections and their receipts are
independent. The [previous index](INDEX.md) still wrote one key for
every event and needed a second read to fetch the body.

Keep one immutable log body per event. The head already participates
in conflict detection. Store the newest 32 eventful decisions there,
newest first. Record the last committed stamp including ordinal, last
stream version and event count of each decision. A transaction can
resolve the newest stamp with a single versionstamped value. Older
stamps are already known. On the next eventful decision after 32,
seal the prior head under its last version. Preserve no-event outcomes
and the empty marker. A one-event command now needs four mutations
(log, head, outcome and atomic shard count), plus one directory write
at a boundary. Measure the extra head bytes on long streams. This
does not remove serialization of commands on the same stream.

A page contains at most 32 events. A sealed block covers at least
32 events. A page therefore needs at most two sealed blocks, or one
and the open head. Resolve the event keys from those descriptors and
start all missing FDB reads before waiting. Keep the log even after
copying. Loss of a read replica must never make command history
unrecoverable. A cache miss cannot prove absence of a command.

Compare fresh domains with the same command and payload sequence.
Include first writes, appends to long-lived streams, individual pages,
full rebuilds and delivery through whole-grant ACK. Record rates and
latencies separately. Include replica work and lag. Require exact
record equality at every boundary, correct replay after a lost reply,
stale-version rejection, no false Passed and full delivery settlement.
Pause copying across a block boundary and test recovery before making
any performance recommendation. No production cutover or migration
is implied by a local improvement.

## What runs

Layout 11 is opt-in in the FDB experiment. Set FDB_STAMPED,
FDB_RANGE_AUDIT, FDB_HEAD_PROBE and FDB_HYBRID to 1 in a fresh domain.
The head uses 22 to 704 bytes. A single-event stream that keeps growing
rewrites an average of 363 head bytes per decision over a full block,
plus a 704-byte directory value every 32 decisions after the first
block fills. The previous head used eight bytes. Saving mutations need
not save bytes. Log bodies carry a SHA-256 checksum. A checksum detects
accidental changes, but cannot replace an independent recovery copy.

The densesystem harness starts a separate subscriber on both layouts.
It writes each grant in one PostgreSQL transaction, then ACKs. Source
and position are unique. The table also indexes source, stream and
version and stores the event kind for aggregation. A repeated position
must agree with the existing row. SQL visibility can precede ACK.
Reports see one SQL snapshot and can lag. They do not determine command
or delivery progress. This uses PostgreSQL 19 as a disposable indexed
read store. No object storage, columnar engine or new urdr dependency
is required.

Only the hybrid reader prefetches SQL data. It makes one bounded query
before entering the FDB transaction. There, the head defines the upper
bound and the directory determines the exact expected positions. The
reader uses only records matching source-scoped position, stream,
version and checksum and fetches other bodies from FDB. A failed SQL
request falls back to FDB. A trusted immutable source and an honest
replica writer are required. Never reuse a source identity for another
history. LookupDecision and replay protection use FDB alone. Pull,
ACK and Passed still use the stamped log and lane state. The periodic
integrity check compares each position to the directory instead of
scanning a second copy. Missing directory data fails reads and the
audit. An expired or failed audit fences delivery.

Within a cell the log, directory, replica and SQL connection pool are
shared resources. Extra readers can reduce body reads but cannot take
over the head conflict check. A cell outage stops authoritative reads
and writes for that cell. Adding a cell requires routing new streams
there. This experiment supplies no online move or restore tool. A new
format requires a separately verified rebuild and cutover preserving
positions, command outcomes and consumer checkpoints. Rebuilding a lost
SQL copy requires replay from the beginning under a fresh subscription.
Existing ACKs alone cannot reconstruct it.

## Procedure

Use the local cached toolchain and images from [the stamped trial](STAMPED.md).
Hold the same host load lock through preparation, run and teardown.
From this directory run `bash dense.sh build` to prepare the offline
module if needed, then `bash hybrid.sh`. The script runs vet, the race
tests and a separate ordinary binary for timing. The PostgreSQL and FDB
containers share loopback on a network with no external interface.
They share one physical host. PostgreSQL gets 1.5 CPUs and 900 MiB.
FDB, load and copying share three CPUs and 3 GiB. FDB uses a single
RocksDB replica and a 90 ms storage interval.

Use separate domains and SQL source identities in order 7, 11, 11, 7.
The databases stay up between runs. Each run uses one shard, 16 closed
loop writers and one concurrent subscriber. Create 32,768 streams,
then append 128 times to each of the first 512. Use one event with
32 bytes derived from stream and version per command. Call the actual
gateway methods in process. The timings exclude HTTP, business logic
and distributed replication. After delivery, count the SQL rows for
the event kind, rebuild all 512 long streams in pages of up to 32,
check positions, versions and payloads against write results and run
the full audit and Passed checks separately. The hybrid reader runs
after the FDB-only reader, so the cache order can favor it.

## Local results

Rates pool counts over elapsed time across the two runs per layout.
Latency columns give the two individual p99s in run order. For delivery
that is per nonempty Pull, SQL commit and ACK cycle. For history it
is per page. Delivery rate spans writer start to the final ACK and
includes overlap with writes. Rebuild rates include result validation.

| Work | Layout 7 events/s | Layout 11 events/s | 7 p99 ms | 11 p99 ms |
|---|---:|---:|---:|---:|
| New streams | 8,229 | 7,512 | 3.92 / 4.02 | 5.67 / 5.53 |
| Appends | 6,928 | 6,718 | 5.85 / 6.56 | 7.21 / 5.94 |
| Delivery | 6,584 | 6,236 | 10.58 / 11.58 | 14.45 / 12.50 |
| Rebuild from FDB | 52,695 | 39,973 | 0.98 / 0.97 | 1.20 / 1.65 |
| Rebuild with copy | — | 57,190 | — | 1.09 / 1.11 |

The copy supplied all 66,048 records per hybrid rebuild. Both hybrid
rebuilds finished faster with SQL than either layout 7 run. Page p99
was higher. Without the copy the new layout needed directory reads
and log lookups. Ending replication backlogs were 11,760 and 13,520
for layout 7 and 13,072 and 14,096 for layout 11 at the end of writes.
Each settled at 98,304 SQL rows and an empty Pull. The SQL count took
15–31 ms. After settlement the integrity scan took 1.06–1.11 s on
layout 7 and 22.78–22.82 s on layout 11. The latter performs serial
directory checks per event. Neither scan overlapped the timed writes.

For this workload layout 7 issues 491,520 logical mutations in command
transactions. Layout 11 needs 393,216 plus 2,048 directory writes.
These counts follow from the layout and fixture, not disk counters.
A reduction of 19.6% did not yield higher write throughput. In particular
the head grows and repeated appends rewrite previous stamps. The short
runs and shared host cannot establish a general capacity or attribute
the difference to a single cause. Keep layout 7 as the default for the
head-probe experiment.

Raw measurements (`raw/hybrid-local.txt`) use microseconds. HYBRID gives
test ID, hybrid flag, phase, event count, wall time, sample count,
p95, p99 and max. LAG counts commands without an observed completed
copy ACK at phase end. AGGREGATE reports SQL count and duration,
PREFETCH reports records fetched, AUDIT reports scan duration.
The timing binary ran before adding further fault tests and making
the single-reader prefetch metric atomic.

The race suite checks replay and stale decisions, multi-event
ordinals, SQL commit followed by lease expiry and redelivery, partial
copy coverage across two directory boundaries, wrong positions, a
bad SQL checksum, closed SQL pool and missing FDB directory. A copy
outage leaves writes and FDB history available. A missing authoritative
directory entry fails closed. This is a test harness for a new layout
and read strategy. The SQL worker is only wired into the local
experiment. The public Store, AWS launcher and application storage
remain unchanged.

[Read windows and application measurements](HYBRID_WINDOWS.md) follow up on the copy path and longer histories.
