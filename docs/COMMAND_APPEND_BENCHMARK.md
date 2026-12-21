# Single-stream append benchmark

Measured on 2026-12-10 on an Apple M3 (8 cores) with Docker-managed
PostgreSQL. The change sends a single-stream command's key claim, validation,
sequence, events, unique claims, view writes and outcome as one batch between
BEGIN and COMMIT ([OPERATIONS.md](OPERATIONS.md), "PostgreSQL transaction
performance"). Before it, each was its own round trip.

Every comparison alternates the commit before the change and the change on the
same machine, with the same load, duration, data and telemetry settings. Other
containers and an OpenTelemetry collector were running throughout, so absolute
numbers are specific to this machine. These are single-machine results, not a
capacity estimate, and say nothing about scaling with cell count.

## Cart example under k6

These measurements used the original cart workload, which waited for
a background per-cart total after every addition. The current load task
runs a dedicated server in `tests/load` and reads inline totals by
default. `MODE=await` now waits for a cross-cart SKU count. Neither
workload reproduces the historical request mix exactly.

```sh
LOAD_ADDR=127.0.0.1:28080 OTEL_SDK_DISABLED=false \
  OTEL_TRACES_SAMPLER=parentbased_traceidratio OTEL_TRACES_SAMPLER_ARG=0.05 \
  OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318 OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf \
  mise run load -e COMMAND_IDS=1 -e VUS=1,8,32 -e DURATION=20s
```

`COMMAND_IDS=1` makes k6 send a command id with `CreateCart` and `AddItem`.
Each run starts on an empty database. Traces are sampled at 5%: at full rate
otelop's write queue overflowed and its ingestion disturbed the next run. Two
before/after pairs with the final code; no request failed in any run and
otelop dropped nothing. Earlier pairs, taken before the gate described under
"Go benchmarks" existed, showed the same differences; one of them is not used
because its control read doubled during the "after" run.

`AddItem` as k6 saw it:

| VUs | Run | req/s before | req/s after | p50 before | p50 after | p95 before | p95 after |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | pair 1 | 201 | 265 | 1.62 ms | 0.94 ms | 3.76 ms | 2.10 ms |
| 1 | pair 2 | 197 | 199 | 1.68 ms | 1.26 ms | 3.61 ms | 3.02 ms |
| 8 | pair 1 | 482 | 583 | 4.62 ms | 2.71 ms | 11.19 ms | 7.51 ms |
| 8 | pair 2 | 516 | 549 | 4.49 ms | 2.76 ms | 9.68 ms | 7.90 ms |
| 32 | pair 1 | 704 | 741 | 10.71 ms | 7.78 ms | 31.16 ms | 24.72 ms |
| 32 | pair 2 | 735 | 802 | 10.62 ms | 7.14 ms | 31.94 ms | 22.55 ms |

Each virtual user also reads the cart and waits for the background view after
every command, so throughput is bounded by more than the command. `GetCart`,
which the change does not touch, is the control: its p50 was 0.31 to 0.41 ms
at 1 VU, 0.67 to 0.70 ms at 8 VUs and 1.21 to 1.31 ms at 32 VUs across the
four runs.

otelop spans of the same runs (all VU levels together, sampled):

| Run | `AddItem` commands | Database calls per command | Command span p50 | Command span p95 | ROLLBACK per command |
| --- | --- | --- | --- | --- | --- |
| before, pair 1 | 1379 | 7.58 | 6.69 ms | 24.81 ms | 0.11 |
| after, pair 1 | 1549 | 4.34 | 4.22 ms | 19.75 ms | 0.11 |
| before, pair 2 | 1390 | 7.59 | 6.58 ms | 24.53 ms | 0.11 |
| after, pair 2 | 1542 | 4.35 | 4.35 ms | 18.32 ms | 0.11 |

The server span of the `AddItem` RPC was within 0.05 ms of its command span in
every run, and no span had an error status. A database call is a child span of
`urdr.command` other than `pool.acquire`: a statement, a batch, BEGIN, COMMIT
or ROLLBACK. The remaining calls are the outcome lookup before the command,
BEGIN, the batch and COMMIT, plus retried transactions. The rate of
rolled-back transactions did not change.

## EC example under its simulator

The EC example (`urdr-example-ec`, eleven services with a database each and a
gateway) ran `mise run simulate --customers 10 --duration 1m` on fresh
databases, with traces sampled at 20%. The simulator's customers act at
random, so the mix of calls differs between runs (7,846 to 8,587 calls in
the first four). Three before/after pairs; no run reported a problem and
otelop dropped nothing. Pairs 1 and 2 ran before the gate existed and pair 3
after the event statement was gated; the later gate on view and unique
statements does not change the SQL these services send, since they use raw
SQL projections. With 30 customers the machine was saturated and otelop
dropped batches; those runs are not used.

The simulator reports p50 and p99, not p95. Its p50, commands first, then two
reads as controls:

| Call | before 1 | after 1 | before 2 | after 2 | before 3 | after 3 |
| --- | --- | --- | --- | --- | --- | --- |
| AddToCart | 88 ms | 72 ms | 102 ms | 67 ms | 72 ms | 66 ms |
| Checkout | 150 ms | 124 ms | 170 ms | 104 ms | 129 ms | 109 ms |
| PayOrder | 68 ms | 40 ms | 64 ms | 34 ms | 49 ms | 41 ms |
| ShipOrder | 63 ms | 39 ms | 55 ms | 36 ms | 46 ms | 35 ms |
| GetOrder | 11 ms | 13 ms | 12 ms | 11 ms | 10 ms | 12 ms |
| GetProduct | 17 ms | 21 ms | 19 ms | 19 ms | 15 ms | 19 ms |

otelop server spans of the same RPCs in the owning services (p50 / p95; none
had an error status). `Place`, `Reserve` and `ObserveStock` are commands one
service sends to another; `GetOrder` is the control:

| RPC | before 1 | after 1 | before 2 | after 2 | before 3 | after 3 |
| --- | --- | --- | --- | --- | --- | --- |
| AddToCart | 67 / 304 ms | 63 / 191 ms | 95 / 314 ms | 63 / 194 ms | 57 / 193 ms | 53 / 201 ms |
| Place | 60 / 163 ms | 48 / 115 ms | 72 / 208 ms | 50 / 188 ms | 57 / 176 ms | 45 / 162 ms |
| Reserve | 73 / 269 ms | 57 / 202 ms | 77 / 210 ms | 60 / 219 ms | 63 / 209 ms | 51 / 147 ms |
| PayOrder | 75 / 287 ms | 32 / 162 ms | 56 / 198 ms | 25 / 99 ms | 36 / 106 ms | 33 / 86 ms |
| ObserveStock | 38 / 183 ms | 27 / 107 ms | 52 / 180 ms | 22 / 109 ms | 31 / 122 ms | 25 / 102 ms |
| GetOrder | 3.7 / 22.5 ms | 4.3 / 30.5 ms | 4.2 / 23.0 ms | 3.6 / 20.1 ms | 3.4 / 23.0 ms | 4.2 / 21.2 ms |

otelop spans of every `urdr.command` in the eleven services:

| Run | Commands | Database calls per command | Database time per command |
| --- | --- | --- | --- |
| before 1 | 1637 | 10.99 | 62.8 ms |
| after 1 | 1890 | 5.82 | 43.3 ms |
| before 2 | 1676 | 10.31 | 61.7 ms |
| after 2 | 1903 | 5.73 | 41.3 ms |
| before 3 | 1571 | 10.19 | 48.4 ms |
| after 3 | 1941 | 5.85 | 40.8 ms |

The third pair's differences are smaller than the first two's; with a random
workload on a shared machine, three pairs do not fix the size of the gain.
Most EC commands carry a command id and write a raw SQL inline projection, so
none of them could use the earlier one-statement path. A database call cost
several milliseconds in these runs because twelve processes and eleven
database containers shared the machine; the saved calls are worth
correspondingly more there than on an idle database.

## Go benchmarks

```sh
mise run bench -bench 'Execute/postgres/(new-stream|existing-stream|stream-view|parallel|one-stream-view-parallel|one-stream-parallel)$' -count=3 -benchtime=2s
```

No telemetry. Median of three for two alternating rounds of the commit before
the change and the final code:

| Case | before | after |
| --- | --- | --- |
| `new-stream` (command id, SQL projection) | 1.68 / 1.71 ms | 1.05 / 1.15 ms |
| `existing-stream` (command id, SQL projection) | 1.53 / 1.58 ms | 1.10 / 1.33 ms |
| `stream-view` (command id, StreamView) | 1.30 / 1.39 ms | 1.14 / 1.21 ms |
| `parallel` (new streams, GOMAXPROCS goroutines) | 0.65 / 0.77 ms | 0.58 / 0.62 ms |

These rounds ran back to back and later runs were slower. An earlier, cooler
round of the change without its last gate measured `new-stream` at 1.05 ms and
the other two single-goroutine cases at 0.88 to 0.90 ms.

The load tests give every user a stream of its own. The two remaining cases
cover what they do not: GOMAXPROCS goroutines racing on one stream. Each
operation either commits or gives up (`Aborted`) after the engine's retries,
and both count as an operation, so the table also gives commits per
millisecond. Four alternating pairs of five runs, with pauses between them;
ranges are over the four medians:

| Case | | ms per operation | gave up | commits per ms |
| --- | --- | --- | --- | --- |
| `one-stream-view-parallel` (command id, StreamView) | before | 2.26 to 2.71 | 0.38 to 0.39 | 0.23 to 0.27 |
| | after | 2.18 to 2.70 | 0.35 | 0.24 to 0.30 |
| `one-stream-parallel` (no command id, SQL projection) | before | 1.85 to 2.36 | 0.38 to 0.39 | 0.26 to 0.33 |
| | after | 1.60 to 2.03 | 0.32 | 0.33 to 0.43 |

The runs of one version differ by more than the versions do, so this shows no
regression rather than a measured gain. It matters because the first version
of the change did regress here: it sent the event statement unconditionally,
and `one-stream-parallel` rose from 1.7 ms to 5.6 ms as stale commands queued
for the shard counter before being refused. The validation statement now gates
the event, unique and view statements through a transaction-local setting.
`TestStaleAppendWaitsForNoLock` holds a shard counter, the view rows and the
unique values locked and requires a stale command to be refused without
waiting; it timed out before each gate was added.

## BEGIN and COMMIT in the batch

A later change sends BEGIN and COMMIT in the same batch when the command has
no inline callback, which is the path of the cart example and of an
application whose read models are typed views. Two alternating pairs of
`mise run load -e COMMAND_IDS=1 -e VUS=1,8,32 -e DURATION=20s` with 5% of the
traces sampled; no request failed and otelop dropped nothing.

| otelop, `AddItem` command span | Before | After |
| --- | --- | --- |
| Database calls per command | 4.33, 4.31 | 2.15, 2.15 |
| Span p50 | 3.44, 3.46 ms | 2.31, 2.98 ms |
| Span p95 | 14.3, 18.9 ms | 13.0, 14.3 ms |
| ROLLBACK per command | 0.11, 0.10 | 0.07, 0.07 |

| k6, `AddItem` | Before | After |
| --- | --- | --- |
| p50, 1 VU | 0.91, 1.06 ms | 0.65, 0.70 ms |
| p50, 8 VUs | 2.06, 2.39 ms | 1.76, 1.95 ms |
| p50, 32 VUs | 4.96, 7.25 ms | 5.07, 5.51 ms |
| Throughput, 32 VUs | 1071, 730 req/s | 774, 745 req/s |

The two calls left are the outcome lookup before the command and the batch.
The host was busy during these runs (load average 7 to 12 on 8 cores) and the
reads the change does not touch moved as much between runs as the commands
did: `GetCart` p95 at 32 VUs was 2.6 and 4.5 ms before, 4.2 and 4.5 ms after.
The call count and the span and 1 VU latencies are the result; the throughput
at 8 and 32 VUs shows no difference that this measurement can separate from
the host. In those runs the throughput at 8 VUs fell and the `GetTotals` p50
rose in run order (750, 613, 653, 544 req/s; 6.3, 7.4, 7.1, 8.4 ms; before,
after, before, after) as the load average rose. One later run of the changed
code reached 834 req/s with a `GetTotals` p50 of 6.3 ms, matching the best
figures before the change, so no cost is shown. The run before the change
paired with it was discarded: it made the same 4.3 calls per command with the
same share of rollbacks, but every statement took about three times as long
(96 req/s), so the host was disturbed.

`mise run crash` on the commit before these changes and on the changed code,
back to back, passed both times: 5,669 and 7,296 commands sent in the 50
rounds, and afterwards the commands sent again and the mailer's backlog took
71 and 87 seconds, about 80 and 84 commands per second.

The contention benchmarks (`one-stream-parallel`,
`one-stream-view-parallel`, two alternating pairs of three runs) stayed within
their run-to-run spread, 2.2 to 2.6 ms per operation before and after.

In the EC example it depends on the service. Four simulator runs (10
customers, one minute, 20% of the traces sampled) counted the calls under each
`urdr.command` span: the commands of the notifications, fulfillment and
payments services, which have no inline callback, sent no BEGIN and no COMMIT
and made 2 to 3 database calls, while the commands of the services with an inline SQL projection
(analytics, catalog, cart, inventory, orders, identity) kept BEGIN, the
batch, the callback and COMMIT and made 5 to 8. Every command of those
services writes a stream its inline projection handles, so choosing the
callback by stream type changed nothing there.

## BEGIN in the batch of a command with an inline callback

A command with an inline callback sent BEGIN, the batch, the callback's
statements and COMMIT. BEGIN now travels in the batch, and the callback gets
a `pgx.Tx` over the open transaction.

One pair of the EC simulator (10 customers, one minute, 20% of the traces
sampled, both runs without a problem, nothing dropped by otelop), counting
the calls under the `urdr.command` spans of the services with an inline SQL
projection:

| Per command | Before | After |
| --- | --- | --- |
| Commands sampled | 426 | 762 |
| Database calls | 6.19 | 5.28 |
| BEGIN | 1.16 | 0.00 |
| COMMIT | 0.95 | 1.02 |
| ROLLBACK | 0.22 | 0.20 |

The simulator's customers act at random, so the two runs differ in their mix
of commands; the counts per command are the result, and this pair says
nothing about durations.

For the durations, `BenchmarkExecute` (its commands have an inline SQL
projection), two alternating pairs of three runs of two seconds, median of
each run set, on a host with a load average of 8 to 10:

| ms per command | Before | After |
| --- | --- | --- |
| `existing-stream` | 1.86, 1.59 | 1.41, 1.42 |
| `new-stream` | 1.90, 1.71 | 1.85, 1.64 |
| `parallel` | 0.66, 0.86 | 0.58, 1.03 |
| `one-stream-parallel` | 3.26, 2.90 | 2.22, 5.72 |
| `one-stream-view-parallel` | 3.17, 4.13 | 3.75, 5.19 |

The commands run one after another got faster; the parallel cases moved
more between the two runs of one side than between the sides.

## Reaction steps

`RecordStep` was a transaction of its own (BEGIN, INSERT, COMMIT) and is now
one statement. Two alternating pairs of the EC simulator (10 customers, one
minute, 20% of the traces sampled), counting the database calls under each
`urdr.react` span outside the commands it sends:

| otelop | Before | After |
| --- | --- | --- |
| Database calls per reaction | 3.22, 3.27 | 1.46, 1.42 |

Every run ended with the simulator's checks passing. The span times of these
runs do not support a claim: the host's load average was between 11 and 36,
and a read the change does not touch (`SearchProducts`, p50 47 and 13 ms
before, 15 and 28 ms after) moved as much as the reactions did.

## Rounds of reactors and background projections

A reactor's round with one event made eight database calls beside the
reaction's own: the pause and position read, the event read, BEGIN, the
position check, the new position, the failure cleanup, the pause check and
COMMIT. It now makes four: the reads as one batch, BEGIN with the position
check, the three progress statements as one batch, and COMMIT. A background
projection's round sent BEGIN, its version read when it has one, the event
read, the checkpoint and COMMIT; BEGIN and the reads are now one batch.

A test on `store/postgres` ran a command, awaited a reactor that sends one
command for its event (`Reactor.Await`), and ran that command directly, 200
times one after another on a host with a load average of 7 to 9:

| ms | Before (one run) | After (three runs) |
| --- | --- | --- |
| Awaiting the reactor, p50 | 6.8 | 5.0, 5.9, 4.1 |
| Awaiting the reactor, p95 | 19.8 | 11.9, 15.9, 8.4 |
| The command sent directly, p50 | 1.3 | 1.2, 1.6, 1.0 |

The wait for a reactor is still several times a direct command, so a handler
that must answer fast keeps calling directly, as the EC example's checkout
does, and leaves the reactor as the durable path. `mise run crash` passed on
the changed code (6,181 commands sent in 50 rounds).

## Reactor rounds that conflicted with each other

The progress transaction read the reactor's position with a SELECT. On a
small `urdr_followers` table that read can take a SERIALIZABLE predicate lock
on the whole table, so the rounds of other shards, which write their own
rows there, failed with SQLSTATE 40001 and ran again. The position is now
claimed through its primary key, like a background projection's checkpoint.

A test runs 400 rounds of one reactor on 64 shards at once: 48 transactions
rolled back before, none after (three runs). In the EC simulator (10
customers, one minute, 20% of the traces sampled, one run each, both without
a problem), counting the calls under the `urdr.advance` spans:

| Per round | Before | After |
| --- | --- | --- |
| Rounds sampled | 1,854 | 1,850 |
| Database calls | 6.47 | 4.83 |
| ROLLBACK | 0.49 | 0.13 |

The rollbacks left are those of rounds that change a timer: 400 rounds that
each schedule a timer of their own roll back about 600 times, because
`ChangeTimer` reads `urdr_timers` and deletes from `urdr_schedule` by timer
name, and both reads conflict with the other rounds' writes.


## Appends that conflicted on a small stream table

An append read its stream's version from `urdr_streams` before it wrote the
row. Once PostgreSQL has statistics of a table of few streams it scans the
table from end to end, and under SERIALIZABLE that read locks the whole
table, so appends to different streams failed each other with SQLSTATE 40001
and ran again. An append with events now checks the version by writing the
row: an upsert through the primary key that moves the row from the expected
version to the new one, which reads no row. Every path does (a command
alone, with an id, with an inline callback, on two streams).

A test appends 400 times to eight streams from eight goroutines, each stream
on a shard of its own, before and after `ANALYZE`. Without statistics no
transaction rolled back either way. With them:

| Rolled back, of 400 appends | Before | After |
| --- | --- | --- |
| Alone | 106 | 0 |
| With a command id | 114 | 0 |
| With an inline callback | 56 | 0 |
| On two streams | 89 | 0 |

`mise run crash` found it. It has a handful of accounts, and after the
change of the section above its reactor's rounds no longer rolled each other
back, so more of them ran at once, each appending to one of those accounts.
A command sent again then lost twenty attempts in a row and failed with an
internal error in 5 of 14 runs of that commit (0 of 9 on the three commits
before it; `mise run check` does not run the crash test). With the stream
row written instead of read, 8 of 8 runs pass, and the commands that gave up
during the load went from 4 to 5% of those sent to 1.3 to 1.6%.

Go benchmarks, two alternating rounds of three runs, and for the first two
cases two more rounds of five (ms per operation, medians):

| Case | Before | After |
| --- | --- | --- |
| `new-stream` | 1.64, 1.62, 1.44, 1.67 | 1.57, 1.63, 1.58, 1.53 |
| `existing-stream` | 1.49, 1.53, 1.48, 1.55 | 1.42, 1.93, 1.50, 1.46 |
| `stream-view` | 1.09, 1.13 | 1.16, 1.09 |
| `parallel` | 0.68, 0.73 | 0.66, 0.69 |
| `one-stream-view-parallel` | 3.19, 3.40 (gave up 0.35, 0.33) | 3.34, 3.14 (gave up 0.24, 0.24) |
| `one-stream-parallel` | 2.47, 2.58 (gave up 0.31, 0.30) | 1.88, 1.87 (gave up 0.07, 0.06) |

The single-goroutine cases and `parallel`, whose streams are many, show no
difference beyond the noise of the machine (the 1.93 followed a slow run of
the case before it and did not repeat). Commands racing on one stream now
wait for the stream's row instead of failing later on the shard's sequence,
and fewer of them give up.

A command that waited for another writer of its stream fails with SQLSTATE
40001 when that writer commits, runs again after the store's pause and is
then refused for its version. Refusing it at the first failure, without the
second run, was measured and dropped: the pause is what spreads the racing
commands out. In `one-stream-parallel` the commands that gave up rose from
0.08 to 0.55 and commits per millisecond fell from 0.51 to 0.22 (two
alternating rounds of three runs).

## Timer changes that read

`ChangeTimer` read the timer's last change in `urdr_timers` and deleted the
timer's schedule from `urdr_schedule` by timer name. Both are reads of small
tables that the rounds of other shards write. It is now one statement that
reads nothing: an upsert of the timer's row guarded by the order of the
change, and with it an upsert of the timer's one schedule row through a
unique index. A cancellation overwrites the schedule with a row without a
command that is due at once, which the next poll for due commands deletes.

A test runs 400 rounds of one reactor on 64 shards at once, each changing a
timer of its own: 361 transactions rolled back before (292 after `ANALYZE`),
none after, and a round with a timer change went from 8 database calls to 5.

The EC simulator as in the section before last (10 customers, one minute,
20% of the traces sampled, one run each, both without a problem), before and
after this change and the one of the section above together:

| | Before | After |
| --- | --- | --- |
| Reactor rounds sampled | 1,850 | 1,897 |
| Database calls per round | 4.83 | 3.89 |
| ROLLBACK per round | 0.13 | 0.02 |
| `ObserveStock`: ROLLBACK per command | 42 / 169 | 0 / 175 |
| `ShipStock` | 22 / 45 | 0 / 58 |
| `IngestOrder` | 20 / 224 | 2 / 244 |
| `ReserveStock` | 47 / 94 | 14 / 71 |
| `AddToCart` | 43 / 114 | 15 / 114 |
| `Checkout` | 65 / 69 | 22 / 50 |
| `PlaceOrder` | 52 / 89 | 59 / 89 |

## Scans of small tables, and the isolation level

What was left of the EC simulator's rollbacks after the two sections above
came in two kinds. One is commands racing on one stream, which is the
application's contention. The other is SQLSTATE 40001 for read/write
dependencies: statements that change one row by key in a table of few rows,
which PostgreSQL scans from end to end, and under SERIALIZABLE a scan locks
all of the table. They were the EC example's projections (`UPDATE carts SET
... WHERE cart_id = $1`) and urdr's own cleanup of `urdr_steps`.

Two ways to remove them were measured: a lower isolation level, and keeping
SERIALIZABLE while telling PostgreSQL, inside the store's transactions only,
not to scan where an index serves (`SET LOCAL enable_seqscan = off`, sent
with BEGIN).

The EC simulator (10 customers, one minute, 20% of the traces sampled, on a
busy machine, so durations are not compared), rollbacks under the sampled
command and reactor-round spans:

| Run | Commands and rounds | Read/write dependencies | Racing on one stream |
| --- | --- | --- | --- |
| SERIALIZABLE | 3,470 | 81 | 111 |
| SERIALIZABLE | 2,394 | 181 | 76 |
| SERIALIZABLE | 1,633 | 819 | 46 |
| SERIALIZABLE, no scans (session setting) | 5,968 | 4 | 148 |
| SERIALIZABLE, no scans (session setting) | 2,329 | 0 | 64 |
| SERIALIZABLE, no scans (session setting) | 2,803 | 1 | 79 |
| SERIALIZABLE, no scans (as committed) | 2,953 | 1 | 93 |
| REPEATABLE READ | 3,007 | 0 | 98 |

The third run shows what the conflicts do under load: its 828 reactor
rounds rolled back 818 times.

Go benchmarks at the three levels (ms per operation, two rounds of two
runs; no telemetry):

| Case | SERIALIZABLE | REPEATABLE READ | READ COMMITTED |
| --- | --- | --- | --- |
| `existing-stream` | 1.38 to 1.86 | 1.42 to 1.67 | 1.37 to 1.60 |
| `parallel` | 0.70 to 1.04 | 0.69 to 0.76 | 0.64 to 0.70 |
| `one-stream-parallel` | 1.96 to 2.35 (gave up 0.06 to 0.07) | 2.04 to 2.81 (0.06 to 0.11) | 2.00 to 2.52 (0.43 to 0.47) |

A lower level does not make these commands faster: their streams are on
different shards, and a command's time is its round trips and its commit
(streams on one shard are measured in the next section). REPEATABLE READ
removes the same rollbacks as the setting and no others. READ COMMITTED makes commands racing on one stream give up
more, as they no longer pause before running again. So the level stays
SERIALIZABLE, for what it gives an application: the SQL of an inline
callback or a projection is serializable with the command, whatever it reads
and writes. Under the lower levels the store's and the integration tests
passed except one under READ COMMITTED (a round's snapshot), and the crash
test passed (three and two runs), but a stream deleted while its first
events were appended ended up both deleted and holding events in 522 to 536
of 600 races under REPEATABLE READ and 343 to 384 under READ COMMITTED, and
in none under SERIALIZABLE.

The setting adds a statement to the batch that carries BEGIN and no round
trip. `existing-stream` measured 1.64 and 1.64 ms before and 1.48 and 1.44
ms after (medians of three, two alternating rounds), which is the noise of
the machine. A test has eight goroutines append 400 times, each updating its
own row of an analyzed table of eight rows in an inline callback: 47
transactions rolled back before, none after.

## Commands that race on a stream or a shard

Two kinds of rollback remain under SERIALIZABLE, and both are a transaction
that changed a row another transaction changed after its snapshot: the row
of a stream, for commands on one stream, and the row of a shard's sequence,
for commands on different streams of one shard.

Commands on one stream that are run by one process now take turns in the
process, so each is decided once on the state the one before left (ms per
command and the share that gave up, eight senders, two runs):

| Case | Before | With turns |
| --- | --- | --- |
| `one-stream-parallel` | 1.35 to 1.43 (gave up 0.07 to 0.09) | 1.05 to 1.22 (0) |
| `one-stream-view-parallel` | 1.72 to 1.73 (gave up 0.17 to 0.19) | 0.41 to 0.45 (0) |
| `existing-stream` | 0.83 to 0.94 | 0.97 to 1.19 |
| `parallel` | 0.44 to 0.49 | 0.38 to 0.40 |

The last two have no commands on one stream and differ by the noise of the
machine.

The EC simulator (10 customers, one minute, 20% of the traces sampled): the
rollbacks under its sampled command spans were 94 of 1,371 commands before
(44 concurrent updates, 48 refused appends, mostly an order placed by the
request and by a reactor at once), and 6 of 1,260 and 24 of 1,913 in two
runs with turns. What remains is commands of different processes and
commands on streams of one shard.

For the shard, eight writers appended 240 events to eight streams of one
shard (three ways of appending; appends per second and rollbacks per
append):

| Run | Appends per second | Rollbacks per append |
| --- | --- | --- |
| SERIALIZABLE | 755 to 2,041 | 0.17 to 0.27 |
| READ COMMITTED | 2,861 to 5,254 | 0 |
| SERIALIZABLE, taking a lock of the shard before the snapshot | 2,334 to 3,076 | 0 |

The lock was `LOCK TABLE` on an empty table per shard, queued after BEGIN:
a statement that takes no snapshot, so the transaction's snapshot is taken
once the shard is its own. It was dropped: it made commands on streams of
many shards up to a fifth faster, and commands on one stream a third to a
half slower, and several times slower with more giving up when they come
from several processes (ms per command and the share that gave up):

| Case | SERIALIZABLE | With the shard's lock |
| --- | --- | --- |
| `parallel`, 32 senders | 0.57 | 0.45 to 0.47 |
| `parallel`, 64 senders | 0.51 to 0.52 | 0.48 to 0.54 |
| `one-stream-parallel`, 32 senders | 1.06 to 1.14 | 1.48 to 1.53 |
| `one-stream-view-parallel`, 32 senders | 0.49 to 0.77 | 0.83 to 0.85 |
| One stream, 2 processes of 2 senders | 965 a second (gave up 0.01) | 571 a second (0.15) |
| One stream, 8 processes of 2 senders | 548 a second (gave up 0.08) | 198 a second (0.58) |

Commands of several processes on one stream are what the lock hurts: every
one that waited for the lock holds it once to learn that the stream has
changed, decides again and waits behind the others, which have yet to learn
the same. Without the lock such a command fails while the others run.

## A reactor's progress in one round trip

The progress transaction of a reactor's round was three round trips beside
what the reaction wrote, each statement of which was another: BEGIN with the
position check, the reaction's statements, the progress batch, COMMIT. In
the EC simulator a round trip to a database took 11 to 27 ms, and a round
made 3.8 of them. The reaction now gives its statements before the
transaction starts, and they travel with BEGIN, the new position and COMMIT:
a round is its read and one more round trip, whatever the reaction writes.
A position that moved fails the position statement, which skips the rest.

| Database calls in a round | Before | After |
| --- | --- | --- |
| No statement of the reaction | 4 | 2 |
| One timer change | 5 | 2 |

A round that loses its position to another process now ends with an error
in the server log where it ended with an empty commit. Two processes of one
application that ran a reactor over 300 commands rolled back 2 transactions
of 3,660, of any cause.

The EC simulator (10 customers, one minute, 20% of the traces sampled, one
run each on a busy machine, whose load differs from run to run):

| A reactor's round | Before | After |
| --- | --- | --- |
| Database calls under its span | 3.81 | 1.05 |
| Time of those calls, mean | 64 ms | 19 ms |
| The round, mean | 160 ms | 75 ms |
| The round, p50 | 103 ms | 44 ms |

The runs placed 193 and 259 orders; runs of one configuration differed as
much before, so the orders say nothing.

## Statements of an inline callback with COMMIT

A command whose stream has an inline SQL projection or a stateful inline
view sent BEGIN with its append, then each statement of the callback, then
COMMIT. The callback's `store.Tx` now keeps what `Exec` is given, and the
statements travel with COMMIT. The EC example's projections executed through
`postgres.Tx(tx)`, which sends each statement at once, and now use `tx.Exec`.

Database calls under a command's span in the EC simulator (10 customers, one
minute, 20% of the traces sampled, one run each):

| Command | Before | After |
| --- | --- | --- |
| `AddToCart` | 5.63 | 3.09 |
| `CheckoutRequest` | 5.03 | 3.28 |
| `IngestOrder` | 4.89 | 3.18 |
| `PlaceOrder` | 5.31 | 3.98 |
| `ObserveStock` | 4.02 | 3.01 |

What is left is the read of the command's recorded outcome
(`urdr_commands`), for a state that is not cached the read of the stream's
events, the batch that begins and appends, and the batch that commits. An
inline view that reads its row adds that read; what it writes travels with
COMMIT too. These measurements used an earlier command API that
allowed an application callback in the append transaction. It sent each
statement immediately and returned any failure directly to the caller.

A test with eight writers that each update their own row of a table of
eight rows in the callback rolled back more often with the statements kept
(in 12 of 15 runs, 1 to 5 of 400 appends) than sent one by one (2 of 15
runs): both ways made as many updates that added
an index entry (12 to 18 of 400, and none when no other test ran beside
it), and only with the statements kept did they end in rollbacks. What
differs is the time between the update and COMMIT. With a snapshot held
open beside the writers, so that updates keep adding index entries, 8,000
appends rolled back 45 times with the statements kept, 7 times in 16,000
sent one by one, and twice in 8,000 kept with a pause of 0.3 ms before
COMMIT (two runs of ten databases each). It is that time and not the
length of the transaction: in three more runs of 4,000 appends each way,
the pause after the update rolled back none of 12,000, the same pause
before the update 46, the statements kept without a pause 44, and sent one
by one 13. A transaction that read what
another then changes fails only when the other commits first; an update
sent by itself leaves the reader a round trip to commit in, and an update
that travels with COMMIT leaves none. urdr adds no pause: it would cost
every command what the few retries cost. The
conflict itself is: a scan of an index
locks the page of the index, and an update that finds no room on its row's
page adds an entry to it. With room for every version of the rows the test
rolls back nothing (15 of 15 runs). In the EC simulator the errors for
read/write dependencies in all sampled spans were 13 and 9 in the two runs
before and 12 after.

A rollback that does not hold up the caller was tried for the transactions
a refusal leaves open (a command sent again on a stream with inline
callbacks, a stale version): the rollback and the connection's release in a
goroutine. A command sent again took 0.25 ms instead of 0.34 to 0.47 on a
local database, for the 24 of 1,697 commands that are sent again; a refused
append then returns with its connection still acquired and its ROLLBACK not
yet sent, which four tests of the store's contract and of the calls of a
command refuse. It was dropped.

Sending the ROLLBACK with the next statements instead would not do. A
command sent again has no next statement: it answers with the recorded
outcome. A stale version has one, the retry, but only after the command
read the stream and decided again, and until then the refused transaction
would keep its connection and its locks.

What removed the ROLLBACK was sending no BEGIN: PostgreSQL runs a batch
without one as a single transaction, commits it after its last statement
and rolls it back itself when a statement fails (see "An inline callback
before the append" below). A refused append is one database call now, on a
stream with inline callbacks too.

## A command on two streams

A command on two streams sent BEGIN, the command-id claim, each stream row,
each shard's sequence, the batch of events and COMMIT one after another.
The statements up to the sequences now travel with BEGIN, and the events
with COMMIT.

| Database calls of an append to two streams | Before | After |
| --- | --- | --- |
| Without a command id | 7 | 2 |
| With a command id | 8 | 2 |
| With an inline callback of one statement | 8 | 3 |
| With a command id and such a callback | 9 | 3 |

The batch of a command on one stream now carries a second stream as well:
the check of the second stream depends on the verdict of the first, each
stream's events are one statement, and the statement of the last shard
writes the outcome with the sequences of both. A command on two streams is
then one round trip, and two with an inline callback:

| Database calls of an append to two streams | Statement by statement | BEGIN and COMMIT with statements | One batch |
| --- | --- | --- | --- |
| Without a command id | 7 | 2 | 1 |
| With a command id | 8 | 2 | 1 |
| With an inline callback of one statement | 8 | 3 | 2 |
| With a command id and such a callback | 9 | 3 | 2 |

The EC application has no command on two streams, so this is measured by
urdr's tests only.

## The read of a command's recorded outcome

A command with an id read `urdr_commands` before it ran, to answer a command
sent again without running it. In the EC simulator 24 of 1,697 sampled
commands were such replays, and all paid the read. A command without a load
function no longer reads first: the append claims the id in its own batch,
and a claim that fails is a command sent again, which then gets its recorded
outcome. Its authorization and handler have run again by then, for nothing.
A command with a load function reads first as before, so that the load, the
application's call to somewhere else, runs once.

What a command sent again costs changed with it. It read its outcome and the
state at its version, two database calls. Without a load function it now
sends its batch first: four calls on a stream with inline callbacks (the
batch, ROLLBACK, the outcome, the state), and three on a stream without, or
when it decides no events, because a batch whose claim was refused wrote
nothing and its COMMIT passes. At 24 of 1,697 commands that is 0.03 calls
per command more, against the one call every other command with an id
saves. The crash test sends every command of its rounds again, one after another,
on a stream with inline callbacks, and that loop took 270 of the 293 seconds
of a run with 23,787 commands, 11 ms for each. The calls were not what
took the time: with one call fewer (the outcome, below) a run of 23,345
commands still took 287 seconds. The read of the state at the outcome's
version was, which loaded the stream's events up to that version every
time. The state at a version is now folded from the events the process
keeps when they reach it, and a run of 25,706 commands took 110 seconds.
In the EC simulator the PlaceOrder commands sent again, which decide no
events, went from four calls with a server ERROR each (10 sampled) to three
without one (6 sampled).

The batch also returns the outcome recorded under a taken id, read by a
statement that looks for the row only when the claim was refused, so the
command sent again needs no read of its outcome, and with the state from
the events kept it is one call on a stream without inline callbacks, the
batch, and two with them, the batch and ROLLBACK (one since the batch has
no BEGIN, see below).

A command with a load function read first all the same, so that the load
would not run for a command sent again: AddToCart, ReserveStock and Checkout
paid that call in every command, 313 of 1,817 sampled. It no longer
does. The load runs again for a command sent again, as the handler does,
and the first result is returned whatever it fails with or decides then.

| Database calls per command, EC simulator | Before | After |
| --- | --- | --- |
| AddToCart | 3.04 | 2.17 |
| ReserveStock | 3.02 | 2.02 |
| Checkout | 3.25 | 2.20 |
| All commands and rounds | 2.13 | 2.02 |

The run after reported two reactors one event behind and one scheduled
command overdue when it checked, without a failure of either; four runs
after it reported nothing. The simulator waited for the scheduled commands
of the orders service only, and checked 12 seconds after the customers
left, while a cart's reminder, a timer of the cart service, fires 20
seconds after the cart's last addition. It now waits for every service's
(21 and 22 seconds in two runs), in the EC repository. Polled every 50 ms
for 22 seconds after it had settled, the cart service had a scheduled
command overdue in 4 of 143 polls with the simulator as it was, and no
service had anything behind or overdue in 156 polls with it corrected (one
run each).


## The state of a stream with snapshots

A stream with `SnapshotEvery` was left out of the state cache, so each
command on it read `urdr_snapshots` and the events after the snapshot, and
storing a snapshot sent BEGIN, the statement and COMMIT one after another.
The cache now keeps the latest snapshot a process read or stored and the
events after it, and a snapshot is stored in one round trip. In the EC
simulator (10 customers, 1 minute, 20% of traces, one run each):

| Database calls per command | Before | After |
| --- | --- | --- |
| ReserveStock | 3.88 | 3.01 |
| ShipStock | 3.00 | 2.00 |

ReserveStock read `urdr_snapshots` in 106 of 106 commands before and in 19
of 131 after; 18 of those were commands the handler refused, which are
decided again on the database's events before the refusal is returned.
The streams take a snapshot every 100 versions, so the sampled traces hold
two stored snapshots, each one batch of BEGIN, SET, INSERT and COMMIT; that
a stored snapshot replaces the kept events is covered by urdr's tests only.

## A command that decides no events

A command whose decision left a stream without an event read the stream
from the database first when its state came from the cache, although the
append checks the version of such a stream as it does of one it writes to.
On a stream with inline callbacks it also kept its transaction open for
callbacks that had no event to apply, and sent COMMIT by itself. Both are
gone:

| Database calls of a command without events, state kept | Before | After |
| --- | --- | --- |
| On a stream with inline callbacks, with or without a command id | 3 | 1 |

In the EC simulator PlaceOrder, which decided nothing in 58 of 130 sampled
commands, went from 3.14 database calls per command to 1.96, and its
COMMITs sent alone from those 58 to none.

## A command that keeps creating streams

A command on a stream the process does not keep read the stream first, also
when every command of its kind creates its stream. A command that read
four streams in a row (eight at first) and found each without events now takes the next
stream not kept for a new one; the append's version check refuses a wrong
guess, the command is decided on the stream's events, and the command reads
first again. In the EC simulator (10 customers, 1 minute, 20% of traces,
one run each):

| Database calls per command | Before | After |
| --- | --- | --- |
| DeliverNotice | 2.01 | 1.04 |
| IngestOrder | 2.24 | 2.03 |
| PlaceOrder | 1.96 | 1.72 |
| All commands and rounds | 2.20 | 2.09 |

The two runs differ in how many PlaceOrder commands were sent again (3 and
10 sampled), which cost four calls each then, so its figures compare
loosely.

How many: reckoned for a command of whose streams not kept a share p is
new, each independently, with two calls for a stream read first, one for a
right guess and three for a wrong one. Calls per stream not kept, and in
brackets the wrong guesses per such stream, by how many new streams in a
row the command must have found:

| p | 1 | 2 | 4 | 8 |
| --- | --- | --- | --- | --- |
| 0.1 | 2.08 (0.090) | 2.01 (0.009) | 2.00 (0.000) | 2.00 (0.000) |
| 0.3 | 2.12 (0.209) | 2.04 (0.063) | 2.00 (0.006) | 2.00 (0.000) |
| 0.5 | 2.00 (0.250) | 2.00 (0.125) | 2.00 (0.031) | 2.00 (0.002) |
| 0.7 | 1.72 (0.210) | 1.80 (0.147) | 1.90 (0.072) | 1.98 (0.017) |
| 0.9 | 1.28 (0.090) | 1.35 (0.081) | 1.48 (0.066) | 1.66 (0.043) |
| 0.99 | 1.03 (0.010) | 1.04 (0.010) | 1.06 (0.010) | 1.10 (0.009) |

A command that only creates its streams gains the same with any of them,
and one that mostly finds its streams (a process that just started) loses
nothing with four or eight. Between the two is a command that makes its
stream or adds to it, in a process that keeps the streams it used: most of
the streams it does not keep are new. Measured with 600 commands on
streams of which another process had written a share, in database calls
per command:

| New among the streams not kept | 8 in a row | 4 | 2 |
| --- | --- | --- | --- |
| 9 in 10 | 1.65 | 1.48 | 1.36 |
| 7 in 10 | 1.96 | 1.86 | 1.77 |
| 3 in 10 | 2.00 | 2.00 | 2.05 |

It was eight at first and is four: as little as eight where guessing does
not pay, and more where it does.

In the two EC runs after refused command ids stopped failing their
batches, no batch of 4,041 sampled commands was refused for a stale version
and no rollback was other than a serialization failure: no wrong guess, and
no command that found another process ahead on its stream.

The simulator creates every such stream under a new id, so the run has no
wrong guess and shows only the gain. A wrong guess costs its command one
batch rolled back beside the read it skipped, and no command pays more than
that. Commands already deciding when the first wrong guess is found out
guess wrongly too; the command reads first again from then on. A command on
a deleted stream reads no events, so it does not end the guessing and pays
the rolled-back batch each time before its error.

## A stream another process wrote

Once a command found that another process had written its stream, every
later command of the process read the stream's tail before deciding, for as
long as the process kept the stream: one more call in every command, also
when the other process never wrote again. After three commands in a row
that read nothing new, commands now decide on the kept events again, until
an append is refused. Reckoned with one call for a command on the kept
events, two for one that reads first and three and a half for one whose
append is refused, by how often the other process writes before a command:

| The other process writes before | Reading first for good | Until three quiet reads |
| --- | --- | --- |
| 1 command in 1,000 | 2.00 | 1.01 |
| 1 in 100 | 2.00 | 1.05 |
| 1 in 10 | 2.00 | 1.45 |
| 1 in 5 | 2.00 | 1.75 |
| 1 in 2 | 2.00 | 2.03 |
| 4 in 5 | 2.00 | 2.01 |

Measured with two processes on one stream with an inline callback, 400
commands of the one while the other writes before every tenth: 3.00
database calls per command before and 2.60 after; before every second:
3.00 both ways. The EC application runs one process for each service, so it
has no such stream. With the inline callback called before the append
(below) the same runs are 1.50 and 2.00 calls per command.

## An inline callback before the append

A command on a stream with an inline SQL projection was two database calls:
the append with BEGIN, then what the projection's handlers executed with
COMMIT. The handlers could not run earlier because they were given the
events as PostgreSQL had stored them, with the sequence and the time it
assigned. In the EC application every service has such a projection, so
this second call was about half of the calls of its commands.

The handlers now run before the append is sent, and what they execute
travels in the append's batch. Two things made that possible. The time of
an event is the appending process's clock, so the handler can be given it
before PostgreSQL answers; all of EC's projections write it. The sequence
cannot be known early, so an event's key became a method, `Envelope.Key()`:
a handler that calls it is run again in the append's transaction, as
before, and none of EC's inline handlers does. A handler that reads has the
append sent at that moment and goes on in its transaction.

A first version called a handler early and, when it asked for pgx's
transaction, unwound it with a panic to call it again later. A test whose
handler does that inside `sync.Once` hung: the panic left the application's
own state half changed. Sending the append when the handler asks, and going
on, needs no second call and no panic.

The batch that carries all this has no BEGIN and no COMMIT. PostgreSQL runs
the statements of a batch as one transaction, at the isolation level its
first statement sets (`SET transaction_isolation`, which unlike `SET
TRANSACTION` does not warn outside a transaction block), commits after the
last and rolls back itself when one fails. A refused append, and one that
fails on a serialization conflict, therefore costs no ROLLBACK call. The
guard statement of an append whose batch carries a callback's statements
fails for a command id that is taken too, since those statements do not
depend on the claim: PostgreSQL logs that statement as failed, where a
command sent again on such a stream used to be a silent ROLLBACK.

EC simulator, 10 customers for one minute, 20% of the traces, one run each
(the run before is that of "The read of a command's recorded outcome" above):

| Sampled | Before | After |
| --- | --- | --- |
| Commands | 1,923 | 2,066 |
| Database calls per command | 1.71 | 1.03 |
| Database calls per reactor or timer round | 1.05 | 1.06 |
| ROLLBACK calls | 9 | 0 |
| Batches failed by a serialization conflict | 24 | 20 |
| Command span p50 | 18.9 ms | 16.6 ms |
| Command span p95 | 96.2 ms | 95.9 ms |

| Database calls per command | Before | After |
| --- | --- | --- |
| IngestOrder (313 sampled) | 2.05 | 1.02 |
| ObserveStock (216) | 2.00 | 1.00 |
| AddToCart (169) | 2.19 | 1.04 |
| ReserveStock (124) | 2.02 | 1.13 |
| PlaceOrder (111) | 1.51 | 1.01 |
| Checkout (77) | 2.19 | 1.21 |
| ShipStock (46) | 2.00 | 1.00 |
| PayOrder (35) | 2.16 | 1.31 |

The durations are of one run each on a machine that ran other things, and
say no more than that nothing got slower. What is left above one call:
a command that rejects on kept state reads the stream before it records
the rejection (16 of the 124 ReserveStock, out of stock), a command sent
again whose first outcome was a rejection reads its outcome after that (7
of the 35 PayOrder), a command's first on a stream reads it, a command
that loses a race or stores a snapshot sends a second batch.

Two processes on one stream with an inline callback, 400 commands of the
one while the other writes before every tenth: 2.60 database calls per
command before and 1.50 after; before every second: 3.00 and 2.00. A test
has two processes deposit to one account at once, 60 commands each: every
command that succeeded is in the stream and in the inline projection once
(118 to 120 of the 120 in five runs; the others lost five races in a row).

The crash test passed on the change (50 rounds, 22,420 commands, 111 s).

## A rejection decided on kept events

A handler's rejection decided on the events a process keeps counted only
once the command had read the stream and decided again: one call for the
read, one to record the rejection under the command's id, and for a
rejected command sent again a third, the read of the outcome recorded
first. In the EC run above those were the 16 of 124 ReserveStock commands
that found no stock, and the 7 of 35 PayOrder commands rejected or sent
again.

The statement that records a rejection now records it only while the
command's streams are at the versions of the kept events, and the batch
that carries it also reads the outcome a taken id was recorded with. A
rejection on kept events is one database call, and so is a rejected command
sent again; when another process has written the stream since, the
statement refuses and the command reads the stream and is decided again,
as before.

## A snapshot with the append

A stream with `SnapshotEvery(n)` stored its snapshot after the command
whose events passed a multiple of n, as a batch of its own before the
command returned: one more database call in one command of n, and a
snapshot that a failure after the append left unstored. The snapshot now
travels in the append's batch, behind the same gate as the events, and is
stored with them or not at all. With a snapshot every three versions that
is 1.00 database calls per command instead of 1.33; EC's streams take one
every 100 versions.

EC simulator after this and the rejections above (the run before is that of
"An inline callback before the append"): 1,857 sampled commands at 1.02
database calls each (1.03 before), ReserveStock 1.00 (1.13), PayOrder 1.00
(1.31), Checkout 1.12 (1.21), and no ROLLBACK call. What is left above one
call is a stream's first read by a process (a `SELECT` before the batch), a
batch sent again after a serialization conflict or a lost race (5 of the 65
Checkout commands), and the first command of a process, which reads the
database's identity.

The command spans of that run were slower (p50 24.5 ms, and 24.2 ms in a
second run) than those of the run before it (16.6 ms). The machine was: a
run of the commit before these two changes, made right after, had a p50 of
24.9 ms. Durations of runs made at different times are not compared here.

## What a reaction reads

Two reads of reactions were left in the EC simulator's traces, both urdr's.
A reaction that called a step read the event's steps first: 1,015 `SELECT`
calls beside the 2,293 statements that recorded a step, 1.44 database calls
per step. And a reaction that asked for the state of its event's stream at
the event's version (`StateAt(ctx, id, r.Version)`) loaded the stream,
although its process had appended the event and kept it: 625 loads under
625 reactions, 201 of them of streams with snapshots.

The steps recorded for a round's events are now read in the round's batch
and given to the reaction, and `StateAt` at a version is built from the
events the process keeps when it keeps them up to there. In the simulator
run after the change (10 customers, one minute, a fifth of the traces
sampled): 2,817 steps at 1.00 database calls each, with no `SELECT` among
them, and one statement directly under a reaction, the load of a stream its
process did not keep. The simulator reported no problems.

## What is left above one call

The simulator run of "What a reaction reads" had 2,217 sampled commands and
2,244 database calls under them, 1.012 a command. The 27 calls beside the
commands' own:

- 4 read the database's identity, once in a process: its first command. A
  process learns it now from the read `Migrate` makes anyway.
- 5 loaded a stream the process did not keep. This run and the four after
  it had 33 such loads, each among the first three sampled runs of its
  command in a service that had just started: 30 read a stream that had no
  event yet, 3 a product that had one. That is what the reads of a command
  look like before it has found four new streams in a row and takes the
  next for new ("A command that keeps creating streams").
- 18 were batches sent again after a serialization failure. PostgreSQL
  gives two reasons. 7 were a concurrent update, a row two commands changed
  at once ("Commands that race on a stream or a shard"): 6 in the order and
  notification services and 1 in EC's analytics service, whose projection
  adds every paid order to totals. 11 were a read another command wrote
  under: 10 commands of EC's cart service and 1 of its order service.

A statement that finds a row by its key, such as `UPDATE carts ... WHERE
cart_id = $1`, locks the index page it read under SERIALIZABLE, and a
command that adds a row adds an entry to that page. Two transactions that
each change one row so and add another: the second to commit fails. With
the change made by `INSERT ... ON CONFLICT (cart_id) DO UPDATE` both
commit (tried on a table of 50 rows with its index scanned). The cart service's projection
changed a cart's row with such an UPDATE on every event, and an index held
a column every command changed. Two changes to EC, with the sampled cart
commands sent again for each reason:

| EC's carts projection | For a read | For a concurrent update |
| --- | --- | --- |
| as it was (one run) | 10 of 261 | 0 |
| no index on the column every command changes (two runs) | 2 of 380 | 5 |
| and the row changed with an upsert on its key (two runs) | 0 of 566 | 2 |

Of the checkouts, 7 of 78, then 1 of 110, then none of 161 were sent again
for a read. The index did most of it; two runs cannot tell the upsert's
part from chance, and the two transactions above are what says it removes
the read.

In the two runs after the upserts, 4,611 sampled commands took 1.008
database calls each: none read the identity, 15 loaded a stream, and 20
were sent again, every one for a concurrent update: 13 of the 3,923
commands of the other services (0.3%), and 7 of the 688 of EC's analytics
service (1.0%), whose inline projection also adds each paid order to a
daily total and to its products' totals with upserts. The databases' logs
of one more run name the statement that failed, for every command and not
the sampled ones alone: of 46 failures, 31 were the append's statement,
which changes the rows of the stream and of the shard's sequence, 12 the
upsert of the daily total, and 3 were reads in the order service: one at its projection's `UPDATE
orders ... WHERE order_id = $1`, one at the append's statement and one at a
COMMIT. With that UPDATE an upsert as well, the four runs after had 4
failures on a read, each at a COMMIT ("What a process does without work").
The 88 appends that failed in three later runs, each matched with the
appends other connections sent on its shard in the 50 ms before it: 63 had
one of another stream, the shard's sequence; 4 one of the same stream; 21
none in those 50 ms. With a second's window, the 125 appends that failed in
four runs each had another connection's append on their shard before them:
the append such a one ran into had begun more than 50 ms earlier. An append
fails this way when two commands write to one shard at once, which the
shard's sequence makes of them: 22 to 37 in a run of some 11,000 command
batches.
One run with that projection in the
background instead: none of that service's 325 sampled commands was sent
again, and the projection ran 171 sampled rounds of its own beside them.
EC keeps it inline: 7 second calls in 688 commands are fewer than a round
for every second one.

A handler that reads a stream's latest state (`StateAt(ctx, id, 0)`) is one
database call, as a read of a view is: 1,960 such reads in the run, most of
them EC's check of a session against its account, at a median of 6.5 ms
beside 5.9 ms for a read of the catalog's table. The latest state is read from the
database because another process may have appended; reading only the events
after those the process keeps would answer for a stream deleted meanwhile,
and at these streams' lengths the call, not its rows, is the cost.

## What a process does without work

The statements logged by the order service's database in one simulator run
(90 seconds): 7,692 batches, and 722 transactions with a BEGIN and a COMMIT
of their own, about 3,000 database calls. 341 were a follower's heartbeat
among its workers, three calls each; 352 a look for scheduled commands that
are due, five calls or six; 14 the clearing of a command that had run,
three calls. The others were the process starting.

Each is one call now: a batch as a command's is, without BEGIN or COMMIT,
and the look for due commands claims them in one statement. The run after,
on all eleven databases: 110 such transactions in all (16 in the order
service's database) beside 22,612 batches. About 80 were a process starting; about 30,
spread over the run, were a process claiming the requests made of it
(`urdr_requests`), some seven calls each, which it still does. A COMMIT is also where the order and
payment services failed on a read once or twice in each of the four runs
before, a heartbeat's in the one run whose statements were logged. A
heartbeat still reads the workers of its scope and can fail so, as a batch
that is sent again: none in the run after, one in the run after that.

## What a reactor asks before a round

The same logs, every statement of the eleven databases in one run counted
by its text: 9,155 command batches, and 79,243 times `SELECT name FROM
urdr_paused ORDER BY name`. Each group of a reactor's shards listed the
paused reactors whenever the process was woken, before looking for the
shards it was behind on: 111 times for 20 events of one reactor in a test.
Statements sent outside a round have no span, which is why the traces did
not show them. A round reads whether its reactor is paused with its events,
and tells with its progress, so the list is not read any more.

Next in that count was the read of a reactor's positions beside the shards'
heads, 35,901 times: each group of a reactor's shards asked which of them it
was behind on whenever the process was woken, 42 times for 20 events in a
test. A process now keeps the heads it knows, from the events it appended
itself and from one read of all heads when the store tells of events
appended elsewhere, and a reactor compares them with the head each shard
had when it last caught up. It reads its positions when it takes its
shards, after a read of the heads failed, after a failure was forgotten or
a reactor paused or resumed, and while the process is not listening.

The statements the eleven databases logged in a run before both changes
and in one after:

| Statement | Before | After |
| --- | --- | --- |
| command batches | 9,155 | 11,749 |
| all statements | 334,939 | 290,527 |
| statements for each command batch | 36.6 | 24.7 |
| list of the paused reactors | 79,243 | 0 |
| a reactor's positions beside the heads | 35,901 | 47 |
| all heads | 0 | 10,032 |

The simulator's customers sent more commands in the second run. A process
with a reactor read all heads for each notice of events there, its own
appends' among them: 10,032 reads. The store's poll for its notices reads
the database every 100 ms as it is; it now returns every shard's head, a
notice a Signal brings is told after one such read, and the process takes
the heads from the store. A run with that: 11,244 command batches, 271,028
statements, 24.1 for each command batch, no read of all heads, the
reactors' positions read 52 times, and the poll 9,878 times where it was
9,689.

A background projection or view asked for its positions the same way, each
time the process was woken and again after each batch: 42 times for 20
events of its process in a test. It now finds its lag as a reactor does,
and reads its positions for none of the 20, nor for 20 events of another
process. `AdvanceShards` tells whether its shards may have events left, so
that a batch which took all of them needs no second look. The example
shop's views are all inline, so its runs do not show this.

## What a remote command writes

A run with each statement's duration logged in place of its text
(`log_min_duration_statement = 0`), on the eleven databases: 285,379
statements for 13,074 command batches. 12,477 of them recorded a step, each
in a round trip of its own, and every one was a remote command's: 6,279
requests, written before delivery, and 6,198 responses, written after. The
example shop calls no `Step` of its own.

A reaction that finishes forgets its steps in the transaction of its
progress, so a response row was written to be deleted. The destination
answers a request sent again from its record of the command id, which is
what `RemoteCommand` asks of it, so the response is recorded only when the
reaction fails or gives up on its event after it, for the retries. The run
after: 6,292 requests and no response written, one round trip less for each
remote command sent. The destinations were not called again more often: a
command id came a second time in 80 of 13,074 command batches before and
in 69 of 11,124 after, 0.6 % in both. The durations of the two runs do not
compare: the machine was busier in the second, where the poll, which the
change does not touch, took 1.03 ms on average against 0.65 ms.

The store's poll was the statement the first run's databases spent the most
time on, 5.8 s of 55.6 s: 8,970 polls, ten a second for each process, at a
median of 0.16 ms (0.08 ms to bind, 0.08 ms to run) and a mean of 0.65 ms.
It does not grow with the commands, `WithPollInterval` sets it, and a
process with a Signal polls once a second. The renewals of leases were 1.6 %
of the time (1,528), the heartbeats of workers 1.2 % (988 of three
statements), and the looks for due commands 1.5 % (870).

## What a reaction still asks

In that first run, a reactor's round was two round trips around its
handler, and a remote command one more:

| Round trip | Count | Database time |
| --- | --- | --- |
| the round's read: paused and position, events, steps | 15,028 | 9.6 s |
| the request of a remote command, before delivery | 6,279 | 2.5 s |
| the round's progress, with what the reaction wrote | 15,180 | 5.5 s |

of 55.6 s for 285,379 statements. The read is where a reactor learns that
it is paused before it starts a reaction, where it is, and which steps an
earlier run of the reaction recorded. A process could react to the events
it appended itself without it, from the records it has: it would then learn
of a pause by the store's notice, up to a poll later than now, and the
append would have to return the time the store gave its events, which a
reaction's timers are ordered by. The request is recorded before delivery
so that a reaction run again sends what it sent, as the distribution design then
required. Both were kept then; the read is gone for a process's own events
since, and so is the request's write for a reaction that finishes, as told
below.

## The events a reactor does not take

A counter in the reactor, for one run: the reactors whose handlers are all
`ReactTo` read 15,839 events, and no handler took 8,440 of them. Each was a
round of two round trips, the read and the progress, to run nothing: 2,041
of the 2,375 events of the shop's orders that its payments reactor read,
1,806 of the 2,243 of its carts that the reactor placing orders read. Rounds
that read no event at all were 68 of 25,576.

A process knows the events it appended itself. A reactor now tells the
cases its handlers take, and when every event a shard has after the head the
reactor caught up at is the process's own and none is taken, it moves its
position past them with one statement that reads no event.

Two earlier forms read the log to find the events to pass. The first was
sent with the read of every round of a reactor that passes any event: the progress transactions fell from 13,939 to
9,112, but its 9,585 statements took 1.30 ms each on average, 12.4 s
of a run's 79.7 s. The second was sent alone, only when the process knew
that the events were its own: 4,848 statements of 1.82 ms on average, and
the time of all statements rose from 75.0 to 83.6 s. Both were dropped for
the statement that reads nothing.

One run before and one after, both with the responses of remote commands
not written, counted from the durations the databases logged:

| Statements of eleven databases | Before | After |
| --- | --- | --- |
| command batches | 11,126 | 11,270 |
| rounds' reads | 13,750 | 9,310 |
| progress transactions | 13,939 | 9,524 |
| statements that pass events, sent | 0 | 4,626 |
| round trips of reactors for each command batch | 2.49 | 2.08 |
| all statements for each command batch | 22.5 | 19.7 |
| time of all statements | 75.0 s | 72.0 s |

A statement that passes events took 0.74 ms on average with its bind, and
the poll, which the change does not touch, 1.09 ms before and 1.21 ms after.
The times are of one run each on a machine that runs eleven databases, and
say no more than that the change did not add to them. The appends that
failed on their shard's sequence were 27 in the run after, and no statement
that passes events failed.

A counter in the reactor's loop, for one run more, told what became of the
events each time a reactor that can pass any was behind. That run logged no
statements and had more events than the two of the table:

| Events after the head the reactor caught up at | Events | Of them no handler takes |
| --- | --- | --- |
| all the process's own, none taken: passed | 8,863 | 8,863 |
| all the process's own, a taken one among them: a round | 8,863 | 605 |
| the first of a shard for the reactor: a round | 770 | not counted |
| one of them not known as the process's own: a round | 35 | not counted |

The two first counts are equal by chance; they are sums over six services
that differ in each. 8,357 statements moved the 8,863 events. The 605 cost
nothing of their own: their round ran a handler for another event. The
rounds left for events no handler takes are the 770, which a database that
is not new has had already, and the 35.

## A process's own events without the read

An append now returns its events as a read gives them, with the time the
store gave them, and a process keeps the last 16 of each shard whole. A
reactor that knows where it is on a shard reacts to the events its process
appended after that with no read. One run before and one after, both with
every statement logged:

| Statements of eleven databases | Before | After |
| --- | --- | --- |
| command batches | 11,824 | 11,678 |
| rounds' reads | 9,653 | 874 |
| progress transactions | 9,902 | 10,157 |
| statements that pass events, sent | 4,856 | 4,798 |
| round trips of reactors for each command batch | 2.06 | 1.36 |
| all statements for each command batch | 19.3 | 17.5 |
| time of all statements | 67.8 s | 64.9 s |

The poll took 8.1 s before and 8.8 s after. The simulator's services are
one process for each database, so nearly every event is the process's own:
with more processes on a database, the events of the others are read as
before. The price is the pause: a process learns of one another process made
by the store's notice, at the latest by its next poll, and reacts to its own
events until it does, where a round's read told it before each reaction.
The run before was of a build with a counter in the reactor's loop, which
sends nothing.

## What a process still sends by the clock

A remote command's request is no longer written before delivery: the
destination holds a command id for the request it took, and fails another
sent under it, so a reaction writes its request, with its response, only
when it does not finish. The leases a process holds are renewed in one
statement, where each renewed itself. One run before both and two after,
with every statement logged:

| Statements of eleven databases | Before | After | After |
| --- | --- | --- | --- |
| commands with an id | 11,479 | 16,048 | 13,251 |
| steps written | 6,952 | 0 | 0 |
| steps forgotten with progress | 6,037 | 0 | 0 |
| lease renewals | 1,768 | 116 | 116 |
| polls | 9,271 | 9,529 | 9,422 |
| all statements for each command | 17.76 | 15.85 | 16.05 |

The two runs after differ by a fifth in the commands they ran, on a machine
that was busy with other work, so the time of the statements tells nothing
of the change, and the counts do.

What a process sends whether it has work or not is then the poll, ten times
a second, the workers' heartbeat (three statements in one round trip, under
twice a second for each database) and one renewal for all its leases. The poll is the largest
of them: in the second run after it was 14% of the time of all statements,
8.4 s of 59.2 s, on eleven databases that ran about twenty commands a second
each. Its bind took 0.09 ms and its execute 0.10 ms at the median; the mean
of each was 0.4 ms, since one in a hundred took 6.7 ms or more on the busy
machine. On a quiet database the statement's round trip was 0.063 to
0.069 ms, of which 0.022 ms is the round trip of a `SELECT 1`; it read
`urdr_followers` twice, and reads it once since, at 0.059 to 0.063 ms. The
cost does not grow with the commands, and `WithPollInterval` or a
`coord.Signal`, with which the poll runs once a second, lowers it.

The reads a reactor's rounds still make were counted by why, in one run of a
build that counts them, with 823 in all before and these 862:

| Why a round read | Reads |
| --- | --- |
| the reactor's first round on the shard in the process | 774 |
| an event the process does not know as its own yet | 77 |
| nothing left to read when the round ran | 6 |
| the round after one that read nothing | 4 |
| a pass the store refused | 1 |

The first round of a reactor on a shard is the one that learns where an
earlier process left it and which steps that one recorded, once for each
reactor and shard in a process's life: the run is a minute on new
databases, so it counts them all. The 77 are one event in about two
hundred. A build that counted them found every event the poll told of
first, 85 in its run, among the process's own a moment later, and none of
another process: the poll had read the head between an append's commit and
its return. Heads seen while an append is in flight are since held until it
is back, for 20 ms at the most. A run with every statement logged then had
792 reads of rounds, where the two before had 873 and 900.

The first round of a reactor on a shard read to learn where the reactor
was, which the read of its positions had told already for every shard it
had nothing left on. That read now tells whether the reactor is paused as
well, and the reactor keeps the positions unless it is: the first event its
process appends to such a shard needs no read either. A run with every
statement logged had 16 reads of rounds, where the one before had 792.

## Every statement of a run, by what sends it

One simulator minute on main after the changes above, with every statement
logged: 252,970 statements of eleven databases for 16,172 commands with an
id, 15.6 for each. Each of the 98 kinds of statement is counted in one row,
and none is left over.

| What sends them | Statements | Share | For each command | What bounds them |
| --- | --- | --- | --- | --- |
| a transaction's isolation level and index scans, two for each transaction, in its round trip | 65,082 | 25.7% | 4.02 | the transactions |
| a command: its id and outcome, its streams, its shard's head, its events | 65,057 | 25.7% | 4.02 | the commands, one round trip each |
| the application's own tables, in inline projections and queries | 44,481 | 17.6% | 2.75 | the application |
| a reaction's progress: three statements in one round trip | 42,364 | 16.7% | 2.62 | the reactions |
| a command's read of its stream's state | 11,621 | 4.6% | 0.72 | the commands whose state is not kept |
| the poll | 9,019 | 3.6% | 0.56 | the time, ten a second for each process |
| the pass of events none of a reactor's handlers takes | 7,012 | 2.8% | 0.43 | the events passed, one statement for a run of them |
| the workers' heartbeat, three statements in one round trip | 3,285 | 1.3% | 0.20 | the time |
| the timers of reactions | 2,500 | 1.0% | 0.15 | the reactions that set one |
| the schedule: the look for what is due, and its claims | 1,169 | 0.5% | 0.07 | the time and the commands due |
| the build of an inline projection's tables at Migrate, a read for each shard | 583 | 0.2% | 0.04 | once for a projection's version |
| requests, the registry and what a process reads when it starts | 501 | 0.2% | 0.03 | the start of a process |
| leases: taken, renewed in one statement, given back | 256 | 0.1% | 0.02 | the time and the reactors |
| a reactor's read of its positions | 33 | 0.0% | 0.00 | the start of a process, a pause, a skip |
| a reactor's round that reads its events | 7 | 0.0% | 0.00 | see below |

The seven rounds that read were counted by why in the same run, by a build
that counts them: all seven were for an event the process did not know as
its own yet when its reactor was woken for it.
No round read for a first event on a shard, for a position the reactor did
not know, or after a pass the store refused.

What the statements of a transaction cost beside its round trip was
measured with `pgbench` on a quiet database, one client: a pipeline of a
`SELECT 1` took 0.022 ms, with the isolation level set before it 0.025 to
0.028 ms, and with the index scans set as well 0.027 to 0.029 ms. The two
settings are 0.005 to 0.007 ms of a transaction; the 3.5 s the log shows
for them is the logging of 65,082 lines. A statement more or less in a
round trip is about 0.003 ms, so folding the three statements of a
reaction's progress into one would save about 0.08 s of such a run. They
are one statement since, for a reaction that writes nothing with its
progress: a run after had 12,100 progress statements and 2,079 failure
cleanups and pause checks beside them, where this one had 14,119 of each,
and 14.4 statements for each command.

The poll reads the shards' heads, which alone took 0.042 to 0.047 ms where
the whole poll took 0.059 to 0.063 ms and a `SELECT 1` 0.022 ms: what it
reads beside the heads, to tell of pauses, requests, failures and the
schedule, is 0.017 ms of it. How often it runs is `WithPollInterval`, the
time another process's events may wait, which is the application's to set.

The seven rounds that still read were for heads that were held and told
early: the store sees heads with every notice, those of the process's own
events too, and a second sight of them told what was held. A build that
counted found each such event the process's own, 0 to 15 ms after the read.
Heads are since held until the appends in flight are back or 20 ms have
passed, whatever notices come. A run with every statement logged then had
no read of a reactor's round, for 14,204 commands.

## The count again, and what was tried against what is left

One more simulator minute on main after the two changes above, with every
statement logged: 182,693 statements of 96 kinds for 12,555 commands with
an id, 14.55 for each, each kind counted in one row.

| What sends them | Statements | Share | For each command |
| --- | --- | --- | --- |
| a transaction's isolation level and index scans | 51,116 | 28.0% | 4.07 |
| a command: its id and outcome, its streams, its shard's head, its events | 50,481 | 27.6% | 4.02 |
| the application's own tables | 34,615 | 18.9% | 2.76 |
| a reaction's progress | 14,855 | 8.1% | 1.18 |
| the poll | 9,386 | 5.1% | 0.75 |
| a command's read of its stream's state | 9,312 | 5.1% | 0.74 |
| the pass of events none of a reactor's handlers takes | 5,358 | 2.9% | 0.43 |
| the workers' heartbeat | 3,328 | 1.8% | 0.27 |
| the timers of reactions | 1,926 | 1.1% | 0.15 |
| the schedule | 931 | 0.5% | 0.07 |
| the build of an inline projection's tables at Migrate | 576 | 0.3% | 0.05 |
| requests, the registry and what a process reads when it starts | 515 | 0.3% | 0.04 |
| leases | 257 | 0.1% | 0.02 |
| a reactor's read of its positions | 37 | 0.0% | 0.00 |
| a reactor's round that reads its events | 0 | 0.0% | 0.00 |

The two settings of a transaction cannot be one statement. `SELECT
set_config('transaction_isolation', 'serializable', true),
set_config('enable_seqscan', 'off', true)` fails with `SET TRANSACTION
ISOLATION LEVEL must be called before any query`, in a transaction block
and in a pipeline alike: the level is to be set by a statement that takes
no snapshot, and the other setting by one that may be sent outside a
transaction block. With BEGIN and COMMIT a batch would send three
statements for them where it sends two. They are 0.005 to 0.007 ms of a
transaction.

The statements of a command are one round trip. Each sets what the next
ones are gated by (the claim of the command's id, the validation of its
streams), and a setting made by a statement gates only those after it, so
they are not one statement; a statement in a round trip is about 0.003 ms.
What fewer statements could gain at the most was measured by leaving two of
them out altogether, in a build for the measurement: the read of an outcome
recorded under the command's id, and the guard that fails a refused command.
`BenchmarkExecute/existing-stream`, six runs of three seconds each, taken in
turn:

| A command's batch | Median | Fastest | Slowest |
| --- | --- | --- | --- |
| as it is, five statements beside the settings | 0.888 ms | 0.726 ms | 0.997 ms |
| without the two | 0.924 ms | 0.750 ms | 1.104 ms |

The runs of the two overlap from end to end: leaving the statements out,
which folding them into others cannot beat, gains nothing this benchmark
can see.

A notice from PostgreSQL in place of the poll was measured with `pgbench`
on a quiet database: a `SELECT pg_notify(...)` took 0.022 to 0.023 ms where
a `SELECT 1` took 0.021 ms for one client, and 0.150 ms where a `SELECT 1`
took 0.055 ms for eight clients at once, since notices are queued one
commit at a time. The poll is ten statements of about 0.06 ms a second for
each process, 0.6 ms; a notice with each commit costs more than that from
about six commits a second among concurrent writers, and adds a listening
connection to each process. The poll was kept.

## Fewer statements in a command's batch, measured in pairs

The six runs above could not tell a gain of a few percent from none. The
same question was put again so that the machine's load, which moved the
median from 0.60 to 0.78 ms between runs, cancels: one process for each
variant, 3,000 commands each, the variants taken in turn in 24 rounds, the
order of the turn rotated, and each variant compared with the unchanged
batch of its own round. The variants were built for the measurement and are
not in the tree. `existing-stream` is one caller on one stream;
`parallel` is eight callers, each command on a new stream; both send a
command id. The machine ran other work at a load of 8 to 11 on 8 cores
throughout, so only the differences are evidence.

| A command's batch | `existing-stream`, against the batch as it is | `parallel`, against the batch as it is |
| --- | --- | --- |
| without the read of a taken id's outcome and without the guard, 72 rounds | -0.032 ms (-4.1%), 95% interval -0.050 to -0.013 | -0.012 ms (-5.1%), -0.019 to -0.005 |
| the two folded into the statements beside them, 24 rounds | -0.022 ms (-2.8%), -0.066 to +0.023 | +0.002 ms (+0.6%), -0.012 to +0.015 |
| the two settings made by the connection instead of the batch, 24 rounds | -0.017 ms (-2.2%), -0.044 to +0.011 | -0.004 ms (-1.8%), -0.018 to +0.009 |

Leaving the two statements out, which commits refused commands and answers
a command sent again with nothing, is 4 to 5% of a command that does
nothing but append. It is the most that folding them could gain.

Folded, the statements keep their work. The claim of the id and the read of
the outcome recorded under a taken one became one statement, the claim's
row beside the outcome's with `UNION ALL`, the read behind `NOT EXISTS
(SELECT 1 FROM c)`; the guard became a column of the last check statement
that fails for a refused command, with the reason in its message. The
store's tests and `tests/` passed on it. In 24 rounds its interval on
`existing-stream` holds both no gain and all that leaving the statements
out gains, so it was run again alone against the batch as it is, 72 rounds
in alternating order: -0.009 ms (-1.5%), 95% interval -0.019 to +0.001,
faster in 41 rounds of 72. On `parallel` it gains nothing, and on one
stream with eight callers (`one-stream-parallel`) it was -0.009 ms, -0.032
to +0.015, with no aborted command in any variant. The fold is worth at
most 0.019 ms of a command from one caller, 3%, and most likely half of
that; from eight callers it is worth nothing.

The first form of the folded claim read the outcome through `LEFT JOIN
LATERAL (... WHERE key = $1 AND c.key IS NULL)`. It passed the same tests
and took `parallel` from 0.229 to 0.469 ms for a command, slower in 24
rounds of 24. Its plan, read with `EXPLAIN ANALYZE` in a SERIALIZABLE
transaction, joins with the filter `c.key IS NULL` and so searches the
index for the id the statement has just claimed, which leaves a predicate
lock on a page of the index (`pg_locks`); the plan of the second form puts
the read behind a one-time filter, never runs it, and leaves no such lock.
A fold of these statements that reads right, and passes every test, can
cost that much; the one that does not gains at most 3% for one caller. The
batch was kept as it is.

The settings made by the connection (`default_transaction_isolation` and
`enable_seqscan` in its options, and neither statement in the batch) stand
for every way to set them outside the batch: the role's or the database's
settings and a statement after connecting send the same batch. Their
interval holds no gain and a gain of 0.04 ms alike. They were not taken up
for what they change: every other statement of the connection would be
SERIALIZABLE and averse to sequential scans, the application's own among
them. A batch without the settings at all was 0.037 ms faster on
`parallel` in 14 rounds; that is READ COMMITTED against SERIALIZABLE, not
two statements, and no gain to be had. The two statements were kept.

## The count on a second run

A second simulator minute on the same commit, every statement logged and
each kind put in its row by the same rules:

| What sends them | First run | For each command | Second run | For each command |
| --- | --- | --- | --- | --- |
| all | 182,693 | 14.55 | 199,992 | 14.32 |
| a transaction's isolation level and index scans | 51,116 | 4.07 | 56,498 | 4.05 |
| a command: its id and outcome, its streams, its shard's head, its events | 50,481 | 4.02 | 56,096 | 4.02 |
| the application's own tables | 34,615 | 2.76 | 37,949 | 2.72 |
| a reaction's progress | 14,855 | 1.18 | 16,520 | 1.18 |
| a command's read of its stream's state | 9,312 | 0.74 | 9,909 | 0.71 |
| the poll | 9,386 | 0.75 | 9,268 | 0.66 |
| the pass of events none of a reactor's handlers takes | 5,358 | 0.43 | 6,060 | 0.43 |
| the workers' heartbeat | 3,328 | 0.27 | 3,277 | 0.23 |
| the timers of reactions | 1,926 | 0.15 | 2,119 | 0.15 |
| the schedule | 931 | 0.07 | 925 | 0.07 |
| the build of an inline projection's tables at Migrate | 576 | 0.05 | 576 | 0.04 |
| requests, the registry and what a process reads when it starts | 515 | 0.04 | 503 | 0.04 |
| leases | 257 | 0.02 | 262 | 0.02 |
| a reactor's read of its positions | 37 | 0.00 | 30 | 0.00 |
| a reactor's round that reads its events | 0 | 0.00 | 0 | 0.00 |

Both runs have 96 kinds of statement and 12,555 and 13,962 commands with an
id. What a command or a reaction sends is the same for each command in
both, to 0.03 of a statement. What the time sends is the same in both
whatever the commands: the poll, 9,386 and 9,268, the heartbeat, the
schedule and the leases. The poll is therefore a cost of each process for
each second, ten statements of about 0.06 ms, and not of a command: 0.75
of a statement for each command at this rate, less at a higher one.
`WithPollInterval` sets it, and with a `coord.Signal` the store polls once
a second.

The simulator runs one process for each database, which is the best case
for what a process knows of its own events. The counts are of two minutes
on one machine.

## The fold, in the tree

The fold was then made, with a test for what the first form did wrong:
`TestACommandsClaimLeavesNoPredicateLockOnItsKeysIndex` fails a command
whose claim leaves a predicate lock on `urdr_commands` or its key's index,
and failed on the `LATERAL` form before the form in the tree was written.
The statement that claims a command's id answers the outcome recorded under
a taken one, and the last statement that checks a command's streams fails
for a refused command, in a batch with the store's statements alone and in
one that carries an inline callback's statements. A command with an id is
five statements where it was seven: the two settings, its id, its stream,
its events with its outcome.

The count rows above put the read of a taken id's outcome with the
application's own tables: its text names `urdr_commands` after the 90
characters the rows were told by. It was one statement for each command.
With it in the command's row, the two runs before the fold and a third
simulator minute after it:

| What sends them | Before, first run | Before, second run | After |
| --- | --- | --- | --- |
| commands with an id | 12,555 | 13,962 | 16,366 |
| all statements, for each command | 14.55 | 14.32 | 12.10 |
| a command: its id and outcome, its streams, its shard's head, its events | 5.04 | 5.03 | 3.04 |
| a transaction's isolation level and index scans | 4.07 | 4.05 | 4.02 |
| the application's own tables | 1.74 | 1.70 | 1.65 |
| a reaction's progress | 1.18 | 1.18 | 1.17 |
| a command's read of its stream's state | 0.74 | 0.71 | 0.74 |
| the poll | 0.75 | 0.66 | 0.55 |
| the pass of events none of a reactor's handlers takes | 0.43 | 0.43 | 0.44 |

A command sends two statements fewer, in both kinds of batch. In time the
tree's build is not told from the one before it. The two were run in pairs,
2,000 commands a round. `existing-stream`, `parallel` and
`one-stream-parallel` send a command with an id and an inline projection's
statement, `stream-view` and `one-stream-view-parallel` one with an id and a
view:

| Benchmark | Rounds | The fold against the build before it | Faster in |
| --- | --- | --- | --- |
| `existing-stream` | 72 | -0.002 ms, 95% interval -0.022 to +0.018 | 35 |
| `stream-view` | 72 | -0.021 ms, -0.041 to -0.001 | 45 |
| `stream-view`, an earlier 30 | 30 | +0.031 ms, +0.000 to +0.062 | 11 |
| `parallel` | 30 | +0.019 ms, -0.012 to +0.049 | 13 |
| `one-stream-parallel` | 30 | +0.016 ms, -0.040 to +0.072 | 16 |
| `one-stream-view-parallel` | 30 | +0.049 ms, -0.021 to +0.119 | 14 |

The two runs of `stream-view` disagree in sign, each just outside no
difference, and together are -0.005 ms: the machine's load, 7 to 12 on 8
cores, moves a round more than the fold does. No command was aborted in any
round. In the logged simulator minutes PostgreSQL refused a transaction for
its read and write dependencies 1 and 3 times before the fold and once
after it, and for a concurrent update 41, 49 and 66 times, 3.3, 3.5 and 4.0
for each thousand commands as the commands of a minute rose from 12,555 to
16,366. What the fold is known to gain is the statements, a seventh of what
PostgreSQL parses, binds and logs for a command, and not time;
`mise run crash` passed on it.

## What a transaction's index-scan setting is for, and what refuses a transaction

The transactions PostgreSQL refused in the logged minutes, by the statement
it refused them at, the two runs before the fold and the one after it:

| Refused at | Before, first run | Before, second run | After the fold |
| --- | --- | --- | --- |
| the shard's counter, for a concurrent update | 33 | 43 | 50 |
| for each thousand commands | 2.6 | 3.1 | 3.1 |
| the application's row of a day's sales, for a concurrent update | 6 | 6 | 16 |
| the schedule's claim, for a concurrent update | 2 | 0 | 0 |
| anywhere, for read and write dependencies | 1 | 3 | 1 |

None is refused at the claim of a command's id or the check of its stream.
Two commands on one shard at once refuse one of them at the counter, three
in a thousand before the fold and after it. The rest of the rise from 3.3
to 4.0 in a thousand is the example's own row for a day's sales, which
every order of the day updates.

Each transaction sends `enable_seqscan = off` beside its isolation level,
two of its statements. One more minute was run without that setting in the
batches, in a build for the measurement. The store's tests and `tests/`
passed but for those that count statements, and a command sent 10.22
statements where it sent 12.10. PostgreSQL refused 46 transactions for
their read and write dependencies where it had refused 1: 29 at the
workers' heartbeat, which reads the few rows of `urdr_workers`, and 14 at
`DELETE FROM cart_lines WHERE cart_id = $1`, a statement of the
application's inline projection on a table of few rows. A sequential scan
locks the whole table for SERIALIZABLE, so carts that have nothing in
common conflict. The setting is what keeps an application's statements on
small tables from that, whatever the application writes, and it was kept
in every batch: a batch that carried only the store's statements could do
without it only while each of them is known never to scan, and making the
settings by the connection gained no time that could be measured.

## Appends of a process to one shard, in turns

Two transactions that move one shard's sequence at once cannot both commit
under SERIALIZABLE: the second waits for the first and is refused, and the
store sends it again after a pause. A lock of the shard in PostgreSQL was
tried and dropped above for what it did to several processes on one
stream. The appends of one process now take turns for a shard in the
process, as its commands on one stream do: nothing is locked in PostgreSQL,
and an append waits for the one before it instead of being refused behind
it.

Eight writers of one process each appended 20 events to a stream of their
own, all eight on one shard: 160 appends took 231 to 253 round trips
before, and take 160 (`TestAppendsOfAProcessToOneShardAreNotSentAgain`,
appends alone, with a command id, and with an inline callback).

`BenchmarkExecute`, the build before against the build with turns in
pairs, 20 rounds of 2,000 commands, ms for a command (`parallel` is
commands on new streams, on any of 64 shards):

| Benchmark | Callers | Before | With turns | Difference, 95% interval | Faster in |
| --- | --- | --- | --- | --- | --- |
| `parallel` | 8 | 0.224 | 0.177 | -0.050, -0.065 to -0.034 | 18 of 20 |
| `parallel` | 32 | 0.345 | 0.174 | -0.169, -0.185 to -0.154 | 20 of 20 |
| `one-stream-parallel` | 8 | 0.544 | 0.540 | +0.012, -0.015 to +0.038 | 11 |
| `one-stream-parallel` | 32 | 0.576 | 0.559 | -0.022, -0.050 to +0.006 | 14 |
| `one-stream-view-parallel` | 8 | 0.746 | 0.749 | +0.026, -0.025 to +0.077 | 9 |
| `one-stream-view-parallel` | 32 | 0.768 | 0.773 | +0.005, -0.036 to +0.046 | 11 |
| `existing-stream` | 1 | 0.683 | 0.698 | +0.034, -0.021 to +0.088 | 6 |
| `stream-view` | 1 | 0.558 | 0.547 | +0.009, -0.040 to +0.058 | 10 |

Commands on streams of many shards are a fifth faster from eight callers
and twice as fast from 32; the others, which never had two appends on one
shard at once or already took turns for their stream, are not told from
before. In a logged simulator minute PostgreSQL refused no transaction at
a shard's counter, where it had refused 33, 43 and 50; what it still
refused was 11 at the example's row of a day's sales and one for its read
and write dependencies. `mise run crash` passed.

`existing-stream` leaned slower in two of the runs, so it was run again
alone against the build before, 72 rounds: +0.002 ms, 95% interval -0.018
to +0.021, faster in 31; `parallel` beside it was -0.062 ms, -0.077 to
-0.046, faster in 68 of 72.

Several processes were stood for by several stores on one database, each
with its own pool and its own turns. Eight writers in all appended 150
events each, with a command id, to eight streams of one shard, three runs
of each (round trips for an append, and appends a second):

| Stores and their writers | Before | With turns |
| --- | --- | --- |
| 1 of 8 | 1.06 to 1.13, 1,519 to 1,639 | 1.00, 2,367 to 2,691 |
| 2 of 4 | 1.07 to 1.11, 1,638 to 1,865 | 1.04 to 1.18, 1,931 to 2,200 |
| 4 of 2 | 1.08 to 1.09, 1,527 to 1,639 | 1.08 to 1.10, 1,553 to 1,973 |
| 8 of 1 | 1.09 to 1.14, 1,516 to 1,657 | 1.07 to 1.13, 1,487 to 1,503 |

One process appends half again as fast to a shard, and several are not
slower than before: a store with one writer takes turns with nobody, and
appends of different stores are refused behind each other as they were.

An append that writes no event moves no sequence and takes no turn
(`TestAnAppendWithoutEventsWaitsForNoTurn`). The simulator and the
benchmarks run one process for each database; the stores above share a
machine and a PostgreSQL with each other.

## The example's row of a day's sales, inline or in the background

What PostgreSQL still refuses in the EC simulator is the analytics
service's inline projection: it adds each paid order to the day's row of
`sales_days` in the transaction of the command that takes the order in, so
two such commands at once conflict on the row and one is sent again, 11
times in the logged minute. The projection was made a background one
(`NewBackground` for `NewInline`, the example's tests passing) and the
minute run again, counting the analytics database alone:

| The sales projection | Statements | Time in PostgreSQL | Refused transactions |
| --- | --- | --- | --- |
| inline | 16,684 | 3,690 ms | 11, for a concurrent update |
| in the background | 22,656 | 5,659 ms | 1, for read and write dependencies |

The times are of the statements, without the commits. In the background
nothing conflicts on the row, and the database does half again as much,
beside a commit of its own for each of the 1,261 rounds, 4.7 ms each on
this machine: each round of the projection is a transaction of its own
with its version read and its position, where the inline one rides on the
command's. Eleven commands sent again cost less than that, and the example
keeps the inline projection.

The poll is what a process pays to learn what other processes committed:
every shard's head, the reactors' progress, pauses, requests and the
schedule. Nothing a process does itself tells it that. PostgreSQL offers a
read by the clock (the poll, ten statements of about 0.06 ms a second for a
process, whatever the commands), a notice with each commit (measured above:
0.150 ms against 0.055 ms for a statement among eight writers) and logical
replication, a slot and a connection for each process. Outside PostgreSQL a
`coord.Signal` brings the notices and leaves one poll a second. No other
way was found to try.

## A background projection's round in two round trips

That run showed what a background projection's round sends: BEGIN with the
read of its events, then each statement of its handlers as a round trip of
its own, the checkpoint as another, and COMMIT as another. An inline
callback's statements already travel with COMMIT. A round's now do too: what
its handlers give `Exec` is kept and sent with the checkpoint and COMMIT, so
a round is two round trips whatever it executes
(`TestAdvanceSendsBeginWithItsRead`, four and six database calls before for
a round that writes one row for an event). A statement that fails fails the
round when it is sent, and a read through the round's `Tx` sends what was
kept before it (`TestAProjectionRoundsStatementsAreSentWithItsCheckpoint`).
The engine stops a projection on the event whose handler failed, and a
statement that fails with COMMIT belongs to no handler's `Exec`: the first
build of this retried such a round for ever. A round whose kept statement
PostgreSQL refuses is therefore run once more with each statement sent as
it is executed, and stops on its event as before
(`TestBackgroundProjectionStopsOnTheEventWhoseStatementFails`).

The build before against this one in pairs, ms:

| Benchmark | Before | After | Difference, 95% interval | Faster in |
| --- | --- | --- | --- | --- |
| `BenchmarkCatchUp/projection`, for each event of 20,000 | 0.339 | 0.058 | -0.285, -0.319 to -0.251 | 10 of 10 |
| `BenchmarkExecuteAndAwait`, a command and the wait for its projection | 3.005 | 2.165 | -0.867, -1.156 to -0.577 | 12 of 12 |

A projection that writes a row for an event passes stored events six times
as fast, and a command whose caller waits for the projection answers a
quarter sooner. `mise run crash` passed. The EC example has no background
projection. With its sales projection made one for a minute, as above, the
analytics database committed 1,716 rounds for 2,148 commands where it had
committed 1,261 for 2,246: rounds that end sooner take fewer events each.
That is one minute of each.

### A rebuild and a retry

A rebuild (`Rebuild`, and the first build of an inline projection by
`Migrate`) read 200 events and then sent each statement of their handlers
as a round trip of its own; the retry of a skipped event did the same for
its one event. A rebuild's statements now travel with its next read of
events, and a retry's in one batch before COMMIT
(`TestAReplaysStatementsAreSentWithItsNextRead`,
`TestARetriedEventsStatementsAreSentTogether`). One whose statement
PostgreSQL refuses is run once more from its start with each statement sent
as it is executed, so that the error still names the event.

`BenchmarkCatchUp/rebuild` rebuilds an inline projection that writes a row
for each of 5,000 events. The build before against this one, alternating,
ms for each event:

| | Before | After |
| --- | --- | --- |
| Six runs each | 0.186 to 0.207 | 0.011 to 0.018 |
| Mean | 0.198 | 0.015 |

A rebuild of such a projection is thirteen times as fast. One that fails
runs its handlers again from the first event. A background view's round
kept its writes already and is three round trips, the third being the
prefetch of the rows it folds into (`TestAViewsRoundIsThreeDatabaseCalls`).

A stream view's rebuild read each stream of a batch of events from the
database to fold it, a round trip for each stream. It now folds the events
the rebuild replays: a stream's events arrive in order, so its state is
folded from the first of them, and on from the batch before. Only a stream
whose events are further apart is read
(`TestStreamViewRebuildFoldsTheEventsItReplays`).
`BenchmarkStreamViewRebuild`, three events to a stream, 6,000 events, the
build before against this one, alternating, ms for each event:

| | Before | After |
| --- | --- | --- |
| Six runs each | 0.083 to 0.099 | 0.011 to 0.015 |
| Mean | 0.091 | 0.013 |

What a reset or a schema executes was at first still sent as it is
executed (it is kept since, as below). Kept in a batch, it made 11 resets
of the test suite fail and run again: a schema is several statements in
one `Exec`, and PostgreSQL takes one statement for each element of a batch
("cannot insert multiple commands into a prepared statement"). The retry of a skipped reaction
writes its timers and its skipped entry in one batch
(`TestARetriedReactionsWritesAreSentTogether`, eleven database calls to
eight for four statements), and a round is not run again for a statement
that was not answered because its context ended
(`TestARoundIsRunAgainForAStatementThatFails`). It is for a statement the
driver cannot send, as one with an argument that is not of its column's
type: the first build with this rule ran a round again only for an error
of PostgreSQL's, and a projection with such a statement was retried for
ever instead of stopping on its event
(`TestBackgroundProjectionStopsOnTheEventWhoseStatementCannotBeSent`).

## `Migrate` on a new database

Every test of an application migrates a database of its own, and so does a
process that starts. Counted with a tracer on the pool, `app.Migrate` on a
new database sent each statement of urdr's schema in a round trip of its
own, read all 64 shards to build a projection that has no event to read,
and created a view's table and each of its indexes in transactions of
their own. Now the schema is one query of several statements, which
PostgreSQL runs as one transaction; a replay asks first which shards hold
events and reads those, stopping at a read that is not full; a view's
table and indexes are one query; a reactor's seed is one statement; and
the versions of an application's projections are read in one query, with
the migration's lease and transaction only when one is to be built. A
seeded reactor's seed does not read the shards' counters (its plan has
them under a one-time filter, never executed), so it leaves no predicate
lock on them. A reset forgets a projection's progress, failures and
skipped events in one batch (`TestAResetForgetsAProjectionInOneDatabaseCall`,
seven database calls to five).
Database calls of `app.Migrate`, with five of a kind registered:

| Registered | New database, before | after | Migrated database, before | after |
| --- | --- | --- | --- | --- |
| Nothing | 52 | 8 | 5 | 1 |
| 5 inline projections with a schema | 417 | 44 | 10 | 2 |
| 5 background projections with a schema | 112 | 44 | 10 | 2 |
| 5 stream views | 92 | 18 | 45 | 11 |
| 5 reactors | 72 | 13 | 20 | 6 |

`TestMigratingANewDatabaseSendsItsSchemaTogether`,
`TestAReplayReadsNoShardWithoutEvents`,
`TestEnsuringAViewIsOneDatabaseCall` and
`TestSeedingAReactorIsOneDatabaseCall` hold the counts of the store's
part, and `TestMigratingAMigratedDatabaseIsACallAndOneForEachKindOfItsParts`
those of a process that starts. The EC example's `shop` tests, which
migrate eleven databases for each test, took 90.0 and 87.2 s before and
77.4, 80.0, 79.3, 79.6 and 83.9 s after, on a machine that ran other work.
Those tests ran one shop at a time; with two at once, which the test
server's connections allow, they take 62.7, 65.8 and 67.6 s.

A second pass took what was left of those counts. A reset's statements
without arguments, a schema of several statements among them, are kept and
sent as one query, and its other statements as a batch: with the first
read of a replay, or with the statements that forget a projection's
progress (`TestAResetsStatementsAreSentTogether`, ten database calls to
six for a reset of two tables, a schema, an index and a version). Sent that
way, no reset of the test suite or of the EC example's tests is run again
but the two whose schema is not SQL. The projections to build are those
whose versions the one read finds stale; each build reads its version
again under its own lease, so the transaction that read them all under
the migration's lease is gone. A view's version is recorded in the query
that creates its table, which leaves a stream view two database calls
when a process starts: that query, sent each time so that an index added
without a new version fails there, on a column the table does not have,
and the read of its active version. A new database with nothing
registered takes 21 to 26 ms for its 8 calls and one with five
projections 31 to 37 ms for its 44: what remains is PostgreSQL creating
the tables. On a migrated database, over a hundred runs, `Migrate` takes
0.21 ms with nothing registered (one call), 0.35 ms with five inline
projections (two calls), 1.06 ms with five reactors (six calls) and
1.99 ms with five stream views (eleven calls): 0.17 to 0.18 ms for each
call, so a reactor costs a process that starts 0.17 ms and a view
0.36 ms, once. The statements of a query are set apart by a line break
and a semicolon, so that a statement that ends in a comment does not take
the next into it, and a view's name with a dollar sign in it is recorded
in a call of its own. The store's `Migrate` keeps its hook and the lease
it runs under: the contract's tests and an application's own migration
run their statements there.

A third pass made what a process does when it starts one database call
for each kind of its parts, not for each part. The store's `EnsureViews`
takes all of an application's views and `Seed` all of its reactors, and
the singular methods are gone from the contract. `EnsureViews` reads the
active versions and which of the tables and indexes exist in one query,
and creates what is missing in another: views that lack nothing cost that
one read. The statements sent each time before took a `ShareLock` on the
table of each index that existed (`CREATE INDEX IF NOT EXISTS` locks
before it looks), so a process that started waited for the view's writers,
and with all views in one query would have held one view's lock while it
waited for another's; now it takes none
(`TestEnsuringAViewIsOneDatabaseCall` ensures a view a transaction is
writing). An index added without a new version is still missing, so its
statement is sent and fails on the column the table does not have, in an
error that names the view. A view whose version is behind is read once
more before it is rebuilt, since the one read is older by then: a process
that started with another does not rebuild what the other has
(`TestAViewAnotherProcessRebuiltIsNotRebuiltAgain`). `Run` seeds the
reactors it runs in one call,
in one `urdr.seed` span with the reactors' names, where each reactor
seeded itself (`TestRunSeedsTheReactorsItRunsTogether`). What a database
starts with (its number of shards, the schema's version, its identity and
a row for each shard) is in the schema's query, which leaves a new
database three calls: the read that finds no schema, that query, and the
read that verifies it and learns the identity. A database of another
number of shards is refused before any statement, and two migrations of a
new database with different numbers leave the first's
(`TestMigrateRefusesAnotherNumberOfShards`,
`TestMigratingANewDatabaseWithTwoNumbersOfShardsKeepsOne`).
Database calls of `app.Migrate` after the three passes, with five of a
kind registered:

| Registered | New database | Migrated database |
| --- | --- | --- |
| Nothing | 3 | 1 |
| 5 inline projections with a schema | 39 | 2 |
| 5 background projections with a schema | 39 | 2 |
| 5 stream views | 6 | 2 |
| 5 reactors | 4 | 2 |

On a connection that is open, the store's `Migrate` of a new database
takes 13.4 and 15.0 ms (medians of 30 databases, twice) where it took 15.9
and 17.8 ms. The schema's query alone, sent without urdr, takes 12.0 to
13.3 ms: its 30 `CREATE` statements 11.3 to 12.9 ms, the six statements
that bring an older database up to date 0.6 ms, and the commit's wait for
the write-ahead log 0.1 to 0.7 ms. What is left is PostgreSQL creating 22
tables and their indexes. A pool's first connection adds 5.6 ms to
whichever call is first. A test database copied from a template that has
the schema is created in 12.9 ms where an empty one takes 11.4 ms, and the
schema's query on it takes 1.8 ms; with it urdr's `tests`, a database
for each test, took 35.2 and 42.4 s where they took 36.0 and 45.2 s without,
within what two runs of the same code differ by, so the test databases
are created empty as before.

A fourth pass took the first build of a projection, which cost seven
database calls on a database without events: its lease, BEGIN, the read
of its version, its schema, its other statements with the read of the
shards that hold events, COMMIT, and the lease given back. A replay's and
a reset's BEGIN now travels with the read of the projection's version,
which the reset is answered from, and COMMIT with the statements kept
last (`TestABuildBeginsWithItsVersionAndCommitsWithItsLastStatements`:
eight calls to six for a build with a table to drop, ten to seven with an
event to apply). With five of a kind on a new database, `app.Migrate`
takes 34 calls where it took 39 with inline projections and 29 where it
took 39 with background projections: six and five for each
(`TestMigratingANewDatabaseBuildsAProjectionInFewCalls`). Two of those
are the lease, 0.35 to 0.5 ms for a build. A lock PostgreSQL holds for
the transaction would take no call of its own, but the statement that
waits for it takes the transaction's snapshot first: a `SERIALIZABLE`
transaction that waited for `pg_advisory_xact_lock` sees none of what the
holder committed (0 rows where a new transaction sees 1), so a build that
waited would build again on top of the other's. The lease stays.

Giving the lease back in the round trip of COMMIT was tried: the delete
of the lease's row queued after COMMIT in the batch that commits, which
PostgreSQL skips when the commit fails (it cannot be inside the
transaction, since a `SERIALIZABLE` transaction that deletes a row the
lease's renewal changed after its snapshot fails). It took a build from
six calls to five and a reset from four to three, and it put the lease
into the transaction's commit: a field, a branch and a flag there for a
fifth of a millisecond of a build. It was taken out again; the lease is
released by its holder, in a call of its own.

The reactors' seed was a batch in a `SERIALIZABLE` transaction, a
statement for each reactor, and pgx prepares a batch's statements in a
round trip before it: two round trips for a process that starts. It is
one statement for all the reactors, sent without preparing it
(`TestSeedingAReactorIsOneDatabaseCall`: three reactors, one call of one
statement). It needs no transaction around it: a statement sees the
shards' counters at one moment, a counter is the sequence of the shard's
last committed event whatever the isolation, and the rows are inserted in
one order, so two processes that seed the same reactors wait for each
other in turn and the second inserts nothing.

What the schema's query costs is what PostgreSQL takes to create its
tables. On new databases, in one loop, medians of 30 twice: 22 tables of
one `INT8` column take 2.2 and 2.6 ms, with a primary key 5.0 and 5.2 ms,
with a `TEXT` key (which adds a TOAST table and its index to each) 7.9
and 8.4 ms, with eight more indexes 8.5 and 9.1 ms, and urdr's schema
11.9 and 12.7 ms: its 22 tables and their indexes, and beyond those its
columns, their defaults and its keys of several columns. Leaving the six
statements that bring an older database up to date out of a new
database's query changes nothing that can be measured: 13.0, 13.7 and
14.0 ms for the migration against 13.2 and 14.2 ms (medians of 40), so
they are sent as before.

The query with a kind of its statements left out, each on a new schema in
one loop (medians of 30, three runs), says where the rest is: whole 11.2,
11.4 and 11.9 ms; without its eight indexes 10.6, 10.6 and 10.7 ms;
without the statements for an older database 11.0, 11.2 and 11.3 ms;
without the four that write its first rows 10.8, 10.9 and 11.2 ms; and
with its tables and indexes alone 10.5, 10.9 and 11.0 ms. The 22
`CREATE TABLE` statements are 10.6 ms of it, and everything else less
than a millisecond together.

The counts above are of statements and batches. A statement a connection
has not sent before costs a round trip more: pgx prepares it first, and a
batch prepares its new statements together in one. The EC example's
services, traced as they start (their SDK set up with `otel.Start` before
the `App` is made, so that the migration before `Serve` is traced), show
it: the read that finds the database migrated and the read of the
projections' versions were each two spans. What a process sends once as
it starts gains nothing from a prepared statement, so those two reads and
the read of the views are sent without one
(`TestMigratingAMigratedDatabaseIsACallAndOneForEachKindOfItsParts`
counts the preparations on new connections: one for each of the three
reads before, none now). The reactors' seed was a batch in a
`SERIALIZABLE` transaction, prepared in a round trip before it: its span
was 0.9 to 1.9 ms for a service that starts. It is one statement, not
prepared, as said above.
What a process records of itself when it runs (`urdr.register`, 20
entries for the orders service) was BEGIN, a batch and COMMIT, 2.0, 9.7
and 0.5 ms there; it is one batch that PostgreSQL runs as a transaction
(`TestRegisteringIsOneDatabaseCall`). The purge of old outcomes and of
finished requests is an hour after the last, and a pool keeps a
connection an hour at most by default, so each purge prepared its two
statements again; they are sent without one
(`TestPurgingIsACallEachOnAConnectionThatHasNotPurged`: two calls and
two preparations before, two calls now). A test opens connections of its
own, so none of its statements is prepared for a second use; with every
statement sent unprepared (`default_query_exec_mode=exec`) urdr's `tests`
took 51.0, 51.4, 55.6 and 56.3 s where they took 50.5, 56.7, 58.4 and
58.8 s as they are, on a machine at a load of ten to sixteen: no
difference beyond what two runs differ by, and the tests keep the mode an
application runs in. `examples/cart` and the starter set the SDK up
before the `App` is made, as the EC example does, so the migration is in
their traces: `urdr.migrate` of the cart example on a new database is 14
spans and 24.5 ms, and its `urdr.register` 3.4 ms.

The first build of a projection by `Migrate` and the rebuild of a view go
through the same replay, and
`TestAFirstBuildAndAViewsRebuildSendTheirStatementsWithTheirReads` holds
that their statements cost no database call for each event.
