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

```sh
LOAD_ADDR=127.0.0.1:28080 OTEL_SDK_DISABLED=false \
  OTEL_TRACES_SAMPLER=parentbased_traceidratio OTEL_TRACES_SAMPLER_ARG=0.05 \
  OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318 OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf \
  mise run load -e COMMAND_IDS=1 -e VUS=1,8,32 -e DURATION=20s
```

`COMMAND_IDS=1` makes k6 send a command id with `CreateCart` and `AddItem`.
Each run starts on an empty database. Traces are sampled at 5%: at full rate
otelop's write queue overflowed and its ingestion disturbed the next run. Two
before/after pairs with the final code; no request failed in any run.

`AddItem` as k6 saw it:

| VUs | Run | req/s before | req/s after | p50 before | p50 after | p95 before | p95 after |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 8 | pair 1 | 544 | 622 | 4.17 ms | 2.56 ms | 9.95 ms | 7.47 ms |
| 8 | pair 2 | 520 | 600 | 4.31 ms | 2.56 ms | 10.51 ms | 7.81 ms |
| 32 | pair 1 | 585 | 847 | 13.08 ms | 6.83 ms | 40.35 ms | 21.52 ms |
| 32 | pair 2 | 745 | 826 | 9.90 ms | 6.77 ms | 32.57 ms | 22.86 ms |

Each virtual user also reads the cart and waits for the background view after
every command, so throughput is bounded by more than the command. `GetCart`,
which the change does not touch, is the control: its p50 at 8 VUs stayed at
0.63 to 0.67 ms in all four runs. At 32 VUs the first "before" run was slower
overall (GetCart p50 1.55 ms against 1.18 to 1.21 ms in the other three), so
pair 2 is the fairer 32-VU comparison.

otelop spans of the same runs (all VU levels together, sampled):

| Run | `AddItem` commands | Database calls per command | Command span p50 | Command span p95 | ROLLBACK per command |
| --- | --- | --- | --- | --- | --- |
| before, pair 1 | 1362 | 7.43 | 5.53 ms | 27.04 ms | 0.08 |
| after, pair 1 | 1724 | 4.32 | 4.07 ms | 17.99 ms | 0.10 |
| before, pair 2 | 1517 | 7.54 | 6.08 ms | 24.12 ms | 0.10 |
| after, pair 2 | 1622 | 4.30 | 3.88 ms | 17.91 ms | 0.10 |

A database call is a child span of `urdr.command` other than `pool.acquire`: a
statement, a batch, BEGIN, COMMIT or ROLLBACK. The remaining calls are the
outcome lookup before the command, BEGIN, the batch and COMMIT, plus retried
transactions. The rate of rolled-back transactions did not change.

## EC example under its simulator

The EC example (`urdr-example-ec`, eleven services with a database each and a
gateway) ran `mise run simulate --customers 10 --duration 1m` on fresh
databases, with traces sampled at 20%. The simulator's customers act at
random, so the mix of calls differs between runs. Three before/after pairs,
the third with the final code; no run reported a problem and otelop dropped
nothing. With 30 customers the machine was saturated and otelop dropped
batches; those runs are not used.

Simulator latency (p50), commands first, then two reads as controls:

| Call | before 1 | after 1 | before 2 | after 2 | before 3 | after 3 |
| --- | --- | --- | --- | --- | --- | --- |
| AddToCart | 88 ms | 72 ms | 102 ms | 67 ms | 72 ms | 66 ms |
| Checkout | 150 ms | 124 ms | 170 ms | 104 ms | 129 ms | 109 ms |
| PayOrder | 68 ms | 40 ms | 64 ms | 34 ms | 49 ms | 41 ms |
| ShipOrder | 63 ms | 39 ms | 55 ms | 36 ms | 46 ms | 35 ms |
| GetOrder | 11 ms | 13 ms | 12 ms | 11 ms | 10 ms | 12 ms |
| GetProduct | 17 ms | 21 ms | 19 ms | 19 ms | 15 ms | 19 ms |

otelop spans of every `urdr.command` in the eleven services:

| Run | Commands | Database calls per command | Database time per command |
| --- | --- | --- | --- |
| before 1 | 1637 | 10.99 | 62.8 ms |
| after 1 | 1890 | 5.82 | 43.3 ms |
| before 2 | 1676 | 10.31 | 61.7 ms |
| after 2 | 1903 | 5.73 | 41.3 ms |
| before 3 | 1571 | 10.19 | 48.4 ms |
| after 3 | 1941 | 5.85 | 40.8 ms |

Most EC commands carry a command id and write a raw SQL inline projection, so
none of them could use the earlier one-statement path. A database call cost
several milliseconds in these runs because twelve processes and eleven
database containers shared the machine; the saved calls are worth
correspondingly more there than on an idle database.

## Go benchmarks

```sh
mise run bench -bench 'Execute/postgres/(new-stream|existing-stream|no-op|stream-view|parallel|one-stream-parallel)$' -count=3 -benchtime=2s
```

Median of three, two alternating before/after rounds, no telemetry:

| Case | before | after |
| --- | --- | --- |
| `new-stream` (command id, SQL projection) | 1.61 / 1.56 ms | 1.05 / 1.04 ms |
| `existing-stream` (command id, SQL projection) | 1.53 / 1.47 ms | 0.88 / 0.90 ms |
| `no-op` (command id, no event) | 1.12 / 1.09 ms | 0.87 / 0.85 ms |
| `stream-view` (command id, StreamView) | 1.35 / 1.32 ms | 0.89 / 0.90 ms |
| `parallel` (new streams, GOMAXPROCS goroutines) | 0.63 / 0.61 ms | 0.41 / 0.46 ms |
| `one-stream-parallel` (one stream, no command id) | 1.68 / 1.66 ms | 1.53 / 1.56 ms |

`one-stream-parallel` is the case the load tests do not cover: commands racing
on one stream. A first version of the change sent the event statement
unconditionally and this case rose to 5.6 ms, because stale commands queued for
the shard counter before being refused. The validation statement now gates the
event statement through a transaction-local setting, and
`TestStaleAppendWaitsForNoLock` holds a shard counter locked to check that a
stale command is refused without waiting. The share of commands that gave up
after the engine's retries was 0.37 before and 0.32 after.
