# Concurrent remote subscribers

## Decision rule before the run

Hold the shared host load lock through teardown. Use one stamped App
subscriber, two Gateways, one local SSD engine and PostgreSQL. Compare
one and two workers in A B B A order on fresh storage at 1,792 AddItem/s
for 50 seconds per arm. Exclude the first ten seconds from HTTP latency.
Keep projection SQL, batch size, grants and polling intervals unchanged.

Overlapping independent grants should reduce both peak backlog and drain
time in each adjacent pair without increasing either HTTP p95 or p99 by
more than 10%. Require all durable audits, no HTTP errors and no skipped
arrivals. Reject a general improvement on any miss. Compare durable ACK
rates over the measured window too. A quiet or already caught-up reader
can merely generate extra empty polls. A shared projection row can
serialize writes. This local run cannot establish multi-host throughput.

## Research and design

- [Disaggregated State Management in Apache Flink 2.0, PVLDB 2025,
  sections 4.1–4.4](https://www.vldb.org/pvldb/vol18/p4846-mei.pdf)
  overlaps independent state accesses, bounds outstanding work and
  preserves per-key order. Here the unit of exclusion is larger, one
  subscriber, source and shard. Use one synchronous Pull, apply and Ack
  loop per worker. The Gateway owns exclusion. No client queue, advance
  reservation, or change to the wire format is needed.
- [Styx, SIGMOD 2025, sections 7.2–7.3](https://giorgoschristodoulou.github.io/styx_sigmod25.pdf)
  coordinates state recovery with transaction epochs. An external SQL
  transaction and a Gateway Ack have separate recovery boundaries here.
  Keep at-least-once delivery and commit receipts with effects. Test a
  shutdown between them and retry under a new grant.
- [SpecLog, OSDI 2025](https://www.usenix.org/conference/osdi25/presentation/bhat)
  overlaps execution with global ordering through speculation. Here
  the App consumes committed shards independently and can make external
  writes that the log cannot roll back. Keep speculative results out
  of handlers and acknowledgements.
- [DS2, OSDI 2018](https://www.usenix.org/conference/osdi18/presentation/kalavri)
  distinguishes input from processing capacity. Measure durable cursor
  movement alongside HTTP success. A caught-up consumer only gives a
  lower bound on capacity. We do not implement an autoscaler.

The [earlier two-App experiment](SUBSCRIBER.md) did not justify more
polling by default. Connected Apps still use one loop unless explicitly
configured. More loops cannot split one hot shard. After grant expiry
a slow external effect can overlap its retry. Only the current grant
can advance the cursor.

## Reproduction

From this directory with the [stamped setup](STAMPED.md), inside the
shared lock, use fresh disposable containers for each arm.

```sh
for workers in 1 2 2 1; do
  RATE=1792 FDB_SUBSCRIBER_WORKERS=$workers bash stamped.sh stamped || exit 1
done
```

The worker setting only affects the system test subscriber. The two
Gateways and the writer run unchanged. The local harness defaults to
1,280 requests/s and one worker. No AWS run is included.

## Measurement notes

Each arm starts with 65,536 events and applies 89,600 fresh cart commands.
One container shares five CPUs among the App, generator, subscriber,
Gateways, auditor and FDB. PostgreSQL has a separate 1.5 CPU limit.
Each Go process uses GOMAXPROCS=2. FDB runs a single SSD engine with
no replication. OpenTelemetry is off. This is a resource-sharing test.

Samples and audit results (`raw/workers-local.jsonl`) include each progress
sample as elapsed milliseconds, committed, acknowledged, and outstanding
event counts. ACK/s uses the difference between the first and last samples
in [10, 50) seconds divided by the actual elapsed time. HTTP/s counts
measured arrivals completed successfully within the window. A pending
request can succeed during drain. Drain time includes outstanding HTTP
requests and samples progress approximately every 200 ms. DRAIN is in
nanoseconds. The FDB status counters cover all clients. Subtract the first
sample at 10 seconds from the last at 49 seconds for reads and conflicts.
They are approximate because status refreshes asynchronously. The auditor
runs separately throughout each arm.

## Result

| Arm | Workers | HTTP/s | ACK/s | HTTP p95 ms | p99 ms | Peak unacked | Drain s | FDB reads | FDB conflicts |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| A1 | 1 | 1,789.7 | 1,558.7 | 82.6 | 197.0 | 11,636 | 3.89 | 672,340 | 2 |
| B1 | 2 | 1,791.6 | 1,781.6 | 94.9 | 175.9 | 7,439 | 0.42 | 983,330 | 67 |
| B2 | 2 | 1,789.8 | 1,785.9 | 81.7 | 278.1 | 2,619 | 0.44 | 1,091,276 | 87 |
| A2 | 1 | 1,791.5 | 1,774.9 | 43.5 | 279.6 | 3,246 | 0.84 | 757,567 | 1 |

Both pairs reduced peak backlog and drain time. ACK/s improved by 14.3%
and 0.6%. **Reject a general improvement.** HTTP p95 increased by 15.0%
and 88.0%. The serial baseline varied considerably. No request was
skipped or failed, but measured dispatch exceeded 50 ms for 110, 0, 55
and 13 requests respectively. All four arms finished with 155,136
confirmed events, matching SQL receipts, 310,272 units, identical
committed and acknowledged counts, and zero missing or invalid effects.

FDB reads rose by 46% and 44%. The default Pull issues two snapshot
reads per shard for 64 shards before granting at most one batch. More
frequent, smaller batches can increase read work. Workers can race for
the same lane, and SQL transactions share one totals row. Cluster-wide
counters cannot attribute conflicts or HTTP latency to individual calls.
A follow-up could hold workers at two and isolate the existing eight-shard
probe option (`-pull-window`) while recording batch size, empty polls and
destination lock waits. Keep one worker by default.

For a local comparison of probe width, projection cost and deferred
delivery see [Local delivery cost and saturation](LOCAL_LIMITS.md).
