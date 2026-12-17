# Local delivery timing at 8,192 fresh carts per second

Use the [repeated direct writer](TAILS.md) workload with the same
first-write proposal, whole-key filter, staged probes, 256-row Exact
audits and single in-flight Pull. Each run uses three stages on one
fresh database, two gateways and two subscriber workers. Keep the
original HTTP, ACK, backlog, renewal and final reconciliation checks.
A lower SQL duration alone cannot establish a capacity gain.

The earlier runs only recorded the total time spent in the projection.
With FDB_SAMPLE=1 the subscriber emits DELIVERY once per second.
The first field is Unix time in milliseconds. Four arrays follow in
this order.

1. Time waiting for the local Pull slot.
2. Pull transport time after acquiring the slot, through response headers.
3. SQL callback duration, including serialization and commit.
4. ACK transport time through response headers.

Each array holds completions, total microseconds and maximum microseconds.
Include completed calls even if they failed, and group by completion,
not arrival. These are different populations. Durations can overlap
across workers. The transport omits decoding, handler dispatch and
response body consumption. The timestamps of sample ticks need not
coincide with the load boundaries. Check final receipts and errors
separately. Compare sums divided by completion counts within each stage.

Measurement data (`raw/delivery-local.jsonl`) uses the fields from TAILS.md.
Each stage adds four ten-second timing groups starting at seconds 10,
20, 30 and 40. Each group contains the same four arrays as DELIVERY.
Select ticks within each half-open interval. Where collected, pressure
holds percentages of time with some and all tasks stalled for CPU,
then some and all for I/O within the FDB container, followed by the
VM's some and all I/O and some CPU. These come from deltas of the
Linux pressure totals between the first and last samples in each group.
PostgreSQL runs in a separate container. An I/O stall is not a device
utilization measurement.

## Gateway selection

The phaseA, stickyA, stickyB, phaseB runs used the same SQL batches.
The temporary sticky variant sent Pull preferentially to the first
gateway and ACK to the second. A transport error still affected only
future calls and the other gateway could take over. The goal was to
retain one shard scan cursor for successive grants. The original peer
client rotates requests across gateways. Both variants missed the
third-stage ACK threshold twice. Keep rotation.

## SQL projection

The existing projectSet pipelines INSERT statements and handles receipt
conflicts within a transaction. A fresh grant still requires a BEGIN,
the receipt batch, the totals update and a COMMIT. FDB_STATEMENT=1 uses
one SQL statement for the common case. It inserts all receipts with
unnest and a data-modifying CTE and updates the same projection total
once. A unique violation aborts the statement. Retry that batch through
projectSet to compare duplicate payloads, positions and stream versions
and add only previously unseen units. Other errors propagate. An
ambiguous commit still requires redelivery. The SQL transaction does
not include the FDB ACK.

TestSQLSet on a disposable PostgreSQL 19 instance checks fresh and
empty grants, conflicting payloads, concurrent delivery of the same
event, a duplicate within a grant, an alternate position for an
existing stream version, rollback and final totals. The setup checks
fsync and synchronous_commit. Every load run keeps both unique indexes
and the original final SQL and FDB audit.

From this directory use the offline image and host lock from STORAGE.md.

```sh
../../bin/fleet-lock bash stamped.sh sql-test
../../bin/fleet-lock bash first-write.sh
export RATE=8192,8192,8192 FDB_SAMPLE=1 FDB_BOUNDED_OFFER=1
export FDB_RANGE_AUDIT=1 FDB_WHOLE_KEY=1 FDB_HEAD_PROBE=1
export FDB_EXACT_AUDIT=1 FDB_STAGED=1
../../bin/fleet-lock bash stamped.sh direct-built
FDB_STATEMENT=1 ../../bin/fleet-lock bash stamped.sh direct-built
FDB_SPLIT=1 ../../bin/fleet-lock bash stamped.sh direct-built
FDB_SPLIT=1 FDB_STATEMENT=1 ../../bin/fleet-lock bash stamped.sh direct-built
```

## Measurements

The first six runs used one FDB process, first testing gateway selection
in both orders and then the single-statement projection twice. The next
four kept the same five-CPU, 5 GiB container and split storage and
transaction roles in one cluster. For those four, run the original
projection first and last and the single-statement projection twice in
between. Verify process roles in all nine status samples per run. These
are single-host trials. Both processes share the same failure domain.

Total SQL time is the sum of callback durations across workers for
all stages, including warmup and drain. It can include overlapping time.
Wait, Pull, SQL and ACK columns are per-call means for the third scored
stage in milliseconds. HTTP p99 is also for stage three. The minimum ACK
rate, peak pending and growth flag cover all three scored stages.

| Run | SQL total s | Wait ms | Pull ms | SQL ms | ACK ms | HTTP p99 ms | Min ACK/s | Peak pending | Growth |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---|
| phaseA | 48.5 | 0.84 | 5.3 | 1.99 | 3.56 | 613.86 | 8022.92 | 7347 | true |
| stickyA | 47.4 | 2.41 | 10.66 | 3.8 | 5.98 | 229.92 | 7991.18 | 8543 | true |
| stickyB | 48.2 | 2.32 | 10.32 | 3.74 | 5.83 | 681.57 | 7926.23 | 7964 | true |
| phaseB | 47.4 | 2.92 | 12.38 | 4.41 | 6.56 | 216.22 | 8052.78 | 7907 | true |
| sqlA | 32.9 | 1.11 | 5.64 | 1.33 | 3.65 | 90.68 | 8105.47 | 4970 | true |
| sqlB | 31.6 | 3.31 | 11.94 | 2.82 | 6.61 | 332.76 | 8128.37 | 6882 | false |
| splitPhaseA | 53.3 | 1.88 | 9.23 | 4.15 | 5.3 | 154.71 | 8139.59 | 6081 | false |
| splitSqlA | 42.5 | 1.36 | 7.07 | 2.45 | 4.27 | 98.44 | 8148.17 | 5395 | false |
| splitSqlB | 36.5 | 1.65 | 7.58 | 2.18 | 4.45 | 113.7 | 8149.33 | 4746 | false |
| splitPhaseB | 52 | 1.31 | 6.8 | 3.31 | 4.39 | 121.49 | 6681.94 | 60535 | true |

All ten trials reconciled 1,294,336 confirmed events, 2,588,672 units
and final ACKs with no lost, invalid or unconfirmed writes. Four passed
the load and renewal checks (sqlB, splitPhaseA, splitSqlA and splitSqlB).
SQL time fell from 47–49 to 32–33 worker-seconds on a single FDB
process, but sqlA still missed the ACK target. At times all four
durations rose together. In the last ten seconds of stickyB the average
Pull took 25.16 ms, SQL 8.95 ms and ACK 10.85 ms. Within the shared
FDB container some task waited for I/O for 1.51% of that sample and
some task waited for CPU for 9.89%. This does not isolate device latency
or include PostgreSQL's own cgroup.

With separate processes, the two single-statement trials both passed
with third-stage p95 of 72.65 and 88.65 ms. Their final drains took
445 and 294 ms. Both stages of work matter. A less expensive projection
leaves the FDB transactions for granting and acknowledging delivery in
place. The third-stage average Pull still took 7–8 ms.

The repeated control splitPhaseB had 598 slow dispatches in its first
two scored intervals. The live audit completed around 09:18:53 UTC
after 6.22 s. Its validity expired around 09:20:17. The next scan
took 71.98 s and finished around 09:20:35, leaving about 18 s
without a current audit. The 60,535 pending events and 70 redelivered
receipts in that run coincide with the interruption. Deduplication kept
the SQL state correct. The audit cannot be assumed to finish on time
under load. The two split SQL trials had lower bounds of 65.9 and
66.5 s from a scan start to the next renewal at their worst, below the
unchanged 90-second validity interval.

## Confirmation without the sampler

Use the final build and keep the status, progress and reconciliation
checks. Disable both the subscriber timing and container CPU sampler.

```sh
FDB_SAMPLE=0 FDB_SPLIT=1 FDB_STATEMENT=1 ../../bin/fleet-lock bash stamped.sh direct-built
```

The held-out splitQuiet run had no DELIVERY or CPU samples. Its
unavailable CPU fields are null. The two instrumented splitSql trials
passed, but this confirmation failed. Do not infer that enabling the
sampler improves performance. These runs also differ in timing and
were collected in different orders.

| Stage | HTTP/s | ACK/s | p95 ms | p99 ms | Rising backlog | Drain ms |
|---|---:|---:|---:|---:|---|---:|
| 1 | 8182.65 | 8178.09 | 29.49 | 41.23 | no | 226 |
| 2 | 8190.38 | 8165.48 | 39.01 | 54.68 | yes | 234 |
| 3 | 8190.38 | 8107.28 | 58.56 | 166.84 | no | 216 |

The last three ten-second backlog means in stage two rose from
1,083.5 to 1,207.0 and 1,477.9. The third-stage ACK rate missed
8,110.08/s by 2.80/s. All events were confirmed and acknowledged,
and the SQL audit matched 1,294,336 receipts and 2,588,672 units with
no duplicate, missing or invalid events. The longest completed audit
took 19.60 s. The residual backlog trend and tail remain unresolved
even without a long audit interruption. The SQL optimization is opt-in
and applies only to this local projection. No Fleet or public API
defaults changed.

See [bounded shard reads](SHARD_AUDIT.md) for the follow-up on audit renewal.
