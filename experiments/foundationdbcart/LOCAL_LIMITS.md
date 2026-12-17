# Local delivery cost and saturation

## Plan before measurement

Start from [the two-worker comparison](WORKERS.md). Use the same local
single SSD engine, isolated containers, shared host lock, seeded workload,
40 s settle, 10 s warmup and 40 s measured at 1,792 fresh AddItem/s.
Use two workers and compare the four combinations in forward and reverse
order. F probes all shards, W probes eight then falls back to the rest.
R projects individual SQL rows, S projects a set in one transaction.
Run FR WR WS FS FS WS WR FR. Count FDB reads, conflicts, ACK/s, backlog,
drain, HTTP throughput and tails, SQL time per event and batch size.
Predict at least 25% fewer FDB reads for W and 30% lower cumulative SQL
worker time per event for S in each matched comparison. These are cost
tests. For an end-to-end win require no worse peak backlog and drain and
at most 10% worse HTTP p95 and p99 in both orders against FR. Reject
any failed, skipped or incorrectly projected event. Report slow dispatch.
Use a separate higher offer to test the remaining limit and distinguish
shared-host interference from consumer saturation. Keep defaults unchanged.

## Isolation plan before high load

At 2,304/s on fresh databases compare WS with live delivery to WS with
delivery started only once every HTTP request has returned. Reverse the
order. Audit the whole delayed run after catch-up. Compare scheduled HTTP
latencies, in-window rate, FDB run-loop occupancy, CPU quota throttling,
TCP active opens and process CPU. Delayed delivery has zero live ACK/s by
design. Its new events divided by post-offer drain time give a conservative
standalone replay rate including startup and pending HTTP. If the writer
still stalls without delivery, examine CPU and connection churn before
adding workers. If churn is large (at least 0.1 opens per request), test
more idle HTTP connections to each Gateway. Do not use late dispatch to
infer a precise saturation rate. Stop increasing load at errors, material
dispatch lag or CPU saturation and verify a lower operating point.

## Running locally

Use the [stamped prerequisites](STAMPED.md) inside the same host lock.
The script builds offline and uses disposable, network-isolated
containers. Use a new log for every arm. The S treatment uses pgx.Batch
to send one insert per receipt together, verifies duplicates after the
batch completes, then adds only fresh units to the projection total in
one update. All statements use one durable transaction. R sends each
insert and each fresh update separately. The SQL test covers fresh,
mixed, all-duplicate, mismatched and repeated in-batch receipts.

```bash
set -eu
bash stamped.sh sql-test
export FDB_SUBSCRIBER_WORKERS=2
for arm in FR1 WR1 WS1 FS1 FS2 WS2 WR2 FR2; do
  window=0
  sql=0
  if [[ $arm == W* ]]; then window=1; fi
  if [[ $arm == ?S* ]]; then sql=1; fi
  RATE=1792 FDB_PULL_WINDOW=$window FDB_SQL_SET=$sql \
    bash stamped.sh stamped >"$arm.log" 2>&1
done
export FDB_PULL_WINDOW=1 FDB_SQL_SET=1 FDB_SAMPLE=1
for arm in L D; do
  defer=0
  if [[ $arm == D* ]]; then defer=1; fi
  RATE=1280 FDB_DEFER=$defer bash stamped.sh stamped >"$arm.log" 2>&1
done
```

Use the [same HTTP and ACK windows](WORKERS.md#measurement-notes).
PROJECTION gives callback count, event count and cumulative SQL
callback nanoseconds across workers from first delivery through drain.
This includes transaction setup, encoding and lock waits. Divide time
by events for worker cost. Concurrent durations can overlap. The fixed
offer uses the local Go generator. Latencies measure scheduled arrival
to HTTP completion, including dispatch delays. FDB status counters
span 10 to 49 seconds and include the independent audit.

## Revised control after pressure

The last 1,792/s baseline was followed by a shared VM full memory PSI
avg10 reading of 10.60%. Cancel the high screen before its first offer.
Do not retry the high screen or replace FR2. For a distinct lower-cost
control use 1,280/s with WS, live and deferred, only after the existing
rotation.watch admission check. Sample memory pressure throughout and
abort on full avg10 at or above 5%. Keep every audited result separate.

## Factorial results

Raw samples (`raw/limits-local.jsonl`) include the same windows as the
worker experiment plus PROJECTION. HTTP p95 and p99 are milliseconds.
SQL is cumulative worker microseconds per new event. Batch is events
per callback. Reads are FDB operations across all clients.

| Run | HTTP/s | ACK/s | p95 | p99 | Peak unacked | Drain s | SQL | Batch | Reads | Conflicts | Dispatch >50 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| FR1 | 1791.8 | 1791.3 | 34.2 | 64.5 | 1545 | 0.41 | 199.3 | 8.8 | 1443328 | 151 | 12 |
| WR1 | 1791.9 | 1791.4 | 33.5 | 61.7 | 1017 | 0.41 | 209.6 | 7.2 | 592738 | 184 | 0 |
| WS1 | 1791.9 | 1789.3 | 48.9 | 89.4 | 1073 | 0.21 | 124.0 | 6.2 | 622043 | 221 | 0 |
| FS1 | 1791.8 | 1768.5 | 65.8 | 116.1 | 1978 | 0.21 | 110.7 | 8.5 | 1506281 | 238 | 0 |
| FS2 | 1791.4 | 1779.6 | 163.8 | 230.0 | 7159 | 0.22 | 101.8 | 12.5 | 1016168 | 86 | 0 |
| WS2 | 1791.4 | 1792.2 | 168.7 | 352.8 | 5129 | 0.22 | 117.4 | 8.9 | 550836 | 202 | 42 |
| WR2 | 1789.5 | 1799.0 | 72.2 | 125.0 | 2220 | 0.65 | 223.8 | 10.8 | 519305 | 87 | 0 |
| FR2 | 1758.9 | 807.4 | 1700.7 | 2080.0 | 37031 | 17.52 | 251.3 | 16.1 | 726529 | 37 | 463 |

FR2 is retained for diagnosis only. Its post-run full memory pressure
exceeded the threshold. Editing the launcher while its previous shell
was finishing also caused a parse error after its database audit and
PROJECTION output. The containers were removed. Earlier runs lack
continuous VM pressure samples, so these comparisons are descriptive.

W cut FDB reads by 59%, 59% and 46% in the three comparisons excluding FR2.
S cut SQL worker time per event by 41%, 44% and 48%. Both meet the
cost targets in those pairs. The missing fourth valid pair prevents
qualification. WS1 increased HTTP p95 by 43% over FR1. Even with the
same SQL treatment the repeated p95s varied from 49 to 169 ms for WS.
Reject a general latency win. The last four 10-second bins of FR2 had
mean unacked counts 677, 3,702, 15,647 and 30,210. No fresh default
or saturation claim follows from that run.

All eight arms audited 155,136 receipts and 310,272 units each with
no missing or invalid events. No HTTP failures or skips occurred.
The table counts slow dispatch only during measurement. WR2 also
had 31 late starts in warmup. Each rate uses its own window, so ACK/s
can exceed arrivals temporarily while consuming a backlog.

## Writer connection hypothesis

The live control recorded 0.35 TCP active opens per request on the
private network namespace. Test a private HTTP transport per writer
Gateway with up to 64 idle connections. Keep the subscriber and offer
client unchanged. Compare live default, pooled, pooled, default at
1,280/s. Require at least 80% fewer opens/request, equal audit and no
misses. For a latency win also require a lower p95 and no more than
10% worse p99 in both pairs. No escalation to higher load.

## Lower control observations

The admission monitor required 233 seconds to observe a full quiet
minute. Run L processed deliveries while writing. Run D delayed the
subscriber until all HTTP responses had returned. Each run had 64,000
new commands plus the 65,536 seed and passed the final audit without
errors or late dispatch in the measured window.

| Run | HTTP/s | p95 / p99 ms | Live ACK/s | Drain s | Events/batch | SQL µs/event | CPU cores | Opens/request |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| L | 1279.9 | 27.9 / 61.6 | 1277.7 | 0.41 | 4.24 | 169 | 1.96 | 0.35 |
| D | 1278.7 | 23.4 / 53.9 | 0 | 7.31 | 31.48 | 40 | 1.48 | 0.29 |

After writes stopped, D drained about 8,750 events/s including startup.
Fuller batches amortized the grant, receipt and ACK work. This does not
establish sustainable simultaneous write and delivery capacity. Keeping
the subscriber off throughout the offer necessarily delays visibility.
Do not use delayed delivery in a latency-sensitive projection.

CPU and active opens use the first and last five-second samples inside
the measured window. Each CPU row gives relative milliseconds, private
network namespace active opens and retransmitted segments, cgroup CPU
microseconds, periods and throttled periods, then process CPU ticks
(100 Hz) for FDB, both Gateways, writer and, when live, subscriber.
The PostgreSQL container shares the network namespace and has its own
CPU quota. Neither L nor D hit the load container quota in the window.
L consumed 0.58 FDB cores, 0.79 across Gateways, 0.31 writer and 0.10
subscriber. D consumed 0.49 FDB, 0.56 Gateway and 0.27 writer cores.
The remaining CPU includes the audit and generator. Memory samples
record VM available KiB and full PSI avg10 percent.

## Writer pool outcome and limits

The second admission window timed out after ten minutes without a
continuous quiet minute. No pooled FDB arm started. The experiment
keeps the opt-in `FDB_WRITER_POOL=1` for future matched trials.
Do not attribute measured TCP opens to a single component based only
on namespace counters.

In a separate loopback HTTP/1 test with no database access, a barrier
holds 16 concurrent requests open per wave, eight waves total. The
server counted 114 connections with the default transport and 16
with the private transport in each of three runs under the Go race
detector. This demonstrates reuse under bursts. Its impact on actual
command latency remains unmeasured. To reproduce after the SQL test
builds the system binary, use the cached image under the shared lock.

```bash
docker run --rm --network none --pull=never --memory=512m --cpus=1 \
  -v "$PWD/.local/dense:/out:ro" urdr-fdb748 /out/systemtest \
  -test.run '^TestWriterPool$' -test.count=3 -test.v
```

The above command reuses a normal build. For the race detector, add
`-race` to the system test compilation. Before a new load screen run
`python3 -B -c 'import rotation; rotation.watch()'` inside the shared
lock and stop on nonzero exit. During a load the launcher now samples
the VM every three seconds and stops the disposable arm below 1 GiB
available or at 5% full memory PSI avg10. Shorter spikes can be missed.
No other services were stopped to make room. All performance options
remain local to the experiment. These measurements do not model
cross-host latency, SSD quotas, replication or the AWS throughput limit.

See [Append and grant interference](CONTENTION.md) for the follow-up
with serialized grant requests and a controlled writer pool.
