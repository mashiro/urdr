# Storage width with application telemetry

> Historical record. For offline replay, use the recorded revision or
> `34d20af` for retired scripts. For new runs see [Fleet and SSM](../../tools/fleet/CAPACITY_FLEET.md).



The ascent measures the complete urdr deployment at a fixed placement.
The earlier Go generator and rank-0 application results are historical.
See [the seven-host record](raw/seven/README.md) for the interrupted run.
The [completed ascent](raw/ascent/README.md) used the older three-host layout.

| Rank | Roles |
|---|---|
| 0–2 | FDB transaction, log, coordinator, Storage |
| 3–4 | One Gateway each on its private IP, port 8401 |
| 5 | Writer App, proxy, subscriber, PostgreSQL, audit driver |
| 6 | k6, otelop |

Every rank runs a host Collector and sampler. Both Gateways must open
the same configured FDB and answer /readyz before the proxy starts.
The proxy uses the existing comma-separated SYSTEM_PEERS RPC rotation.
Inspect gateway-3 and gateway-4 spans, CPU and traffic throughout.
A failed transport can quarantine a peer for the rest of the run.

The driver sends the rate and base index to the rank-6 generator over one
private connection per stage. It accepts receipts only from that peer. SQL
stays behind a local socket. The k6 scenario calls the real AddItem HTTP
handler and uses the same permutation of 24-bit cart IDs, unique across the
seed and all stages in each database. Each request adds two units. The 2,048
lanes have deterministic slots. A busy lane misses its slot even if another
lane is idle. Times have millisecond precision. These scheduling and placement
changes preclude a direct comparison with earlier Go runs.

Seed 65,536 carts once. Use the same DB for 512, 640, 768, 896,
1,024 and 1,280/s in that order. Each stage keeps 10 s warm-up and
40 s scored. Count busy and late slots separately from failures and
uncertain responses. A failed performance window remains visible.
Stop if outstanding work cannot settle safely. The final audit checks
FDB, SQL, and ACKs over the complete set of outcomes. Unknown responses
that persisted remain errors. Apply the [precommitted criteria](raw/ascent/PRECOMMIT.md).
Missing proof or movement disqualifies the corresponding claim.

## Collection and recovery

The workdir follows load-spot at bd92aee and the subsequent daemon
change at 0c2ea22, with combined tool pins and the original capture format. There is no runtime reference to another checkout.
Host Collectors send host metrics. The Go services and k6 export directly
to rank 6. The App and Gateway use parent-based 1% trace sampling.
Service names, instance IDs, phase and k6 rate tags separate the streams.
Each sampler flushes one-second cumulative process CPU and RSS rows
to a local file for capture. Run the following locally after
retrieval, using the output directory as RUN.

```sh
python3 -B capacity_report.py "$RUN" --intervals
duckdb -readonly -no-agent -init /dev/null "$RUN/otelop-0/otelop.duckdb" <<'SQL'
SET enable_external_access=false;
SELECT service_name,count(*) FROM spans JOIN resources USING(resource_hash) GROUP BY ALL;
SELECT r.service_name,r.attributes->>'service.instance.id' AS instance,
       count(distinct metric_name),count(*)
FROM metric_points p JOIN metric_series s USING(series_key)
JOIN resources r ON s.resource_hash=r.resource_hash GROUP BY ALL;
SQL
```

The receiver ordinal is zero regardless of physical rank. Recovery uses
the public CLI to request drain on every node, then stops the receiver,
checks for a closed database without a WAL and restores the authenticated
frames. Keep the private result directory local. Its DB contains real spans.
The CLI tries the same procedure after a controlled interruption. A lost
machine, abrupt termination, lost files or a transfer beyond the reserve
can leave only partial evidence. No synthetic DB is substituted.

For each 10–50 s window check sample count, covered seconds, CPU cores,
peak RSS, host busy time, pressure, steal, network, disk and FDB counters.
Missing samples, k6 skips, Collector loss, CPU saturation on rank 5 or
k6/otelop contention on rank 6 prevent a storage-only attribution. Process
RSS can include shared pages. A zero tick delta over a short interval is
inconclusive. The intervals command does not qualify a run.

## Local evidence before the daemon change

The normal (`raw/capacity-otel/normal.json`) and
interrupted (`raw/capacity-otel/interrupt.json`) records contain hashes,
read-only queries summarized by service, the durable counts and raw process
samples as elapsed seconds, cumulative ticks and RSS bytes. Each case sent
one AddItem with real k6 2.4.0 and the actual handler, FDB 7.4.8 double SSD,
three log roles and PostgreSQL 19. Both gave one committed and acknowledged
receipt, two units and zero pending. SIGINT followed the response during a
short idle period. No mid-write or physical-node failure was tested.

| Observation | Normal | Interrupted |
|---|---:|---:|
| Writer / Gateway / proxy / subscriber spans | 5 / 197 / 197 / 202 | 5 / 163 / 163 / 168 |
| Distinct k6 metrics | 16 | 14 |
| Host metric names per Collector | 20 | 20 |
| Points per Collector | 3,602 | 3,320 |
| Live Linux samples recovered | 8 | 7 |
| Kernel busy percentage over smoke | 13.11 | 14.27 |
| Restored bytes, identical to original | 3,944,448 | 3,944,448 |

Interrupted k6 omitted iterations and iteration duration. The one-request
fixture used 100% sampling and a short wrapper around the scenario, three
logical FDB pairs and three host collectors on **one** isolated Linux
kernel. A cached 0.140.1 Collector needed the older component aliases and
static resource attributes. The fixture forwarded OTLP via separate local
stdio streams to macOS otelop 3.1.0. The first single-stream trial lacked
metrics and was excluded. macOS otelop was sampled separately with ps.
Startup export retries occurred. The two recovered files were byte-checked
through the same snapshot code with a fake CLI. This is neither a test of
the actual SkyPilot transport nor a sustained load, high-rate overhead,
three independent kernels or complete BAAB evidence.
