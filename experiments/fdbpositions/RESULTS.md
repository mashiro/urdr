# Dense sequences and sparse positions on one local FDB process
## Decision on 2026-12-14

**Keep A. B did not qualify for an App trial.** Removing the shared counter
helped when distinct streams targeted one shard. In the longest series B
cut conflicts from 974 per 98,304 successful commands to zero there.
Every paired gain exceeded 15% and both rate ranges (A 1.91%, B 2.47%).
The latency gate failed elsewhere. These are closed-loop storage results
only. They do not establish that B intrinsically worsens latency.

| Series and raw arms | Seconds per arm | Shard B/A rate | Pairs over latency limit out of 16 |
| --- | ---: | ---: | ---: |
| 2,048 × 16 workers (`raw/pilot.jsonl`) | 0.18–4.05 | 14.09–16.87 | 7 |
| 8,192 × 2 workers (`raw/extended.jsonl`) | 4.72–10.12 | 1.93–2.05 | 6 |
| 24,576 × 2 workers (`raw/long.jsonl`) | 13.71–28.19 | 1.987–2.005 | 4 |

Counts above are per arm, shared across workers. The pilot is too short to
estimate sustained throughput. The long series breaks down as follows.
Rates are ranges of successful commands/s over four arms per layout.
Ratios are paired, with conflicts summed separately for A and B.

| Workload | A rate | B rate | B/A rate | Conflicts A / B | Failed latency checks (pair, B increase) |
| --- | ---: | ---: | ---: | ---: | --- |
| Uniform 64 | 1691–1728 | 1681–1723 | 0.988–1.011 | 0 / 0 | 1 p99 +13.3% |
| Distinct on shard 0 | 878–894 | 1750–1793 | 1.987–2.005 | 974 / 0 | None |
| Hot head | 872–904 | 873–903 | 0.994–1.014 | 961 / 574 | 2 p95 +10.5%, p99 +17.2% |
| Four siblings | 1538–1698 | 1443–1618 | 0.850–1.035 | 0 / 0 | 1 p95 +73.9%, p99 +59.5%, 2 p95 +11.8% |

Across 96 unique namespaces all 1,114,112 commands succeeded, representing
1,949,696 events. All 96 audits and deliberate replays passed. All 6,591
retries matched conflicts by count per arm. Zero unknowns, timed replays,
errors, unresolved results or detected duplicate effects. A low conflict
count can hide long waits for a small fraction of workers. The pilot's
first shard A arm had 1.76 ms p95 and 352 ms p99.

Host disk free reached a low of about 22.0 GiB in samples (23,065,420 KiB
minimum, rounded). VM available memory reached 2,266,588 KiB, cgroup
usage peaked at 1,195,757,568 bytes and full PSI avg10 reached 4.00%.
No stop threshold fired. Treat batch tails as noisy given late memory
pressure and 10–12% rate variation. Even excluding batch, uniform and hot
missed the latency gate. No matching arrivals, long soak or attribution
of individual stalls was attempted.


## Protocol

Use the [original decision rule](README.md#decision-rule-fixed-before-implementation)
from 6f6189f without changing thresholds. Each series is separate. For each
workload run AB, BA, AB, BA in that order with the same command schedule.
Compare successful commands/s and both latency quantiles within each pair.
For distinct streams on shard zero, require fewer conflicts per success and
a rate gain of at least 15% exceeding **both** within-layout rate ranges
(max/min minus one). Reject a p95 or p99 increase above 10% anywhere.
Any error, unresolved result, duplicate effect or audit mismatch disqualifies
a run. Short or noisy comparisons cannot qualify B.

The initial 2,048 commands at 16 workers finished in fractions of a second
on fast arms. The original upper bound of 8,192 with two workers gave
roughly five seconds on uniform. To observe longer continuous work, keep
two workers and triple the command bound to 24,576 for one more series.
This changes only input validation in the Go driver. Each pair still has
equal fixed counts, so faster arms take less time. Do not pool across
concurrency levels or use two workers to estimate sustained behavior at 16.
The original binary served both shorter series. Each series starts a fresh
database, keeps earlier namespaces through its last audit and includes any
initial connection cost. Dynamic scheduling, cache warming, accumulated
data, VM activity, periodic monitoring and disk traffic may affect tails.

## Comparison with the dense Gateway at 96d16f3

See [CommitDecision](../foundationdbcart/_dense/gateway.go),
[delivery](../foundationdbcart/_dense/delivery.go), [DENSE](../foundationdbcart/DENSE.md)
and the [design](../../docs/FDB_DESIGN.md).

| Dimension | Gateway | Measured append model |
| --- | --- | --- |
| Dependencies | Ordinary head, outcome and nonempty counter futures issued before waiting. Check saved result before expected version. | Same pipeline for A on every measured command. B omits the counter. Same FNV-1a routing for type cart and decimal IDs. |
| Expectations | App sends a fixed version after lookup, history and decision. Stale new decisions abort and require a fresh decision. | Both pass nil expectations and reuse the latest ordinary head on every retry. Concurrent writes still conflict. No App, history fold, RPC or decision retry cost. |
| Encoding | Domain and source registration, tuple keys, scoped tokens, protobuf records with time and event case, command name and payload digest, final response. | Random source per arm, private binary keys, fixed add digest over ordered IDs, 128 zero bytes plus four 64-bit fields per event. One outcome holds every version and position, sharing one stamp in B. No wire compatibility. |
| Atomic writes | One stream, up to 256 events, signed 63-bit positive sequences and versions. Empty or rejected decisions can save only an outcome. | One stream per command, one event or four siblings on that stream. Synthetic tests also interleave streams. No empty or rejected decisions. Same version cap, A allows uint64 sequences. A reserves a contiguous range. B stamps log keys and history/outcome values with ten commit bytes and uses big-endian ordinals 0 through 3 for siblings. |
| Durability | Default synchronous FDB transaction, 5 s timeout and 20 retries. | Both wait for default commit on single SSD. B then retrieves its stamp. OnError uses a 15 s timeout and 100 retries. No relaxed durability, restart, crash, forced 1021 or replication test. |
| Delivery | Pull checks a prefix and issues a fenced grant. ACK rechecks it. Passed verifies membership and progress. An App can deduplicate SQL effects before ACK. | No Pull, ACK, wait, SQL, receipts, subscriber load, recovery or lag measurement. The audit reads quiescent data. |

B needs an exclusive seek, tail discovery, actual wait membership, new
cursor and receipt formats, a lag definition and a migration preserving old
identities. Stamps are unavailable to precommit callbacks. A hot head still
serializes. FDB failure can stop all shards together. More processes leave
routing unchanged. Changing width requires fenced migration. No cross-cluster
stamp comparison, capacity, isolation, HA or App performance claim follows.

## Offline reproduction

Run from this directory on macOS arm64 with local Docker Desktop, cached
image urdr-fdb748:latest (b2c50fa27daf), Go 1.27.5 and the cached binding
3ce230b69616. Use fresh log names because the runner refuses overwrites.
For the exact shorter build use the imported Go sources at a53651e with
the runner from this report. The final driver accepts all three sizes.

```sh
export GOPROXY=off GOSUMDB=off GONOPROXY=none GOTOOLCHAIN=local GOTELEMETRY=off
go test -p=1 -count=1 -v ./_trial
go vet ./_trial
python3 -B -m unittest test_compare
bash local.sh build-repeat
bash local.sh repeat-pilot 2048 16
bash local.sh repeat-extended 8192 2
bash local.sh repeat-long 24576 2
python3 -B compare.py raw/repeat-*.jsonl
```

The Apple M3 host ran other services in the shared 8 GiB VM. Their load
was uncontrolled. No other test was started alongside a measured series.
The Go client (GOMAXPROCS=2) and FDB 7.4.8 server shared a 2 CPU,
1,536 MiB container on loopback with network none. The database used
the disposable container filesystem and single SSD configuration. No
published ports, pulls, external services or dependency downloads. The
runner removes its container and anonymous volumes on exit. Remove only
the generated private .local directory after use in a clean checkout.
The full mise check can install dependencies and start additional
services, so it was excluded from this offline experiment.

Raw logs (`raw/`) retain one JSON object per arm, startup stderr and resource
samples. Each monitor starts with host free KiB and host memory free percent.
Each subsequent block records UTC, those two values, VM MemAvailable KiB,
VM full memory PSI avg10, container filesystem available KiB and cgroup
memory.current bytes. Sample approximately every three seconds. Stop below
13 GiB disk (1 GiB margin above the required floor), 15% host memory or
1 GiB VM available, or at full avg10 of 5% or higher.

Timing includes drain and retries. Quantiles are nearest rank over successful
commands. Conflicts count 1020 without key attribution. Unknown counts
1021. Replays count timed saved replies. Outside timing the driver retries
the first ID and requires the original positions. It scans each namespace
in 256-row pages and matches all outcomes, history, log payloads, heads and
dense counters against replies. Sorted log keys must preserve per-stream
versions, dense positions must start at one without holes, and sparse
ordinals must match command order with a common stamp from the outcome.
Duplicate positions, missing or extra rows fail. Shared codecs limit
independence. No client completion order or arithmetic gap test for stamps.
