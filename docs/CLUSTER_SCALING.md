# Scaling the independent cart server

**Four members sustained 450/s twice.** At 0.5 CPU and 384 MiB per
member, the highest rates passing twice were 300, 300 and 450/s
(1.00×, 1.00×, 1.50×). With two CPUs and 1,536 MiB divided evenly,
they were 400, 300 and 450/s (1.00×, 0.75×, 1.125×). These are ratios
of observed lower bounds. The rate grid, host variability and sensitivity
to dispatch delay make a precise scaling factor or a ranking unsafe.
There was no consistent latency advantage to splitting at 300/s.

## Results

Each row spans two 60 s windows. Times are milliseconds. The
[44 individual windows](CLUSTER_SCALING.csv) include overloads and
the generator control. CPU is per event database.

| Members × CPU | Offered/s | Success/s | HTTP p50 | p95 | p99 | Delivery p95 |
|---|---:|---:|---:|---:|---:|---:|
| 1 × 0.5 | 300 | 299.92–299.93 | 1.47–1.52 | 3.53–3.55 | 56.5–65.4 | 33.6 |
| 2 × 0.5 | 300 | 299.94–299.95 | 1.56–1.70 | 3.85–4.11 | 6.9–10.7 | 33.6–34.0 |
| 4 × 0.5 | 300 | 299.93–299.94 | 1.69–2.08 | 4.14–6.81 | 7.6–16.8 | 34.2–37.1 |
| 1 × 2 | 300 | 299.92–299.93 | 1.45–1.53 | 3.23–3.93 | 6.5–7.7 | 32.4–32.7 |
| 2 × 1 | 300 | 299.92–299.93 | 1.57–1.66 | 3.75–3.79 | 6.2–7.3 | 33.4–33.7 |
| 1 × 2 | 400 | 399.87–399.93 | 1.72–3.06 | 5.67–11.67 | 54.1–73.9 | 38.0–75.6 |
| 4 × 0.5 | 450 | 449.83–449.84 | 2.86–3.99 | 10.38–20.60 | 51.7–67.9 | 67.0–214.9 |

Short probes at 300–1,400/s guided the search. For example, 2 × 1
passed 1,400/s for 12 s but missed 1,200/s over 60 s twice (795–797
successes/s, dispatch p99 over 30 s). The table below lists **all**
longer rate pairs by number of passes. Rates between points remain open.

| Members × CPU | Two passes | One pass | Neither |
|---|---|---|---|
| 1 × 0.5 | 300 | | 400 |
| 2 × 0.5 | 300 | 350, 450 | 400, 600 |
| 4 × 0.5 | 300, 450 | | 650, 1,000 |
| 1 × 2 | 300, 400 | 450, 650 | 1,000 |
| 2 × 1 | 300 | 400, 450, 650 | 1,200 |

At 2 × 1 and 400/s, trial 38 missed only the 10 ms dispatch cutoff
(10.027 ms). With a threshold of 11 ms that pair would pass. At 2 × 0.5
and 400/s, trial 28 had HTTP p95 of 23 ms but dispatch p99 of 173 ms.
Counting only completed HTTP calls would conceal queueing.

### Delivery and correctness

All 1,440,000 measured POSTs eventually succeeded, including the two
control windows. Zero HTTP errors, 230 extra lookups (38 in the main
series and 192 in the control), zero excess commit requests. Every window
matched its receipts and durable outcomes including 1,024 additional
warm-up commands. At 450/s on four members both runs wrote 6,674 /
6,746 / 6,728 / 6,852 events. Upstream commit splits were 13,375 /
13,625 and 13,567 / 13,433. Every member received writes and both
servers handled commits in all trials.

Trial 22 (four members, 650/s) grew from 652 pending events at 15 s
to 4,756 at 30 s and 8,744 at 45 s before falling to 528 at 60 s.
Delivery p95 reached 22.95 s. The repeat peaked at 230 sampled pending
events with p95 of 1.19 s. Acknowledged lag reached zero within 3.44 s
of the last completion in every run. In overload the generator continued
submitting queued jobs past 60 s, so this drain excludes that overrun.

### What limited the test

- At 300/s, moving from one half-CPU member to four increased aggregate
  member CPU from 0.20–0.21 to 0.38–0.48 cores and Directory CPU from
  roughly 0.13 to around 0.2 cores. Sampled client peaks across the study
  reached 17 per member, 24 on Directory and two on the projection.
  Largest sampled member memory was 288 MiB. VM busy time ranged from
  20% to 64%. Quota stalls can occur with spare VM CPU.
- In trials 22 and 24, the same four-member 650/s load saw respectively
  1,090 and 383 summed member throttling periods, 168 and 48 active
  WAL-related wait samples, and 64% and 57% VM busy time. Sampled
  CommitDecision p95 was 166.3 vs 11.9 ms and ReadHistory p95 was
  143.8 vs 8.6 ms. At 300/s on four members CommitDecision
  p95 was 1.3–2.5 ms. This implicates the storage path but does not
  isolate disk latency from scheduling and shared contention.
- One-factor control at 1 × 2 and 1,000/s: doubling the worker limit
  from 96 to 192 yielded 819–846/s versus 854–930/s, raised HTTP p95
  from 91–279 to 640–724 ms and increased extra lookups from zero to
  60 and 132. Generator CPU stayed below 0.31 cores on average across
  the experiment. More outstanding requests alone did not restore the
  offered rate. The control ran last and cannot rule out time effects,
  host scheduling, the shared disk, App processing or the proxy.

Keep one database where 300/s meets the latency budget. Before sizing
production, repeat on separate hosts with independent disks, a remote
generator and fixed aggregate connection budgets. Randomize more blocks,
measure SQL wait durations and App CPU profiles, and refine rates around
the passing pairs. Test populated moves and failure isolation separately.

The CSV uses trial order. Rates are per second. CPU columns for processes
are cores summed within the named group. Throttles sum member periods,
maxima refer to a single member and WAL samples count active member
sessions with WAL in the wait name. Pending counts are chronological,
events follow member order and upstream counts use first-seen order.
RPC columns give sample counts and p95 within the scheduled 60 s,
excluding spillover. Other client and ledger statistics include completion
of all scheduled work.

## Experiment

Measured on 2026-12-13 at `d549321` (#218). This exercises the standalone
[server](CLUSTER_SERVER.md). The direct adapter in #216 bypasses this network
path. The earlier 60/s cache experiment held arrivals constant and did not
measure capacity.

- Apple M3, 24 GiB, Docker Desktop arm64 (Engine 29.10.1, Compose 5.8.1,
  eight vCPUs and 7.75 GiB), Go 1.27.5, Python 3.15.3, otelop 3.1.0.
  The VM also ran unrelated containers. Quotas are ceilings, with no CPU
  reservation or disk isolation. All databases share the VM and storage.
- Two Apps share one URL backed by nginx:1.29 and two urdr servers.
  Directory and the application projection each use a separate PostgreSQL.
  These seven services have one CPU and 384 MiB **each** throughout.
  The host drives both Apps on ephemeral loopback ports with one Python
  process, 96 HTTP workers and persistent connections.
- PostgreSQL 19.0 with defaults including 100 connections per instance,
  128 MiB shared buffers, fsync and synchronous commit enabled. Each
  additional member gets its own pools on **both** servers. Even at fixed
  total CPU and memory, connection slots and aggregate shared buffers grow.
  The two series share their identical four-member point.
- Each window creates a fresh Compose project with private storage networking.
  Start with one founder, attach members sequentially through the CLI,
  check equal ownership of 12 buckets and zero moving buckets at each
  step, then verify local active partition counts. Rebalance empty buckets.
  Populated moves, failures and hot keys are outside this measurement.
- Warm with 1,024 POSTs at 128/s, one per cart, and drain. Replay the
  same seed-218 permutation starting at cart version one. Alternate Apps
  and swap sides every cycle. Add one SKU with quantity cycling 1–3 and
  unique command IDs. Each success emits one event. Caching stays on.
  Higher rates grow histories faster during a fixed time window.
- Schedule submissions against a monotonic clock without waiting for
  previous completions. Measure dispatch lateness separately from HTTP
  latency. Throughput divides successes by the longer of the scheduled
  duration and time through completion. Percentiles use nearest rank.
  No client retries. Extra LookupDecision calls above the scheduled
  count estimate App retries for commands with IDs. Also count excess
  CommitDecision requests. These counters cannot see internal SQL retries.
- Compare the complete multiset of cart, version, scoped token and quantity
  against projection rows, including warm-up. Match every cart/version to
  a joint event and command outcome with matching local shard/sequence.
  Count post-warm-up events on each member and successful CommitDecision
  calls per upstream in the gateway log. Abort on inconsistency, idle
  members or a missing upstream.
- Delivery lag spans event recording to projection insert. Estimate pending
  events by reconstructing the intervals from that lag and the database
  insert timestamp. Count overlaps at each quarter from the first measured
  event. These snapshots include time before commit and omit acknowledgement
  time. Separately poll for zero acknowledged lag on every source after
  load stops. Drain includes CLI and polling overhead.
- Sample cgroup v2 CPU, throttling, memory, VM CPU and PostgreSQL client
  activity roughly every two seconds. CPU estimates divide deltas by
  nominal time, including probe overhead. Wait samples only capture
  active sessions at those instants. The Apps sample 10% of independent
  HTTP round trips to a dedicated local otelop. These spans end at response
  headers and include the gateway. They cannot attribute time to individual
  SQL statements.

### Acceptance rule set before measurement

Require every scheduled request to succeed, throughput at least 99% of
offered, dispatch p99 ≤10 ms, HTTP p95 ≤100 ms, delivery p95 ≤2 s,
drain ≤5 s, no sampled backlog above one second of arrivals, and final
backlog no more than half a second of arrivals above the first sample.
Require both 60 s repeats to pass. Short probes locate candidate rates.
A passed rate is a lower bound for this workload and duration. A miss due
to dispatch lateness alone cannot establish a server ceiling.

## Reproduce

From the repository root on Docker Desktop, use a separate foreground
receiver with unused ports and a fresh storage directory. Keep it running
until span extraction finishes. Use a clean environment without upstream
exporters. The container must be able to reach the host loopback receiver.

```sh
scratch=$(mktemp -d)
touch "$scratch/config"
OTELOP_CONFIG_FILE="$scratch/config" mise exec -- otelop start -f \
  --http 127.0.0.1:54319 --otlp-grpc 127.0.0.1:54317 \
  --otlp-http 127.0.0.1:54318 --storage-path "$scratch/db"
```

In another shell, run serially. Each argument gives members, CPU per
member and scheduled requests/s. Memory per member is 768 MiB per CPU.
The first 18 long windows reverse topology order within each load group.
Subsequent blocks refine the interval after inspecting misses. The short
probes below repeat the exploration with the final version of the sampler.

```sh
export OTEL_EXPORTER_OTLP_ENDPOINT=http://host.docker.internal:54318
export OTEL_SERVICE_NAME=scale218
mise exec -- python3 -B -m unittest discover -s tests/cluster
scale() { mise exec -- python3 -Bu tests/cluster/scale.py "$@"; }
scale --seconds 10 1:.5:300 4:.5:300 > probes.jsonl
scale --seconds 12 1:.5:500 2:.5:600 4:.5:800 1:2:800 2:1:800 \
  1:.5:400 2:.5:1000 4:.5:1400 1:2:1400 2:1:1400 >> probes.jsonl
scale 1:.5:300 2:.5:300 4:.5:300 2:1:300 1:2:300 \
  2:.5:600 1:2:1000 4:.5:1000 2:1:1200 \
  1:2:300 2:1:300 4:.5:300 2:.5:300 1:.5:300 \
  2:1:1200 4:.5:1000 1:2:1000 2:.5:600 > matrix.jsonl
scale 2:.5:450 1:2:650 2:1:650 4:.5:650 2:1:650 4:.5:650 1:2:650 2:.5:450 >> matrix.jsonl
scale 1:.5:400 2:.5:400 4:.5:450 2:1:450 1:2:450 4:.5:450 1:2:450 2:1:450 2:.5:400 1:.5:400 >> matrix.jsonl
scale 1:2:400 2:1:400 2:.5:350 2:1:400 2:.5:350 1:2:400 >> matrix.jsonl
scale --workers 192 1:2:1000 1:2:1000 >> matrix.jsonl
# Allow the final export batch to arrive.
sleep 10
mise exec -- python3 -B tests/cluster/scale_spans.py \
  http://127.0.0.1:54319 < matrix.jsonl > spans.jsonl
```

Join by `start` (Unix seconds). Each RPC pair is sample count and p95 ms.
Use a fresh receiver or keep other producers off the same service name.
Stop the foreground receiver after analysis and discard its scratch directory.
