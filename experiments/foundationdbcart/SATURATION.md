# Capacity after grant coordination

## Plan before measurement

Keep [grant coordination](CONTENTION.md), the private writer pool, two
workers, eight-shard probing and pipelined SQL enabled. Use the same
offline images, shared lock, disposable databases and 50 s offer with
10 s warmup. Start at 1,536/s, then 1,792, 2,048 and 2,304. Stop raising
load on HTTP errors, a failed audit, growing backlog, over 1% dispatches
more than 50 ms late or less than 99% in-window completion or ACK rate.
Report smaller dispatch slips as well. Stop on memory pressure. A single
sweep is exploratory. Check the likely bottleneck in a separate matched
comparison before making a recommendation.

## Candidate fixed before comparison

Each command in this load creates a fresh cart. For the exact pure
AddItem binding only, propose version zero before reading history on
attempt zero. Keep authorization, payload hashing and the transactional
outcome and version checks. A stale proposal must go back through normal
lookup and fold. On replay, read the recorded version. Do not change
the ordinary build. This experiment has no loader or explicit version.
It does not cover a workload that mostly updates existing streams.

Test saved outcomes, payload mismatches, a lost reply, concurrent creates
on two Gateways, a stale head and opt-in scope. Compare with the same
generator, Gateway, live delivery and SQL. Require complete durable
audits, zero errors, no skips and no late dispatch for a clean timing
comparison. Require a 20% reduction in transaction starts and lower
HTTP p95 and p99 in both orders before claiming a repeatable latency
win. Report ACK and backlog independently.

Use the highest clean rate up to 2,304/s for a four-arm comparison
(normal, first write, first write, normal). Never count a timeout as
a client success solely because its effect exists in storage. If both
first-write arms qualify and the offer is still followed, try 2,560/s
as a separate check. Preserve every arm including noisy ones.

## Resource interruption and amended plan

At 2,304/s the baseline had 39 late dispatches and no errors. Choose
2,048/s for the paired trial. The post-build VM pressure check stopped
before launching a database. After cooling and a quiet minute the
first control at 2,048/s hit 6.54% full memory PSI during setup, before
the first offer. Exclude that setup, cancel this block and its higher
check. No other services are stopped.

Use a separate lower-memory control at 1,536/s. Limit FDB cache to
64 MiB, PostgreSQL shared buffers to 32 MiB and each Go heap with a
128 MiB soft memory limit. Keep the seed, hardware quotas, durability,
real Gateway and audits. Compare only within this block. Keep the same
timing and safety criteria. This cannot demonstrate a saturation gain.

## Running locally

Use the [offline prerequisites](STAMPED.md) and the host load lock for
the entire block. Run from this directory. Check VM pressure before
each block with the same admission check as the earlier comparisons.
Use a separate log per arm and apply the stop criteria above.

```sh
bash stamped.sh build
export FDB_SAMPLE=1 FDB_PULL_WINDOW=1 FDB_SQL_SET=1
export FDB_SUBSCRIBER_WORKERS=2 FDB_WRITER_POOL=1 FDB_PULL_GATE=1
python3 -B -c 'import rotation; rotation.watch()'
RATE=1536 bash stamped.sh stamped-built
# Repeat with RATE=1792, 2048, 2304.
bash first-write.sh
export FDB_COMPACT=1 RATE=1536
python3 -B -c 'import rotation; rotation.watch()'
FDB_FIRST_WRITE=0 bash stamped.sh stamped-built
FDB_FIRST_WRITE=1 bash stamped.sh stamped-built
FDB_FIRST_WRITE=1 bash stamped.sh stamped-built
FDB_FIRST_WRITE=0 bash stamped.sh stamped-built
```

The separate build uses a Go overlay on cluster_client.go. It also
runs the stamped regression tests with the race detector on a real
single-process FDB. The first write test checks RPC counts. A fresh
command takes one commit and no lookup. An existing cart with a new
command takes two commits and a lookup, including one stale attempt.
A lost reply uses the recorded result. A changed payload must fail.
The race test uses two independent Gateway servers. Matching IDs must
return the same token, distinct IDs must produce versions 1 and 2.
Only the writer uses the overlay during load.

## Sweep

Per-arm samples and audits (`raw/saturation-local.jsonl`) include the
generator, SQL, FDB status, resource samples and delivery progress.
HTTP/s counts responses inside the measurement window. Latency starts
at scheduled arrival. ACK/s uses the first and last in-window progress
samples and can include warmup completions. Slow counts measured
dispatches over 50 ms late. Peak is sampled unacknowledged events.
Starts and conflicts are cluster counter differences between the first
and last FDB status samples at about 10 and 49 seconds. Max busy is the
highest of three samples of FDB run loop occupancy. CPU is average
cores in the five-core container over in-window samples, excluding the
separate PostgreSQL container. Gateways sums both processes. Throttled
counts throttled cgroup periods.

| Arm | HTTP/s | ACK/s | p95 ms | p99 ms | Errors | Slow | Peak | Drain s | Starts | Conflicts | CPU | FDB | Gateways | Writer | Subscriber | Max busy | Throttled |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| baseline-1536 | 1535.93 | 1536.83 | 20.54 | 37.99 | 0 | 0 | 855 | 0.21 | 145061 | 2 | 1.8 | 0.54 | 0.73 | 0.27 | 0.09 | 0.66 | 0 |
| baseline-1792 | 1791.9 | 1794.33 | 21.66 | 37.77 | 0 | 0 | 781 | 0.21 | 167264 | 3 | 1.97 | 0.58 | 0.8 | 0.29 | 0.1 | 0.73 | 0 |
| baseline-2048 | 2047.93 | 2048.38 | 25.79 | 62.09 | 0 | 0 | 749 | 0.21 | 190232 | 3 | 2.19 | 0.64 | 0.9 | 0.33 | 0.11 | 0.74 | 0 |
| baseline-2304 | 2303.88 | 2303.82 | 34.74 | 75.26 | 0 | 39 | 1076 | 0.21 | 207879 | 2 | 2.33 | 0.68 | 0.95 | 0.37 | 0.1 | 0.84 | 0 |

The sweep followed all four offers with no HTTP failures, skipped
commands or growing backlog. Only the highest rate had slow dispatch.
The highest rate with no dispatch over 50 ms was 2,048/s. At 2,304/s
the HTTP p99 was already 75 ms. FDB conflicts stayed at 2–3 per
sample interval. The two Gateways together consumed more CPU than
the FDB process. The FDB loop reached 84% busy at the highest offer.
Neither observation isolates the cause of tail latency. The CPU quota
was never throttled in these samples. This single-process, unreplicated
Docker setup with telemetry disabled does not establish a limit for a
distributed cluster.

## Lower-memory comparison

| Arm | HTTP/s | ACK/s | p95 ms | p99 ms | Errors | Slow | Peak | Drain s | Starts | Conflicts | CPU | FDB | Gateways | Writer | Subscriber | Max busy | Throttled |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| normalA-1536 | 1535.9 | 1538.73 | 16.22 | 31.59 | 0 | 0 | 849 | 0.41 | 146638 | 3 | 1.96 | 0.6 | 0.8 | 0.28 | 0.1 | 0.73 | 0 |
| firstA-1536 | 1535.93 | 1543.98 | 10.06 | 20.44 | 0 | 0 | 396 | 0.21 | 92326 | 1 | 1.64 | 0.54 | 0.62 | 0.18 | 0.12 | 0.67 | 0 |
| firstB-1536 | 1535.98 | 1536.1 | 10.35 | 19.21 | 0 | 0 | 542 | 0.21 | 93279 | 3 | 1.67 | 0.55 | 0.64 | 0.19 | 0.12 | 0.68 | 0 |
| normalB-1536 | 1535.4 | 1535.51 | 17.68 | 50.57 | 0 | 0 | 947 | 0.7 | 152198 | 1 | 1.97 | 0.6 | 0.81 | 0.27 | 0.11 | 0.75 | 0 |

Against the control in each pair, proposing version zero cut transaction
starts by 37.0% and 38.7%. FDB read operations fell only 8.8% and
15.3%. The commit still checks the outcome and head, and delivery keeps
reading. Total sampled CPU fell 16.3% and 15.2%, with the Gateways down
21.5% and 21.0% and the App writer down 36.1% and 32.0%. The subscriber
used slightly more CPU and processed smaller SQL batches. Peak unacked
fell 53.4% and 42.8%. Both orders passed the latency rule. The p95 fell
38.0% and 41.5%, the p99 fell 35.3% and 62.0%. The difference between
the two controls shows why one p99 ratio is a poor forecast. Peak VM
memory PSI was higher in the controls (2.97% and 1.77% vs 1.37% and
1.07%). These pairs do not separate its effects from the code change.

All eight completed runs had matching final committed, acknowledged and
SQL receipt counts, twice as many units, no durable discrepancies and
no HTTP errors. The four paired arms each had 65,536 seed events and
76,800 live events. No paired dispatch was over 50 ms late. A fixed
offer with spare capacity measures latency and cost at that offer.

Keep this private. The test always creates a cart with a new ID and
executes a pure decision. A new command on an existing cart incurs an
extra rejected proposal and the ordinary first retry delay of 30 ms.
The stale rejection test verifies that a rejection based on an empty
cart cannot replace the real decision and that replay preserves it.
A decision with side effects would be unsafe to speculate. There is
no evidence here for enabling this for general commands, changing
stream versions or weakening idempotency. A hot cart still serializes
at its head and this does not change cell failure isolation.

See [the follow-up tuning trials](PLATEAU.md) for higher offers,
staged prefetch, cache sizing and connection limits.
