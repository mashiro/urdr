# FoundationDB cart results

Base a235b9c, local Docker Desktop on Apple Silicon. See README.md for the
locked commands and protocol limitations, and raw/ for k6 output, samples,
verification and cluster status. This is a closed-loop end-to-end test.
It cannot establish maximum storage throughput or rank databases.

## Conditions

* Linux arm64, no CPU emulation. FDB 7.4.8 server, CLI, client library and
  Go binding at 3ce230b696166af33e55aae95c54a185a761981e. Go 1.27.5.
  Default synchronous ssd-2 storage and log on persistent volumes, no
  durability overrides. PostgreSQL 19.0 on its own volume with fsync
  and synchronous_commit on. No power-loss test.
* The VM exposed 8 CPUs and 8,319,705,088 bytes. App and gateway each
  had 1 CPU, 384 MiB and GOMAXPROCS=1. PostgreSQL had 1 CPU and 512 MiB.
  Each FDB process had 2 CPUs and 1 GiB (960 MiB process limit, 128 MiB
  cache, 128 MB storage memory). This matches the original common
  lightweight plan, below the 4 GB recommendation printed by fdbcli.
  Total CPU / GiB limits were 5 / 2.25, 9 / 4.25 and 11 / 5.25 for
  1, 3 and 4 nodes. These are ceilings, not reservations. The latter
  two overcommit CPU. Other unrelated workloads shared the VM.
* Host k6 2.4.0, unmodified tests/load/cart.js, cart mode, command IDs
  enabled, 10 items. Fresh volumes each repetition, 10 s at 32 VUs
  before two 60 s scenarios at 32 then 128 VUs. No PRNG or explicit
  seed in that script. Both applications run a single process. The
  storage client keeps up to 160 idle HTTP connections and both
  binaries are copied into container-local storage before execution.
  No SDK during main tests. The SQL projection stays active throughout.
* Add/s is k6 AddItem requests divided by scenario duration. All time
  percentiles are milliseconds. CPU values are mean sampled docker stats
  percentages (100 = one CPU), grouped by elapsed scenario time. Delivery
  measures event construction before commit to SQL insertion, excluding
  final SQL commit and FDB Ack. Delivery, events and units include warmup
  and both scenarios. Retries count FDB transaction callback re-entry.
  The signed backlog samples subtract a later SQL count from an earlier
  gateway count. Negative readings reflect sampling skew. Use the settled
  progress checks for exact final backlog, not these samples for a peak.

## Failover and correctness

In raw/fault.log, one writer on one cart sent unit additions while db3,
also a coordinator, was killed. The two survivors accepted 183 further
writes before restart. The first success after initiating the kill took
4.77 s and the longest gap was 4.77 s. The client saw no transport errors.
The cluster reported zero remaining machine tolerance while degraded.
After restart, healthy replication with tolerance one was observed at
48.83 s. The kill occurred during initial data distribution. This is
one process-failure observation on one VM.

All 622 successful AddItem outcomes including tokens matched on replay
after killing and restarting both Go processes. Clearing only the FDB
subscriber watermark forced full redelivery. Two acknowledged batches
left 623 unique receipts including CreateCart, progress 623 and 622 units.
No lost acknowledged addition or double increment was observed. Reusing
an ID with changed quantity yielded HTTP 400. A separate 10 s await run
on three nodes passed 15,098 checks with 7,181 additions and GetSkuTotals
p95 / p99 of 43.19 / 67.14 ms. The real-DB decision test races two
expected-version-zero commands and checks replay, mismatch, and Passed
before and after Ack.

In the earlier default-transport trial 1,883 checks failed and throughput
collapsed. The rerun changed both HTTP pooling and executable placement,
so their effects cannot be separated. The first failover trial rejected
a changed ID payload as HTTP 500. The App now translates upstream
InvalidArgument to a public local error for AddItem. Both preflight logs
are retained and excluded from the tables.

## Separate telemetry run

An isolated 1-node pass with 20 seconds per VU level sampled 0.1% of
storage-side HTTP spans into local otelop (raw/trace.log). Pooling both
levels, nearest-rank p95 was 33.82 ms for ReadHistory (61 spans), 68.43 ms
for LookupDecision (29) and 196.92 ms for CommitDecision (19). One Pull
and one Ack were sampled. The sample is small and measures RPC handling,
including scheduling and encoding, not pure FDB execution. Do not combine
this pass with the main throughput table.

## Main results

The six measured windows passed 2,017,536 k6 checks with zero failures.
Across warmups and measured runs, 773,801 events reached SQL and 703,031
added units matched. Each final audit found zero outstanding events,
zero SKU differences and zero reported version conflicts. This compares
gateway commit counts with durable SQL receipts, SQL totals with receipt
sums and live cart reads with k6 state. Only the fault run independently
replayed each acknowledged command. Recreate the tables with
`python3 summarize.py`. Labels identify repetitions, not time order.

| Nodes-run | VUs | Add/s / p95 / p99 | GetCart p95 / p99 | GetTotals p95 / p99 | CPU % App / gateway / SQL / FDB sum |
|---|---:|---|---|---|---|
| 1-1 | 32 | 951.8 / 36.99 / 61.45 | 14.69 / 24.71 | 12.10 / 20.97 | 56 / 83 / 6 / 43 |
| 1-1 | 128 | 904.7 / 150.77 / 262.70 | 67.75 / 116.05 | 55.98 / 109.30 | 74 / 93 / 10 / 49 |
| 1-2 | 32 | 920.2 / 41.83 / 76.15 | 17.05 / 30.83 | 13.74 / 24.53 | 53 / 82 / 7 / 43 |
| 1-2 | 128 | 1301.5 / 105.32 / 167.58 | 45.72 / 75.57 | 38.12 / 59.61 | 73 / 93 / 6 / 45 |
| 3-1 | 32 | 904.2 / 47.14 / 109.64 | 17.96 / 39.03 | 14.86 / 32.03 | 54 / 76 / 5 / 94 |
| 3-1 | 128 | 652.1 / 269.26 / 604.07 | 93.96 / 269.40 | 81.72 / 239.91 | 59 / 79 / 4 / 84 |
| 3-2 | 32 | 886.5 / 38.10 / 54.10 | 14.85 / 21.95 | 12.54 / 18.90 | 57 / 83 / 6 / 99 |
| 3-2 | 128 | 1126.1 / 103.45 / 134.98 | 45.87 / 60.16 | 38.81 / 52.61 | 72 / 93 / 6 / 93 |
| 4-1 | 32 | 1036.9 / 35.68 / 53.34 | 12.41 / 19.44 | 10.10 / 16.14 | 49 / 73 / 5 / 98 |
| 4-1 | 128 | 674.8 / 220.98 / 339.99 | 87.38 / 129.38 | 71.69 / 124.63 | 67 / 87 / 6 / 94 |
| 4-2 | 32 | 653.9 / 65.57 / 97.48 | 23.06 / 36.74 | 18.86 / 31.91 | 52 / 75 / 5 / 98 |
| 4-2 | 128 | 832.4 / 183.59 / 252.81 | 70.54 / 107.41 | 59.11 / 93.63 | 60 / 81 / 5 / 92 |

| Nodes-run | Events | Units | Delivery p95 | p99 | Transaction retries |
|---|---:|---:|---:|---:|---:|
| 1-1 | 128007 | 116291 | 119.6 | 199.1 | 0 |
| 1-2 | 153933 | 139871 | 84.6 | 148.8 | 0 |
| 3-1 | 115839 | 105237 | 145.3 | 369.6 | 0 |
| 3-2 | 142590 | 129561 | 83.6 | 110.3 | 0 |
| 4-1 | 127767 | 116087 | 148.4 | 242.0 | 0 |
| 4-2 | 105665 | 95984 | 142.6 | 249.7 | 0 |

## Additional capacity

There is no repeatable write gain in this test from a fourth zone under
the same double policy. At 32 VUs the fourth node ranged from 654 to
1,037 AddItem/s versus 887 to 904 with three. At 128 VUs the ranges were
675 to 832 versus 652 to 1,126. One gateway used up to 93% of one CPU
on average while the DB processes collectively used about one core in
HA. These results do not isolate a storage capacity limit. Larger data
ranges, stable dedicated resources, multiple gateways and independently
consumed delivery partitions would be needed to study DB scaling.

In raw/expand.log a populated three-zone deployment served 1,320.7
AddItem/s at 128 VUs for 30 seconds. A fourth zone joined with zero
stored bytes and the next 30 seconds served 1,246.3/s. The short run
was still initializing distribution. A normal exclusion of the busiest
original storage process moved data onto the new node (27,723,866 stored
bytes). The excluded process stayed alive as a coordinator. At the first
successful exclusion report the cluster was still healing, with 0.021 GB
moving. Subsequent cart checks passed and final SQL progress was 105,271.
Do not decommission an excluded coordinator without relocating coordinator
membership and verifying health, distribution and redundancy.

A repeat with the health check in expand.py (raw/expand-healthy.log)
showed 1,269.1/s before addition and 1,202.2/s after. The new server
still had zero stored bytes after the second 30 s window. About 46 s
after the pre-exclusion snapshot it held 30,290,500 bytes, the original
server had no storage role, and status showed Healthy, 0.000 GB moving
and one machine tolerance. The follow-up write run passed all 23,067
checks, ending at 101,338 receipts and 91,981 units. This demonstrates
explicit evacuation, not spontaneous redistribution within 30 seconds.

## Verification and reproduction

From experiments/foundationdbcart follow the README commands with the
same host lock for both candidates. Run `python3 summarize.py` there.
From the root use `python3 experiments/foundationdbcart/lock.py mise run check`
with LOAD_LOCK exported. The repository check passed, as did the separate
real-DB test binary. The shared VM and different replication and API
semantics preclude a fair cross-product ranking. No part of this trial
changes urdr's built-in PostgreSQL adapter.
