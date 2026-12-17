# Split the same cart workload across independent cells

The storage process consumed 0.98 cores late in the [early probe
trial](HYBRID_PREPROBE.md). Partition at the shop boundary to see
whether independent logs and storage engines shorten the write path.
Hold total offer concurrency, number of Apps, SQL workers, shards,
CPU quotas and memory ceilings constant. Expect more overhead from
two drivers and two sets of FDB and PostgreSQL background processes.
These are single-host tests without replication or physical isolation.

| Resource | One cell | Each of two cells |
|---|---:|---:|
| FDB, driver and joined App CPU quota | 5 | 2.5 |
| Their container memory limit | 4 GiB | 2 GiB |
| PostgreSQL quota | 1.5 | 0.75 |
| PostgreSQL memory / shared buffers | 900 / 128 MiB | 450 / 64 MiB |
| Active carts / append writers | 256 | 128 |
| Joined Apps | 2 | 1 |
| FDB storage / transaction processes | 1 / 1 | 1 / 1 |
| Log shards / SQL workers | 4 / 4 | 2 / 2 |
| Creations / appends per block | 32,768 | 16,384 |

Each shop owns its own namespace of numeric cart IDs. The caller
selects the shop before sending the generated HTTP request. A local
cart ID may repeat between shops. No command, event ordering, ACK
or query crosses shops. A hot shop still has one storage process and
a hot cart stays serial. Capacity can serve newly assigned shops.
Moving a live shop requires freezing writes, draining its subscriber,
moving its data and the corresponding checkpoints together, and
verifying the source binding before switching traffic. The trial
performs no migration. Failure of one shop need not stop writes in
the other. Failure isolation is not measured here.

The shell launches both halves under one host lock. Each has its own
loopback network, databases and credentials local to the trial. Empty
directories synchronize readiness before the initial audit and prevent
post-load checks until both drains finish. They are outside request
handling. Fail the run if either side fails or cannot rendezvous. Use
the VM clock at creation completion and after every append block.
Divide combined appends by the interval from the earliest creation
completion to the latest append completion. Report each side as well.
End-of-block lag and tail percentiles are local to each cell. Do not
sum independent maximums or add independently measured rates.

Use the [hint trial](HYBRID_HINT.md) settings, HYBRID_HINT=1,
HYBRID_SQL_STATS=1, HYBRID_COMPACT_SQL=1, HYBRID_MEMORY=1 and
HYBRID_DURATION=medium. Leave HYBRID_PRESSURE unset. Run HYBRID_CELLS
set to 2 then 1 on fresh databases. Check exact command counts, FDB
role placement, every SQL receipt and HTTP token, a full audit, and
the final subscriber position in each cell. Only then attempt longer
durations. Keep the original time and accuracy gates.

## Eight blocks

The left (`raw/hybrid-cells-medium-2a-0.txt`) and
right (`raw/hybrid-cells-medium-2a-1.txt`) cells appended 131,072
items each. The single cell (`raw/hybrid-cells-medium-1b-0.txt`)
appended 262,144. BOUNDARY gives the block end as Unix microseconds,
with zero marking the end of creations. The split cells started
appending 69.5 ms apart and finished 25.1 ms apart. Combined throughput
was 23,308/s versus 23,286/s for the single cell, a difference below
0.1%. All three databases passed verification. The two halves each
verified 147,456 SQL rows and the single cell verified 294,912.

Read and commit times are member-weighted means in milliseconds.
The p95 and p99 columns are the highest block percentiles in ms.
Throttled counts cgroup periods with throttling over total periods
while appending. Storage CPU is mean cores in the FDB storage process.

| Cell | Appends/s | Read | Commit | p95 | p99 | Storage CPU | Throttled | Peak lag | Final lag |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Left | 11,726 | 2.45 | 6.05 | 25.79 | 38.53 | 0.43 | 84/112 | 30 | 9 |
| Right | 11,680 | 2.43 | 6.20 | 27.02 | 38.63 | 0.43 | 87/112 | 353 | 4 |
| Single | 23,286 | 2.96 | 5.84 | 25.07 | 42.82 | 0.77 | 25/113 | 341 | 341 |

Shorter reads coincided with slower commits and more throttling.
The two cgroups used 2.42 and 2.43 cores against their 2.5 limits.
The single group used 4.55 against five. Splitting ownership also
duplicates processes and imposes independent CPU quotas. This pair
does not isolate a pure storage engine effect. Reverse the order for
40 blocks with HYBRID_DURATION=sustained. Use the earliest end of
block 32 and the latest end of block 40 for combined late throughput.

## Forty blocks

The single cell completed 1,310,720 appends at 25,273/s and 25,236
ACK/s. The pair reached 19,925/s combined, down 21.2%. Their append
starts differed by 30.5 ms and their finishes by 183.5 ms. The last
eight blocks reached 22,055/s in the single cell and 18,784/s across
the pair. All SQL receipts, FDB histories, audits and final subscriber
positions reconciled for 1,343,488 commands per configuration.

Read, commit and storage CPU below cover the last eight blocks.
Throttled and tail percentiles cover all appends. Below counts local
blocks longer than 1.6384 s, equivalent to under 20,000/s in one
cell or under 10,000/s per half. Each half has its own block clock.

| Cell | Appends/s | Late/s | Read | Commit | p95 | p99 | Storage CPU | Throttled | Below | Peak lag | Final lag |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Single (`raw/hybrid-cells-sustained-1a-0.txt`) | 25,273 | 22,055 | 4.06 | 5.66 | 25.41 | 52.81 | 0.93 | 27/517 | 2 | 18,382 | 1,937 |
| Left (`raw/hybrid-cells-sustained-2b-0.txt`) | 9,995 | 9,517 | 3.34 | 7.38 | 34.07 | 81.43 | 0.56 | 398/656 | 22 | 1,571 | 6 |
| Right (`raw/hybrid-cells-sustained-2b-1.txt`) | 9,963 | 9,699 | 3.30 | 7.20 | 35.96 | 79.95 | 0.55 | 390/658 | 21 | 2,574 | 6 |

The single cgroup had no throttled periods in the last eight blocks.
The halves had 87 of 138 and 82 of 135. Neither configuration reported
full memory stalls. The split reduced storage CPU per process and
read latency but lost more in commit time. Independent hard quotas
and duplicate process costs remain confounded. Prefer a single cell
for the next local model comparison. This does not measure adding
physical hosts or increasing capacity for independent shops.
