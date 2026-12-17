# Start likely outcome reads before the head arrives

The [compressed index](HYBRID_PRESSURE.md) can return a possible
match for a new key. One delayed read holds up every member of its
transaction. Probe the local index when submitting the head read.
Start a durable outcome read immediately on an unknown stream or
possible match with a positive expected version. For a negative,
save the length of the witnessed prefix. Skip only if the transaction
reads that exact count from the conflict-tracked head. A different
count forces an exact read, even after a peer wrote only a rejection.
Each retry recomputes the observations. No cross-process cache,
durable schema, migration, ACK or routing changes are needed.

Exercise a saturated filter and an intervening rejection on another
stream in the same packet. Require exactly one early read, replay
of both the rejection and the original successful decision, plus an
independent audit. Keep the [cold-stream](HYBRID_COLD.md) test.

Use the [40-block comparison](HYBRID_SUMMARY_LONG.md) settings with
HYBRID_MEMORY=1 and HYBRID_DURATION=sustained. Run HYBRID_PRESSURE
set to preprobe then full-summary. Both use the full index budget,
with 512 words per compressed stream. Compare late read and commit
times, appends, retries and ACK progress. Count EARLY across all
attempts including retries. Keep every reconciliation gate.

MEMORY records Linux cgroup v2 anonymous and file bytes, cumulative
scanned pages, file refaults, major faults and cumulative full memory
stall microseconds. Each sample follows the block and precedes the
timing gate. It covers FDB, the driver and both joined processes.
PostgreSQL has a separate cgroup. The readings require no database
queries. Use counter deltas. A major fault alone cannot demonstrate
memory reclaim. The RocksDB cap and container limits stay unchanged.

## 40-block comparison

Each arm appended 1,310,720 items after 32,768 creations. Rates use
elapsed wall time including gaps. Late covers the final eight blocks.
Read and commit are mean milliseconds per member over those blocks.
Tail values are the maximum block percentiles in milliseconds.
Below counts blocks slower than 20,000/s.

| Schedule | Appends/s | Late/s | ACK/s | Below | p95 | p99 | Late read | Late commit | Peak lag | Final lag |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Early (`raw/hybrid-preprobe-mem40.txt`) | 20,750 | 19,191 | 20,750 | 14 | 32.82 | 111.00 | 4.62 | 6.41 | 20,023 | 8 |
| After head (`raw/hybrid-full-summary-mem40.txt`) | 20,633 | 19,418 | 20,633 | 16 | 29.65 | 52.55 | 4.79 | 6.16 | 112 | 3 |

The early arm started 15,029 outcome reads ahead of the head response.
Skipped probes including creations were 1,326,139 vs 1,325,170. Extra
member attempts during appends were 3,805 vs 3,513. Early reads saved
0.17 ms late, with 0.25 ms higher commit time. The early arm gained
0.6% overall but lost 1.2% late. The highest p99 more than doubled.
Block 30 also saw 4.55 worker-seconds saving during 2.24 seconds of
wall time. Keep the default unchanged. One pair does not identify the
cause of the tail difference.

Peak sampled anonymous memory was 2,113 and 2,125 MiB respectively.
Between creation completion and the last append, Linux scanned 9,065
and 23,844 pages, with no additional file refaults and six major
faults in each arm. Neither reported full memory stalls. Physical
reads by the storage process were 303.2 and 300.5 MiB. Its mean CPU
use in the last eight blocks was 0.98 and 1.01 cores. These counters
cannot explain the failed 56-block run from a different trial.

Both arms drained and verified all 1,343,488 SQL rows, histories,
the FDB audit and final subscriber positions.
