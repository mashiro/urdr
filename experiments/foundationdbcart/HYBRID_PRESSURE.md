# Compress complete command prefixes under pressure

A new ID can skip the exact lookup only after observing every prior
decision in the stream, including no-event outcomes. Losing the
whole local index at its cap makes even the busiest streams cold for
the rest of their lives. Compare the current policy to converting each
large complete prefix to a bounded Bloom filter at 512 decisions.
Use four disjoint 15-bit slices of the same keyed 64-bit fingerprint.
The filter has 512 words (4 KiB) per promoted stream. Count one
fingerprint or bitmap word as one budget unit. This is a logical
bound, not a resident memory estimate. Maps, names and pointers
require additional space. Short streams retain their original maps.

Negative answers still require the exact decision count read with
conflict tracking in FDB. A possible match, saturation, cold start,
missed confirmation, eviction or peer decision must use durable
outcomes. Clearing the entire index when a new slot cannot fit stays
unchanged in this comparison. The bitmap cannot retain its precision
indefinitely. Repeated operations on the same stream still serialize.
The index is private to one process and source. It needs neither a
new durable layout nor any persistent seed or migration.

Give each peer 131,072 units for the 294,912-command workload. This
forces the control to overflow before the final append block. Compare
last-block rates, latency, avoided probes, physical reads and total
throughput. Check for false negatives after conversion, saturation
and eviction. Also check normal-sized runs for overhead. Do not infer
a benefit for a process that starts cold on existing streams.

Include a third strategy that retains complete fingerprints and evicts
the least recently extended stream as a unit. Only confirmed extensions
refresh recency. An individual stream that outgrows the cap becomes cold.
The active 128 carts per process alone need 131,200 units at the end.
The last 128 decisions cannot all fit even with perfect eviction.

Start with the [read hint settings](HYBRID_HINT.md), HYBRID_HINT=1,
HYBRID_COMPACT_SQL=1, HYBRID_SQL_STATS=1 and the original group maximum
of eight. Keep all 256 writers on the same 256 carts throughout.
Use each strategy twice, in reverse order for the second set.

```sh
export HYBRID_DURATION=medium
for policy in summary flush recent recent flush summary; do
  HYBRID_PRESSURE=$policy ../../bin/fleet-lock bash hybrid.sh
done
```

PRESSURE reports strategy, limit, accounted units and retained streams
per peer after writes. SKIPPED includes first writes and retries.
HYBRID_PRESSURE=full-summary uses the normal 1,048,576-unit limit.
The control without a flag uses that same limit with full eviction.

Before measurement, insert 512 outcomes in real FDB, with all but
one producing no events. Replay the first command after conversion.
Reject a changed payload and recover an intervening peer rejection
without advancing the cart. Reconcile via the other gateway.

Units and stream counts below sum the final two gateway reports.
Skipped counts include creations. Rates use wall time including block
boundaries. Last, p95 and p99 cover block eight where pressure peaks.
Read is the mean member-weighted read phase in ms during appends.
MiB counts physical reads by the FDB storage process. Peak and final
are pending events before drain at the sampled append boundaries.

| Trial | Policy | Units | Streams | Skipped | Appends/s | Last/s | ACK/s | p95 ms | p99 ms | Read ms | MiB | Peak | Final |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| A (`raw/hybrid-pressure-a.txt`) | summary | 163584 | 32768 | 294329 | 28755 | 27759 | 28751 | 16.72 | 20.53 | 2.09 | 0.00 | 46 | 46 |
| B (`raw/hybrid-pressure-b.txt`) | flush | 0 | 0 | 261992 | 28241 | 20371 | 28241 | 24.50 | 28.91 | 2.48 | 0.00 | 28 | 2 |
| C (`raw/hybrid-pressure-c.txt`) | recent | 260350 | 254 | 294431 | 28599 | 26796 | 28587 | 18.66 | 25.32 | 2.13 | 0.00 | 110 | 110 |
| D (`raw/hybrid-pressure-d.txt`) | recent | 260350 | 254 | 294400 | 25701 | 26000 | 25698 | 18.31 | 22.76 | 2.47 | 0.00 | 54 | 43 |
| E (`raw/hybrid-pressure-e.txt`) | flush | 0 | 0 | 262027 | 27356 | 20697 | 27356 | 24.59 | 32.90 | 2.46 | 0.00 | 33 | 1 |
| F (`raw/hybrid-pressure-f.txt`) | summary | 163584 | 32768 | 294389 | 28994 | 26812 | 28990 | 18.45 | 22.72 | 2.10 | 0.00 | 83 | 39 |

All six runs passed direct SQL validation, history checks, audit
and progress checks for 294,912 events each. Pooled rates and
member-weighted read times show the effect of crossing the limit.

| Policy | First seven/s | Last/s | All/s | First seven read ms | Last read ms |
|---|---:|---:|---:|---:|---:|
| Full eviction | 29,270 | 20,532 | 27,792 | 1.96 | 6.01 |
| Recent streams | 27,173 | 26,392 | 27,073 | 2.23 | 2.83 |
| Bloom filter | 29,118 | 27,278 | 28,874 | 2.02 | 2.65 |

The Bloom filter delivered 32.9% more final-block appends/s than
full eviction and 3.9% more across all blocks. The final read phase
more than tripled with full eviction without measurable physical
storage reads. Empty local membership required separate FDB outcome
lookups even when storage was warm. The recent-stream strategy kept
254 of the 256 active streams. It improved the final block in both
orders but started more slowly in D. Keep the default unchanged
pending a longer saturation check. These trials cover 1,025 outcomes
per active cart, far below the number needed to fill the filter.
