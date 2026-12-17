# Reusing a packet's confirmed heads

The [joined profile](HYBRID_PROFILE.md) found that 71% of appends
shared a previous database version with all other members of their
transaction. If a complete packet still has these confirmed heads,
start at that version and add an explicit read conflict for every
head before any mutation. See the [FoundationDB developer guide](https://apple.github.io/foundationdb/developer-guide.html#conflict-ranges).
Only use this inside the stamped hybrid decision-index layout, where
every new decision, including a rejection or an empty success, reads
and rewrites the head. A peer change must conflict before a cached
proposal can commit. The existing index may exclude a command only
at the matching decision count. A replay still reads the immutable
outcome. Reconstruct all reads on retry.

Publish a head only after a confirmed commit stamp, using the exact
directory body staged for that event and its own ordinal. Skip all
non-event decisions. A stale local copy after a peer change or late
response may cost a retry. A process restart starts cold. Never carry
the cache across restores or share it between database handles.
Limit it to 4,096 streams and 50 ms since observation. Neither bound
is a correctness fence. Keep the existing log, ACK and SQL gates.

Use HYBRID_HEAD_CACHE=1 with [binary](HYBRID_CODEC.md), no profiling,
and independent SQL writers. Compare 8 blocks in both orders with the
same trial omitting this flag. CACHED_HEAD counts members using cached
heads on the first attempt, including subsequent conflicts. Look for
lower read time and higher wall rates in both orders without worse
tails or backlog before a longer trial. Check a peer rejection with
unchanged event version, stale expectations and unrelated progress.

## Eight-block screen

Each row covers 262,144 AddItem calls after 32,768 initial writes.
Read and commit are member-weighted milliseconds. CPU is combined
joined process microseconds per append. Tail columns are maxima
across the eight block percentiles in milliseconds. Peak is the
largest pending event count sampled at a block boundary.

| Mode | Appends/s | ACK/s | Read | Commit | CPU | Cached | Extra attempts | p95 | p99 | Peak |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Cached A (`raw/hybrid-model-medium-binary-cacheA.txt`) | 32,036 | 32,036 | 1.03 | 5.06 | 73.74 | 159,355 | 610 | 20.37 | 33.68 | 35 |
| Base A (`raw/hybrid-model-medium-binary-baseA.txt`) | 30,119 | 30,118 | 2.10 | 4.70 | 77.06 | 0 | 694 | 19.45 | 24.75 | 22 |
| Base B (`raw/hybrid-model-medium-binary-baseB.txt`) | 29,478 | 29,478 | 2.17 | 4.80 | 78.54 | 0 | 756 | 19.44 | 29.34 | 8 |
| Cached B (`raw/hybrid-model-medium-binary-cacheB.txt`) | 31,945 | 31,945 | 1.04 | 5.08 | 73.55 | 158,015 | 542 | 19.40 | 30.88 | 8 |

Both orders reduced read time by about half and increased throughput
by 6.4% and 8.4%. Cache hits covered 60.8% and 60.3% of appends.
Both orders also increased commit time and worst block p99, by
8.93 ms in A and 1.54 ms in B for p99. All four trials verified SQL,
replay, log and ACK. Keep this experimental. The short trials missed
the tail criterion. Investigate how the queue mixes preceding
versions before selecting a sustained candidate.
