# Reusing only the newest packet members

[Four queues](HYBRID_STRIPES.md) saved reads but broke up packets.
Keep one queue. When every stream has a recent confirmed event
head, pin the greatest of their database versions. Use the cached
body and an explicit read conflict only at this exact version.
Read every older head normally at the pinned version, since another
writer may have changed it before that cut. Test a peer rejection
between versions, retry behavior, expiry and reconciliation.

Screen HYBRID_MIXED_HEAD=1 against the uniform-only cache with
HYBRID_HEAD_CACHE=1 and HYBRID_MODEL=binary. Repeat the eight-block
comparison in both orders. Reject a gain in cache hits without
repeatable improvements in wall throughput and tails. This cannot
resolve an expired audit. Preserve all gates and the cold fallback.

## Matched short trials

Rates cover 262,144 appends. Read and commit are member-weighted
milliseconds. The p95 and p99 columns report the highest block
values in milliseconds. Peak counts pending events at block ends.

| Mode | Appends/s | ACK/s | Read | Commit | Cached | Extra attempts | p95 | p99 | Peak |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Mixed A (`raw/hybrid-model-medium-binary-mixedA.txt`) | 29,042 | 29,044 | 0.99 | 5.75 | 195,605 | 1,386 | 20.16 | 28.63 | 28 |
| Uniform A (`raw/hybrid-model-medium-binary-uniformA.txt`) | 30,919 | 30,920 | 1.04 | 5.31 | 152,647 | 737 | 22.83 | 53.34 | 20 |
| Uniform B (`raw/hybrid-model-medium-binary-uniformB.txt`) | 28,225 | 28,225 | 1.22 | 5.68 | 146,286 | 638 | 28.62 | 50.86 | 46 |
| Mixed B (`raw/hybrid-model-medium-binary-mixedB.txt`) | 30,719 | 30,719 | 0.95 | 5.46 | 197,429 | 1,085 | 17.34 | 26.38 | 14 |

Both orders increased hits and reduced read time and worst p99.
Extra member attempts rose by 88% and 70%. Mixed throughput fell
6.1% in A and rose 8.8% in B. Reject as a default. The timing
variation on this host is larger than the apparent pooled gain.
All four trials passed SQL, replay, log and ACK verification.
