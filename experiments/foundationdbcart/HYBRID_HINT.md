# Reuse the latest observed commit version for speculative writes

The packet still waits for the read version and the head values.
Reuse the last local commit version for up to 10 ms to start those
reads directly. The [FDB API](https://apple.github.io/foundationdb/api-c.html)
defines the leading eight stamp bytes as the database version. Apply
SetReadVersion before all reads, on the first attempt only. Store no
version on disk and share none across cells or database handles.
Do not enable this across a database replacement or restore. Restart
with cold processes. The time bound is an optimization only.

Only speculate inside a write group. Use regular conflict-tracked
reads for every head, including no-event outcomes. A conflicting
write since the hint forces a new attempt with a fresh read version.
If staging detects a stale expectation on a hinted attempt, retry the
whole group once on a fresh view before the usual individual fallback.
A replay from an older view is valid only because
outcomes are immutable. A group containing exclusively replays may
return without a write. Do not use this for state queries, delivery,
auditing or externally visible progress. Never publish a tentative
stamp or resolve an unknown commit from the hint.

Deliberately insert a peer rejection with unchanged stream version
after observing a commit. The transaction must retry and replay the
rejection instead of appending. Exercise a concurrent version change
and an unrelated valid cart in the same packet. Check stale hint
expiry and late responses. Test both orders with opaque IDs. Compare
mean packet read time, appends, affected retry counts, delivery and
tails. More contention on shared hot streams could erase any gain.

The initial run (`raw/hybrid-hint-incomplete.txt`) failed in the
first append block. Only 32,706 of 32,768 write timings were present.
A stale hint can predate a valid caller's preceding single write.
The old fallback then retried all members individually, dropping
the group timing. A separate test reproduced this with an intervening
peer write and two successful responses but no group commit time.
The fresh group retry above corrects this case. A second stale
expectation still falls back. The timing gate is unchanged. Reject
the original run and start both orders from fresh databases.

Use the [compact trial](HYBRID_COMPACT.md) with the same settings,
including HYBRID_COMPACT_SQL=1 and HYBRID_SQL_STATS=1. No durable
format changes are required. Revert by restarting without the flag.

```sh
export HYBRID_DURATION=medium
for hint in 1 0 0 1; do
  HYBRID_HINT=$hint ../../bin/fleet-lock bash hybrid.sh
done
```

If all four reconcile, run an independent 56-block screen using
HYBRID_DURATION=minute and HYBRID_HINT=1 to test the longer tail.
Keep the 90-second validity window. Compare every 32,768-call block
against 20,000/s and report the actual elapsed time. A single run
alone cannot establish a long-term improvement.

Hints and packets include creations across both gateway processes.
Only an eligible group can use a hint. The remaining columns cover
appends. Extra attempts count each affected packet member on retry.
Late covers the final four blocks. Wall rates include boundaries.
Latency is the largest block p95 and p99 in milliseconds. Read and
commit times are means in milliseconds weighted by packet members.
Peak and final pending counts are sampled before drain.

| Trial | Hints | Packets | Extra attempts | Appends/s | Late/s | ACK/s | p95 | p99 | Read | Commit | Peak | Final |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| A (`raw/hybrid-hint-a.txt`) | 39233 | 40426 | 1039 | 29344 | 27613 | 29343 | 18.35 | 23.53 | 2.05 | 4.94 | 34 | 14 |
| B (`raw/hybrid-hint-b.txt`) | 0 | 40321 | 0 | 27548 | 26283 | 27550 | 19.32 | 27.15 | 2.82 | 4.80 | 49 | 10 |
| C (`raw/hybrid-hint-c.txt`) | 0 | 40455 | 0 | 28360 | 26789 | 28360 | 20.17 | 33.27 | 2.76 | 4.66 | 24 | 3 |
| D (`raw/hybrid-hint-d.txt`) | 39304 | 40618 | 937 | 29841 | 28513 | 29841 | 17.58 | 22.52 | 1.99 | 4.88 | 10 | 10 |

All four passed direct SQL, history, audit and progress checks on
294,912 events each. Pooled throughput rose 5.9% from 27,948/s to
29,591/s. Late throughput rose from 26,534/s to 28,056/s. The read
phase fell from 2.79 to 2.02 ms despite 1,976 extra attempts per
524,288 appends (0.38%). Commit time grew from 4.73 to 4.91 ms.
Both orders improved peak block p95 and p99. Neither the low retry
rate nor the improvement is established under frequent peer writes.
Each stream had one writer and a stable peer. Trial A and D each
used a hint on about 97% of packets, including creations.

## 56 blocks

The longer run (`raw/hybrid-hint-minute.txt`) took 76.713 seconds for
1,835,008 appends after 32,768 creations. Wall throughput was 23,920/s
with 23,920 ACK/s. Each consecutive eight-block group ran at 28,223,
25,839, 24,800, 25,166, 22,063, 22,361 and 20,662/s. Four blocks fell
below 20,000/s. Block 51 was slowest at 17,506/s. The highest block
p95 and p99 were 38.15 and 70.38 ms. The packet members accumulated
5,609 extra attempts during appends (0.31%). Hints applied to 245,370
of 253,523 packets including creations. Physical storage process reads
increased from zero in the first eight blocks to 86.8 MiB in the last
eight. The member-weighted read phase rose from 2.11 to 3.88 ms and
commit rose from 5.14 to 6.47 ms while CPU usage fell from 4.39 to
3.99 cores within the five-CPU limit excluding PostgreSQL.

Block timestamps and SQL logs (`raw/hybrid-hint-minute-pg.txt`) show a
WAL checkpoint starting during block 36. Pending rows reached 12,281
in block 38 and 18,032 in block 42. The four workers spent 5.205 s
saving during 1.597 s of wall time in block 42. They acknowledged
14,989 rows then 45,056 in the following block. Lag returned to
eight by block 44. The final 37 drained in 4.057 ms. The [WAL
comparison](HYBRID_WAL.md) also found pauses without a checkpoint.
These observations do not isolate the cause. Direct SQL verification
covered 1,867,776 rows in 1.959 s after drain.

Mean cores by process during the first and last eight append blocks
come from CPU lines and exclude inter-block gaps. The driver includes
the load generator and delivery work. PostgreSQL is outside this group.

| Blocks | Driver | FDB storage | FDB transaction | Both joined Apps and Gateways | Cgroup |
|---|---:|---:|---:|---:|---:|
| 1–8 | 1.10 | 0.72 | 0.41 | 2.16 | 4.39 |
| 49–56 | 0.93 | 0.92 | 0.37 | 1.78 | 3.99 |

App and Gateway remain the largest combined CPU user. No measurement
separates their work within the joined process. Storage approaches
one core while both read and commit times grow. This does not prove
a single limiting resource. Test whether a larger request group can
amortize transaction work and whether the effect survives a broader
cart working set. This run did not overflow the per-peer decision
index or demonstrate continuous audit renewal.

All history checks, the 36.975 s post-load audit and final progress checks passed.
