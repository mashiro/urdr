# Acknowledge and reserve in one commit

With the [decision index](HYBRID_DECISION_INDEX.md), live delivery
can lag while the HTTP client keeps writing. The SQL replica stores
a page before ACK. Keep that boundary. In the same FDB transaction
that validates the current grant and advances the durable checkpoint,
reserve the next available page on this shard. Return it only after
commit. When caught up, resume normal discovery. Use one outstanding
grant per worker and the same record and byte limits. The public
Ack method continues to release the lane without reserving a page.

The next page is unacknowledged. A worker losing its reply must
allow the active grant to expire. A replacement repeats exactly that
page. An expired ticket or broken suffix aborts the transaction, so a
previous SQL effect may be seen again. The replica must remain
idempotent. A commit with an unknown outcome requires inspecting
durable progress. No atomic commit across SQL and FDB is implied.
A hot shard may retain a worker while busy. Do not enable this
scheduling policy for fewer workers than shards. Other cells continue
to use their own stores, workers and leases. No key migration is needed.

Use the decision index settings including HYBRID_DECISION_INDEX=1
and HYBRID_ASSIGNED=0. Compare in both orders. Reduce peak and final
lag without losing sustained throughput. Total ACK phase time now
includes reserving the next page. Compare complete cycles, latency
and acknowledged rows rather than the isolated ACK phase.

```sh
for advance in 1 0 0 1; do
  HYBRID_ADVANCE=$advance ../../bin/fleet-lock bash hybrid.sh
done
```

The table uses wall time including block boundaries. Late covers
the last four of eight append blocks. p95 and p99 are the highest
per-block values. Read and commit are mean times weighted by packet
members. MiB counts storage-process physical reads during appends.
Lag is the number of unacknowledged events at the final boundary.

| Trial | Advance | Appends/s | Late/s | ACK/s | p95 ms | p99 ms | Read ms | Commit ms | MiB | Lag |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| A (`raw/hybrid-advance-a.txt`) | yes | 26674 | 25063 | 26668 | 19.48 | 28.71 | 2.98 | 4.90 | 0.00 | 59 |
| B (`raw/hybrid-advance-b.txt`) | no | 28325 | 27167 | 27628 | 17.78 | 26.94 | 2.78 | 4.58 | 0.00 | 6459 |
| C (`raw/hybrid-advance-c.txt`) | no | 28050 | 26526 | 27516 | 20.25 | 36.64 | 2.85 | 4.54 | 0.00 | 4991 |
| D (`raw/hybrid-advance-d.txt`) | yes | 28178 | 26764 | 28177 | 18.65 | 23.39 | 2.87 | 4.54 | 0.00 | 21 |

All four reconciled 294,912 events each without write retries.
Pooled appends fell from 28,187/s to 27,406/s (2.8%) and late
throughput fell from 26,843/s to 25,885/s. Both comparisons reduced
final lag to under 60 and peak lag to at most 74 at the measured
block boundaries. The two controls peaked at 8,725 and 5,292.
The combined operation acknowledged 5,226 smaller pages vs 2,037
in the controls. Pooled ACKs were 27,402/s vs 27,572/s. Retain the
option for the long screen because it kept SQL close to the writers.
Throughput and latency did not improve consistently across orders.

## Longer test

Use HYBRID_DURATION=minute after the short comparison. This workload
has 56 blocks of 32,768 appends, enough for a minute at 30,000/s.
The duration is measured, never assumed. Count 32,768 creations
separately. Keep all 256 writers, active SQL replication, both peers
and the same 90-second fence. Validate after drain with the joined
audit. No audit scan overlaps writes. Reject a run that fails after
the timed interval. Check every block against 20,000/s, peak lag,
lag recovery and tail latency. Each peer gets 933,888 commands.
This remains within the membership limit. It cannot prove performance
after eviction or under frequent reassignment.

The 56-block run (`raw/hybrid-advance-minute.txt`) passed all checks
on 1,867,776 events. Creation took 4.236 seconds. The next 1,835,008
unary HTTP calls took 79.140 seconds (23,187/s), including boundaries.
Pooled ACKs were also 23,187/s. Both peers together avoided 1,860,387
outcome probes. There were no write retries. The highest block p95
and p99 were 26.25 and 65.54 ms. Block 41 fell to 19,152/s. The other
55 blocks exceeded 20,000/s. Rates per eight successive blocks were
28,312, 24,037, 23,500, 23,133, 22,280, 21,191 and 21,223/s.

The short trial understated the risk of long pauses in the live copy.
The maximum observed lag rose to 32,718 rows in block 39, fell to 40
in block 41 and ended at two, which drained in 8.6 ms. During block
34 the four workers spent a combined 4.99 seconds in save over 1.35
seconds of wall time. This phase includes SQL and updating recent
events. Only 4,864 rows reached ACK. Block 38 had 4.57 worker-seconds
in save over 1.26 seconds with 6,027 ACKs.

Container timestamps and checkpoint messages (`raw/hybrid-advance-minute-pg.txt`)
place both pauses during the first WAL checkpoint. It ended near
the end of block 39. The next checkpoint started in block 40.
PostgreSQL warned about intervals of 24 and 23 seconds. This is
correlation only. No inspection queries ran during writes. The
next comparison should vary the WAL checkpoint trigger and keep
durability, SQL schema, write volume and CPU quotas unchanged.
