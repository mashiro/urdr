# Request group width on joined gateways

A group currently holds up to eight validated commands before dispatch.
Double the limit while keeping the collection window at 250 microseconds.
This may amortize the FoundationDB network and transaction work. A
wider group can also delay release, enlarge the conflict footprint and
make one stale proposal more expensive. Never group duplicate streams,
cross a cell boundary, change event ordinals or raise the byte limit.
Keep each external request unary and independently idempotent.

Exercise the new limit and one beyond it, check the 16 final ordinals at
the stream endpoints for 16 two-event requests, replay through a
different gateway and reconcile the log. Retain the original tests
for duplicate streams, invalid requests and stale proposals. Count
the actual packets and affected members, wall throughput, lag and
latency in both orders. Reject an improvement that adds sustained
backlog or puts more work on a single hot stream.

Use the [read hint settings](HYBRID_HINT.md) including HYBRID_HINT=1,
HYBRID_COMPACT_SQL=1 and HYBRID_SQL_STATS=1. Run on fresh databases.

```sh
export HYBRID_DURATION=medium
for wider in 1 0 0 1; do
  HYBRID_WIDER=$wider ../../bin/fleet-lock bash hybrid.sh
done
```

A and D allow 16 requests. B and C retain eight. Definitions of each
timing and count match the [previous comparison](HYBRID_HINT.md).
Check the number of submitted packets against 294,912 requests. Only
distinct streams sharing a store can enter a group. Retry counts refer
to affected members, not independent FDB transactions.

| Trial | Hints | Packets | Extra attempts | Appends/s | Late/s | ACK/s | p95 | p99 | Read | Commit | Peak | Final |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| A (`raw/hybrid-wider-a.txt`) | 25134 | 26302 | 1331 | 26963 | 25769 | 26963 | 22.07 | 34.91 | 2.48 | 4.85 | 25 | 1 |
| B (`raw/hybrid-wider-b.txt`) | 39165 | 40407 | 1001 | 29812 | 28534 | 29810 | 17.74 | 23.80 | 1.98 | 4.87 | 24 | 24 |
| C (`raw/hybrid-wider-c.txt`) | 39224 | 40464 | 703 | 28901 | 27180 | 28898 | 19.58 | 28.20 | 2.08 | 5.04 | 23 | 23 |
| D (`raw/hybrid-wider-d.txt`) | 24948 | 25965 | 1468 | 29942 | 27922 | 29940 | 18.35 | 25.09 | 1.88 | 4.78 | 22 | 22 |

All four runs passed SQL verification, replay, audit and progress
checks for 294,912 events each. The higher limit cut the packet count
from 80,871 to 52,267 across the pair, moving from 7.29 to 11.28
commands per packet. Extra attempts rose from 1,704 to 2,799. The
throughput comparison reversed across orders. Pooled appends fell
3.3% from 29,350/s to 28,375/s. Late throughput fell from 27,841/s
to 26,802/s. Peak lag remained small. Retain eight for subsequent
tests. Fewer packets alone did not predict higher throughput.
