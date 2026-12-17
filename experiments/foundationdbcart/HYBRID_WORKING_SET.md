# Hold the request volume constant across more carts

The joined workload repeatedly writes 256 carts with a dedicated
serial writer per cart. That favors hot head reuse. Widen the set to
4,096 carts, retaining 256 concurrent clients. Each writer rotates
over 16 carts. Each cart stays on its original peer and has one
writer. Keep the same 32,768 creations, 32,768 appends per block,
commit settings, SQL projection, opaque command keys and drain.
The working set now has shorter histories and more active heads.
This changes both storage locality and the number of distinct keys
in a short interval. It does not model skew or a cart shared by
multiple users. Compare both orders with direct SQL verification,
per-stream reconstruction, FDB audit and all active final tokens.

Use the [read hint settings](HYBRID_HINT.md) with HYBRID_HINT=1,
HYBRID_COMPACT_SQL=1, HYBRID_SQL_STATS=1 and eight commands per packet.
Use 64 appends per cart for 4,096 carts or 1,024 per cart for 256.

```sh
export HYBRID_DURATION=medium
for carts in 4096 256 256 4096; do
  HYBRID_WORKING_SET=$carts ../../bin/fleet-lock bash hybrid.sh
done
```

A and D use 4,096 active carts. B and C use 256. Each block has
32,768 writes. Timing definitions match the read hint comparison.

| Trial | Hints | Packets | Extra attempts | Appends/s | Late/s | ACK/s | p95 | p99 | Read | Commit | Peak | Final |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| A (`raw/hybrid-shape-a.txt`) | 39246 | 40603 | 0 | 28872 | 27038 | 28871 | 19.32 | 27.75 | 2.11 | 4.99 | 24 | 18 |
| B (`raw/hybrid-shape-b.txt`) | 39100 | 40302 | 654 | 28341 | 26459 | 28340 | 19.90 | 30.29 | 2.29 | 4.99 | 10 | 7 |
| C (`raw/hybrid-shape-c.txt`) | 39452 | 40831 | 850 | 29538 | 28790 | 29538 | 17.26 | 23.88 | 1.97 | 4.96 | 8 | 1 |
| D (`raw/hybrid-shape-d.txt`) | 39182 | 40559 | 0 | 28841 | 27113 | 28841 | 19.16 | 33.24 | 2.11 | 4.98 | 83 | 1 |

All four runs passed the direct SQL scan, history checks, FDB audit
and final token checks. Pooled appends were 28,857/s across 4,096
carts and 28,927/s across 256. Late rates were 27,075/s and 27,576/s.
The order of the faster arm reversed. Rotating among carts gave the
hint more time to catch up. Extra attempts fell from 1,504 to zero,
but the mean read phase was nearly unchanged at 2.11 vs 2.13 ms.
The write rate did not depend strongly on this change in locality.

After drain, the four-shard audit took 77.15–77.19 s for 4,096 active
carts vs 24.23–24.24 s for 256. A page can include more distinct
stream directories. Both scans ran outside the timed writes. The
longer scan leaves little margin against the 90 s validity limit.
These results do not demonstrate continuous renewal at that scale.
