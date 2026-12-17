# Outcome key locality

Each packet reads one mutable head and one command outcome per stream.
The latter key is normally absent but its search can still touch old
storage pages. To isolate locality without a cache or a weaker replay
contract, compare (stream ID, command ID) with (command ID, stream ID).
The same transaction still checks the full pair and the payload digest.
This changes neither the log nor the application API. It only changes
the location of the outcome row within the cell.

The HTTP workload sends decimal command IDs on each cart. This makes
commands from different carts cluster near each other in the second
layout. Random UUIDs may lose that benefit and ordered IDs can concentrate
writes on a single storage range as capacity grows. This is a diagnostic
screen. A general recommendation needs measurements with uncorrelated
keys too. One busy stream still serializes on its own head. A lost
cell still requires restoration of its complete durable data. Moving to
this layout requires rekeying and verifying all outcomes offline, then
switching to the new domain. Retain the old domain for rollback.

Run the joined comparison with shared workers. Compare late throughput,
physical reads, commit and read time, latency, and ACK progress. Require
a consistent late gain across both run orders before longer trials.

Use the exports from [the joined run](HYBRID_JOINED.md) with
HYBRID_JOINED=1. Layout 13 is distinct from layout 12. Both use
eight-entry heads and are incompatible with the other's outcomes.

```sh
for order in 1 0 0 1; do
  HYBRID_COMMAND_FIRST=$order ../../bin/fleet-lock bash hybrid.sh
done
```

The table uses wall time including block boundaries. Late covers
the last four of eight append blocks. p95 and p99 are the highest
per-block values. Read and commit are mean times weighted by packet
members. MiB counts storage-process physical reads during appends.
Lag is the number of unacknowledged events at the final boundary.

| Trial | Command first | Appends/s | Late/s | ACK/s | p95 ms | p99 ms | Read ms | Commit ms | MiB | Lag |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| A (`raw/hybrid-order-a.txt`) | true | 23622 | 22896 | 23577 | 18.62 | 27.46 | 4.08 | 5.09 | 0.57 | 505 |
| B (`raw/hybrid-order-b.txt`) | false | 21372 | 19902 | 21333 | 25.49 | 34.90 | 4.96 | 5.25 | 6.75 | 489 |
| C (`raw/hybrid-order-c.txt`) | false | 22101 | 21287 | 22102 | 19.07 | 26.14 | 4.72 | 5.10 | 6.71 | 1 |
| D (`raw/hybrid-order-d.txt`) | true | 24057 | 23117 | 24038 | 19.22 | 25.42 | 4.05 | 4.92 | 0.56 | 206 |

All four runs reconciled 294,912 events each without write retries.
Pooled appends rose from 21,731 to 23,838/s (+9.7%). The late rate
rose from 20,571 to 23,006/s (+11.8%). Both orders reduced physical
reads and mean read time. Peak lag was 1,018 and 2,504 for command
first versus 1,225 and 703 for stream first. All drained successfully.
The largest p95 was slightly higher in D than C. Keep both layouts
experimental. Repeat with HYBRID_DURATION=sustained and
HYBRID_COMMAND_FIRST=1 to compare with the joined hold. Report
the full rate, slow blocks, final eight, and live copy backlog.

## Sustained HTTP writes

The longer run (`raw/hybrid-order-hold.txt`) reconciled 1,343,488
events. After 32,768 creations at 6,782/s, 1,310,720 unary AddItem
calls took 62.889 seconds including block boundaries. The pooled
rate was 20,842/s versus 16,219/s on the earlier [joined hold](HYBRID_JOINED.md)
(+28.5%). This is one sequential comparison on a shared host. The
creation rate was lower than the earlier 7,883/s. ACKs averaged
20,842/s, lag peaked at 3,366 and the last 12 events drained in
10 ms. No write retried. Physical storage reads fell from 268 to
132 MiB. The largest block p95 and p99 were 24.27 and 38.68 ms.

With block boundaries included, 14 of 40 blocks were below 20,000/s.
The slowest ran at 17,742/s. The final eight pooled 18,864/s.
The mean passed the target for over a minute but the rate still
declined. The following groups exclude the small gaps between write
blocks for consistency with the earlier instrumentation.

| Blocks | Appends/s | Read ms | Commit ms | Storage cores | Storage read MiB | Storage write MiB |
|---|---:|---:|---:|---:|---:|---:|
| 1–8 | 23160 | 4.19 | 5.15 | 0.95 | 1 | 130 |
| 9–16 | 21791 | 4.54 | 5.48 | 1.06 | 18 | 224 |
| 17–24 | 21140 | 4.69 | 5.58 | 1.17 | 29 | 247 |
| 25–32 | 19885 | 4.94 | 6.01 | 1.20 | 37 | 256 |
| 33–40 | 18887 | 5.00 | 6.48 | 1.25 | 48 | 263 |

The larger late increase is now in the commit phase. Test compact
durable keys and reduced mutation volume separately from command ID
order. Do not infer a general improvement for random keys.
