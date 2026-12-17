# Add a second independent shop under scheduled arrivals

The [previous split](HYBRID_CELLS.md) kept aggregate CPU and memory
constant. Here each shop keeps one joined App and Gateway, two log
shards and two delivery workers, 128 active carts, 2.5 CPUs and 2 GiB
for the driver, service and FDB, plus 0.75 CPU and 450 MiB for SQL.
Each has its own FDB database, SQL replica, command IDs and ACKs.
A second shop doubles the allocated resources inside one shared VM.
It does not double hardware or test network partitions.

Use the [paced workload](HYBRID_PACE.md) with HYBRID_MODEL=binary
and no optional head cache. For HYBRID_DURATION=extended run these
on fresh databases under one fleet-lock per topology.

| HYBRID_PACE | HYBRID_CELLS | Arrivals per second |
|---|---:|---|
| solo | 1 | 10,500 |
| pair | 2 | 10,500 per shop |
| hot | 2 | 15,750 on the left and 10,500 on the right |

The hot shop offers the same work in less time. Compare the right
shop against its paired control over the overlapping interval. Check
the left actually accumulates a queue. A shop falling behind does
not establish isolation. Require all receipts, histories, audits and
ACKs on each side. Use earliest start through latest end for combined
rates. Check scheduled p99, lag and seconds under 10,000 per shop.
The offer caps any observed speedup. Repeat balanced runs for 40
blocks before claiming sustained service. Keep the 90-second expiry.

## First 16-block screen

The initial trials used physically separate databases inside the
VM but the same test name as source label. No positions crossed
databases. These results cannot demonstrate foreign token rejection.
Each shop handled 16,384 initial requests plus 262,144 appends.
The worst p99 per block is in ms. Queue is the maximum scheduled
but unfinished count at one-second boundaries. Lag is the largest
pending SQL delivery count at block boundaries. Below counts full
local seconds under 10,000 appends.

| Shop | Appends/s | Late/s | Below | Worst RPC p99 | Worst scheduled p99 | Queue | Lag |
|---|---:|---:|---:|---:|---:|---:|---:|
| Solo (`raw/hybrid-scale-extended-solo-0.txt`) | 10,498 | 10,498 | 0/24 | 37.19 | 70.41 | 233 | 271 |
| Balanced left (`raw/hybrid-scale-extended-pair-0.txt`) | 10,475 | 10,457 | 3/25 | 41.74 | 333.61 | 2,795 | 270 |
| Balanced right (`raw/hybrid-scale-extended-pair-1.txt`) | 10,483 | 10,472 | 2/25 | 42.52 | 313.01 | 2,717 | 282 |
| Overloaded left (`raw/hybrid-scale-extended-hot-0.txt`) | 12,781 | 12,719 | 1/20 | 35.12 | 3,851.14 | 48,324 | 176 |
| Neighbor right (`raw/hybrid-scale-extended-hot-1.txt`) | 10,499 | 10,586 | 1/24 | 50.97 | 204.64 | 2,080 | 370 |

All five runs reconciled 278,528 rows per shop and passed replay,
log and progress checks. The balanced pair completed 20,941/s
combined over 25.04 seconds, 1.995 times solo at double the offer.
Scheduled tails grew. This measures the ability to serve a specific
load. The trial cannot determine maximum scaling efficiency.

The overloaded left finished in 20.51 seconds, 4.46 seconds before
the right. The right completed 199,507 requests during seconds
[1,20) of its own clock versus 199,516 with a balanced neighbor.
Both intervals fit within the overlap. In both cases one of those
seconds fell below 10,000. The right maintained throughput in this
sample, though its worst RPC p99 rose by 8.45 ms over the full run.
Neither shared-host interference nor failure isolation can be ruled
out by similar averages.

## Source and restart gates

Assign each shop a distinct domain and source before the 40-block
comparison. TestHybridIsolation deliberately places both domains
on one FDB database with one SQL destination. Kill the left joined
process after its first confirmed AddItem. While it is down, require
64 successful writes, SQL copies and ACK progress on the right
using the same cart and first command ID. Restart the left, retry
the first command, compare its original token and append the next
event. Verify each source rejects the other's token as invalid.
This tests process loss after commit. It does not test a database
failure or lost machine. The numeric shop suffix is confined to
fresh trial databases. Real deployments need durable unique source
identities that also distinguish replacements.

## Forty blocks per shop

Run the pair first and solo second. Each shop has 16,384 initial
events plus 655,360 appends, all with the shared three-SKU cart
handler. Each full local second is measured relative to that
shop's append start. Starts differed by 95.1 ms, so local counts
cannot prove a shared one-second minimum.

| Shop | Appends/s | Late/s | Below | Min/s | Worst RPC p99 | Worst scheduled p99 | Queue | Lag |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Left (`raw/hybrid-scale-sustained-pair-0.txt`) | 10,499 | 10,512 | 1/62 | 9,668 | 35.39 | 162.17 | 909 | 515 |
| Right (`raw/hybrid-scale-sustained-pair-1.txt`) | 10,499 | 10,501 | 0/62 | 10,055 | 34.62 | 161.20 | 504 | 662 |
| Solo (`raw/hybrid-scale-sustained-solo-0.txt`) | 10,499 | 10,500 | 2/62 | 9,239 | 49.80 | 149.93 | 1,402 | 2,556 |

The pair reached 20,965/s overall and 20,842/s in the final eight
blocks using the enclosing intervals across both shops. It delivered
1.997 times the offered-load-limited solo rate. After 62 seconds on
their own clocks, 170 and 94 scheduled commands had yet to return.
The last 220 and 234 pending deliveries drained in 7.51 and 11.98 ms.
All three runs verified every SQL row and response, rebuilt histories
and passed log and ACK checks with distinct source labels. The
process-loss test passed in each race suite. This does not establish
availability under host loss, network failure or a stale routing table.
