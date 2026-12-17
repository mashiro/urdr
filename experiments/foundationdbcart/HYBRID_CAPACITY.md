# Concurrent proposals and live delivery

Follow [the local procedure](HYBRID.md) and use the
[committed-state proposal](HYBRID_WINDOWS.md) for both layouts.
The earlier workload had 16 concurrent commands and took about 2 ms
per request on average. At that latency, 20,000 commands/s would
need about 40 in flight. Check the capacity curve before assuming
the database has reached its limit.

Each independent run creates 32,768 carts with 16 writers. Four
successive blocks each add 128 items to each of 256 carts. Vary
the writer count from 16 to 128 in powers of two, then reverse
the order on the return runs. The stride divides the cart count,
so no two writers concurrently mutate the same cart. Layout order
remains 7, 11, 11, 7. Keep a single log shard and a single live
SQL copy worker. Compare the default HTTP client with the existing
writer transport configured for up to 256 idle connections. Do not
change the FDB memory, CPU or SQL limits. WRITERS lines identify
the block and its width. LAG is cumulative committed events minus
completed copy and ACK at that boundary, including earlier blocks.

```sh
export HYBRID_SWEEP=1 HYBRID_APP=1 HYBRID_BULK=1 HYBRID_RECENT=1 HYBRID_PROPOSE=all
HYBRID_POOL=0 ../../bin/fleet-lock bash hybrid.sh
HYBRID_POOL=1 ../../bin/fleet-lock bash hybrid.sh
```

These short closed-loop blocks identify bottlenecks. They cannot
establish a sustained rate. Report latency and backlog alongside
throughput. A backlog that grows across consecutive high-rate
intervals requires a separate delivery experiment before claiming
sustainable capacity. Reject runs with command, event, final SQL,
ACK or integrity failures.

## Sweep results

Pooled append commands/s across the two orders, one pair per
default (`raw/hybrid-sweep.txt`) and pooled (`raw/hybrid-sweep-pool.txt`)
transport. These runs preceded the copy timing instrumentation.

| Writers | Layout 7 default | Layout 7 pool | Layout 11 default | Layout 11 pool |
|---:|---:|---:|---:|---:|
| 16 | 7,292 | 7,228 | 7,006 | 7,006 |
| 32 | 10,358 | 10,257 | 10,012 | 10,561 |
| 64 | 13,167 | 13,617 | 12,551 | 13,313 |
| 128 | 14,327 | 13,982 | 14,772 | 14,990 |

The default layout 11 runs finished their 128-writer blocks with
24,946 and 19,645 events outstanding, versus 17 and 8 after the
16-writer blocks. At 128 writers p95 reached 15.1 and 13.8 ms.
Raising the idle connection limit only added 1.5% in aggregate on
layout 11 at that width. It did not prevent backlog growth. All
eight runs drained and passed the post-load checks.

## Holding 128 writers

With the exports above run
`HYBRID_SWEEP=hold HYBRID_POOL=1 ../../bin/fleet-lock bash hybrid.sh`.
Keep 16 writers for creation, then append at 128 for four blocks.
COPYTIME columns after the run ID are interval number (0 create,
1–4 append, 5 drain), elapsed microseconds, Pull microseconds, SQL
save including recent cache update in microseconds, ACK microseconds,
grants completed and rows acknowledged. Split work that straddles a
boundary by elapsed time. Include empty Pull calls. Count rows at
successful ACK completion only. Require the sum to match the entire
workload. These are wall times and include contention for CPU. No
separate queries or audits run during the load.

Single-shard results (`raw/hybrid-hold.txt`) for the four append
blocks combined. ACK/s counts only rows acknowledged during the
blocks. The drain interval follows the final write.

| Layout | Append/s | ACK/s | Outstanding | Drain (s) | Pull | Save | ACK |
|---|---:|---:|---:|---:|---:|---:|---:|
| 7 | 14,744 | 6,475 | 73,476 | 2.51 | 67% | 13% | 21% |
| 11 | 14,446 | 5,842 | 78,037 | 2.81 | 70% | 12% | 18% |
| 11 | 15,327 | 6,151 | 78,455 | 2.81 | 69% | 13% | 19% |
| 7 | 14,536 | 6,044 | 76,540 | 2.62 | 69% | 13% | 19% |

All four showed a rising backlog every block. Most time under
load was in Pull. After load, layout 11 drained at about 28,000
rows/s, making the idle drain rate a poor indicator of capacity
during writes. The SQL step includes serialization and cache work.
Percentages are rounded independently.

## Independent copy workers

Try four shards with a single subscription. Hold the copy width
at 256 records per grant and the configuration above constant.
Run one, four, four, one copy workers with layout 11 throughout.
The hypothesis is that independent Pull and ACK transactions will
overlap enough to increase ACK throughput while writing. Require
a lower final backlog in both orders and check whether additional
workers slow foreground writes. A reduction caused only by slower
writes does not qualify. Workers share the SQL pool and subscriber.
Each shard still has at most one active grant and each worker still
commits SQL before ACK. The first error cancels the other workers.
Wait for all of them before checking SQL, Passed and the source log.
COPYTIME is summed across workers and can exceed wall time. LANES
reports shard count and copy workers.

```sh
HYBRID_LANES=1 HYBRID_SWEEP=hold HYBRID_POOL=1 ../../bin/fleet-lock bash hybrid.sh
```

Discard the first four-shard series. Its last run completed 163,840
events on the copy worker but only 163,584 were accounted for by the
timing intervals. The worker measured elapsed time from an origin
slightly later than the parent. Reconstructing its finish from the
parent origin excluded the last grant. Use the actual completion
timestamp after joining every worker. Keep exact reconciliation
mandatory. The preceding single-worker series used a common origin.

Repeated series (`raw/hybrid-lanes-fixed.txt`), with all four runs
passing the complete reconciliation checks.

| Workers | Append/s | ACK/s during append | Outstanding | Drain (ms) |
|---:|---:|---:|---:|---:|
| 1 | 15,453 | 6,207 | 78,407 | 2,697 |
| 4 | 14,078 | 14,022 | 464 | 37 |
| 4 | 14,740 | 14,685 | 409 | 28 |
| 1 | 15,931 | 6,080 | 81,028 | 2,763 |

The four-worker runs had boundary backlogs of 119, 681, 618, 464
and 480, 262, 48, 409. Across those runs, append throughput was
14,402/s versus 15,688/s with a single worker (−8.2%). Live ACK
throughput was 14,346/s versus 6,145/s (+133%). The additional
workers consumed some foreground capacity but also increased
actual delivery. Per-block command p95 ranged from 13.0 to 18.0 ms
and p99 from 15.9 to 30.3 ms for four workers. Use this configuration
for the next write-path comparison. Each append period was only
about nine seconds. This does not establish sustained 20,000/s,
availability across machines or operation beyond the audit lifetime.
