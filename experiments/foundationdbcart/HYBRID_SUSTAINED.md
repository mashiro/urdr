# Sustained packet screen

Follow [the packet comparison](HYBRID_PACKET.md) with both options
enabled and HYBRID_DURATION=sustained. Extend to 40 blocks of 32,768
appends (5,120 per active cart) after 32,768 creations. This is
65.536 seconds at 20,000 appends/s. Compare pooled throughput, late
blocks, errors, latency and progress of the live SQL copy. Report
creation separately. Require a minute of successful appends at or
above 20,000/s and check each block for deterioration. Do not infer
steady state from a short burst.

Retain the original 90-second delivery fence. Long sequential
verification at the previous per-event cost would expire that fence
before final token checks. Only after all writes, drain and rebuild,
scan the four independent shards concurrently. Publish one renewal
after all four pass, dated from the beginning of the scan. Never run
the scan during writes. If even one fails or the fence expires, the
run fails. Leave ordinary audit scheduling unchanged.

The first trial's storage reads and CPU rose as the history grew.
Repeat with FDB_WHOLE_KEY=1 to test negative command ID lookups
against the same history. Require a faster final eight blocks, lower
read cost and no latency or lag regression before repeating in reverse
order. Neither trial changes durability or caches. Use the exports
from the extended screen with the following overrides.

```sh
export HYBRID_PACKET=1 HYBRID_VECTOR=1 HYBRID_SMALL_HEAD=1
export HYBRID_DURATION=sustained
FDB_WHOLE_KEY=0 ../../bin/fleet-lock bash hybrid.sh
FDB_WHOLE_KEY=1 ../../bin/fleet-lock bash hybrid.sh
```

## Default filter

Each group covers 262,144 successful appends. Latencies are the
largest per-block percentiles. Mean read includes obtaining an FDB
read version and waiting for the group's point reads. Storage CPU
is average cores consumed by the FDB storage process. Storage I/O
uses Linux process bytes in MiB. Lag is the final number pending.

| Blocks | Appends/s | p95 ms | p99 ms | Read ms | Commit ms | Storage CPU | Read MiB | Write MiB | Lag |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1–8 | 25,007 | 18.33 | 28.55 | 4.56 | 4.81 | 1.08 | 6 | 124 | 70 |
| 9–16 | 22,481 | 19.70 | 26.59 | 5.43 | 5.03 | 1.28 | 30 | 223 | 963 |
| 17–24 | 20,369 | 23.97 | 30.47 | 6.31 | 5.29 | 1.43 | 40 | 251 | 702 |
| 25–32 | 20,197 | 25.11 | 45.22 | 6.26 | 5.45 | 1.56 | 47 | 255 | 447 |
| 33–40 | 19,314 | 23.88 | 41.73 | 6.49 | 5.70 | 1.69 | 54 | 262 | 198 |

Trial A (`raw/hybrid-sustained-a.txt`) passed all checks for 1,343,488
commands. The initial 32,768 AddItem calls on fresh streams achieved
7,603/s with 16 writers. With 256 writers the next 1,310,720 appends
took 61.566 seconds of timed work (21,290/s), or 61.643 seconds
including block boundaries (21,263/s), with 21,260 ACKs/s during that
interval. The remaining 198 events drained in 6.4 ms. The peak
observed backlog was 2,482. The full log check took 27.45 seconds.

Eight blocks fell below 20,000/s. No FDB transaction retried, no
cgroup period was throttled and total CPU averaged 3.66 of five
cores. The two Gateways together averaged 1.29 cores during appends.
Read waits rose more than commit waits while storage consumed more
CPU, read more data and wrote more data. These counters do not
separate lookup work from compaction. The one-minute mean passes
the numerical threshold on this closed-loop workload. The declining
tail prevents claiming a stable 20,000/s floor. The generated cart
command runs in the driver process with real Connect calls to two
Gateways. This excludes an external HTTP client calling the app,
replication across machines, shared hot carts and mixed queries.

## Whole-key filter

Trial B (`raw/hybrid-sustained-b.txt`) passed all checks on 1,343,488 commands and confirmed the setting in both OPTIONS files. It averaged
18,691 appends/s including boundaries, with 18,680 ACKs/s. Blocks
1–8 averaged 21,596/s. The last eight averaged 16,982/s with mean
read time of 7.61 ms and mean commit time of 6.38 ms. Thirty-two
blocks fell below 20,000/s. No transaction retried. Storage read
211 MiB versus 177 MiB in A. The largest block p95 and p99 were
33.16 and 54.09 ms.

In block 30, 8,605 rows reached ACK. The four workers spent 5.61
worker-seconds in the save phase during 1.75 seconds of wall time,
including SQL and the recent-cache update. Lag climbed from 3,031
to 27,194, then fell to 426 by block 34. The last 751 rows drained
in 19 ms. The phase counters localize the stall but cannot identify
its cause. With slower initial blocks as well as slower late blocks,
one pair cannot isolate a filter effect. The setting failed the
predeclared screen and stays off.
