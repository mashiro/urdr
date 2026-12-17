# Follow-up on first writes

Use [the compact configuration](SATURATION.md) in a new block after
the regression suite. Hold the shared lock, admit only after a quiet
minute, and retain the runtime pressure stops. Keep the first-write
proposal, grants, audits and 50 s offer. Probe 2,048, 2,304, 2,560,
2,816 and 3,072 fresh carts/s. Stop increasing at a failed audit, HTTP
failure, growing backlog, less than 99% in-window HTTP or ACK rate or
over 1% dispatches more than 50 ms late. Flag every late dispatch.

Use a clean rate for paired comparisons, with reversed order. Keep
only changes that improve both orders consistently beyond noise.
Check throughput, p95, p99, CPU and outstanding work. Treat differences
below 5% in resource use and 10% in tails as noise unless independently
reproduced. Never accept a skipped request or weakened validation. After
each improvement revisit what is limiting throughput. Look for multiple
independent changes without a repeatable gain before concluding.

## Candidate before comparison

Pull currently issues snapshot reads for eight shard counters and eight
lanes before checking even the first result. At high uniform load most
shards have work. Try two shards first, extend to eight on a miss, and
probe the rest on the second miss. Keep the audit fence, cursor rotation,
tracked lane and page reads, grant rules and full scan on a miss. Small
or sparse populations may pay an extra round trip. Test wraparound,
small shard counts, idle scans and real delivery through the last shard.
Predict at least 15% fewer FDB reads in both orders. Measure the added
round trip via HTTP and ACK tails where available, and report whether
the reduction translates to lower CPU or shorter queues.

The initial 2,048/s probe reached 2,047.53 HTTP/s and 2,025.74 ACK/s,
98.91% of offer. Stop escalation per plan. No failed request or growing
backlog. All 167,936 records reconciled after 215 ms of drain. Compare
staged and ordinary probes at 1,792/s in A B B A order. Check whether
the largest stalls coincide with the recurring full log audit.

## Cache test before comparison

The final 2,048/s sample reports 73,821,500 stored bytes with a
64 MiB cache. This does not imply the hot set has that size or that
there were cache misses. FDB reports zero disk operation counters on
this Docker filesystem. Its last sampled storage queue maximum rose
to 809. The final 10 s HTTP p99 reached 177 ms, whereas the last
background scan finished near second 25. The audit cannot by itself
explain all late stalls.

Change only FDB cache memory from 64 to 192 MiB to cover the reported
157,470,032 bytes of used KV store space. Keep the other compact limits
and the original eight-shard prefetch. Use 2,048/s in A B B A order.
Require all audit checks as before, lower p95 and p99 by at least
10% in both orders and at least 99% ACK/s for each larger-cache arm.
Report the fourth 10 s p99, memory pressure and sample queue maxima.
Keep the existing pressure and space stops. Do not raise load during
this comparison.

The second staged setup stopped on VM full memory PSI 5.55% before
offering any commands. Retain the partial setup separately. Re-admit
only after cooling and a fresh quiet minute for the reverse pair.

## Results

Per-run samples (`raw/plateau-local.jsonl`) follow the definitions in
[SATURATION](SATURATION.md). Reads are differences in cluster operation
counters. Opens/k counts network namespace active opens per thousand
offered requests over the in-window CPU sample interval. Audit s is
the approximate last audit completion relative to the start of warmup,
from one-second timestamps. The final column splits the measured
40 seconds into four successive HTTP p99s in milliseconds. The
controller measures ACK progress once per second and does not measure
individual event ACK percentiles.

| Run | HTTP/s | ACK/s | p95 ms | p99 ms | Slow | Peak | Drain s | Starts | Reads | Conflicts | CPU | FDB | GWs | Busy | Opens/k | Audit s | p99 by 10 s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| proposal-2048 | 2047.53 | 2025.74 | 21.61 | 98.34 | 0 | 1096 | 0.21 | 102863 | 486729 | 2 | 2.02 | 0.66 | 0.74 | 0.86 | 29.59 | 24.93 | 18/98/67/177 |
| eightA-1792 | 1790.48 | 1791.95 | 14.39 | 33.26 | 0 | 819 | 0.42 | 97581 | 509114 | 3 | 1.86 | 0.6 | 0.7 | 0.79 | 2.95 | 25.37 | 23/51/26/43 |
| twoA-1792 | 1791.43 | 1788.87 | 25.39 | 53.67 | 0 | 1387 | 0.22 | 94270 | 348155 | 2 | 1.93 | 0.65 | 0.7 | 0.81 | 7.97 | 24.87 | 30/46/52/76 |
| twoC-1792 | 1791.68 | 1790.05 | 13.09 | 30.24 | 3 | 616 | 0.21 | 100302 | 376333 | 4 | 1.9 | 0.61 | 0.7 | 0.84 | 7.25 | 25.32 | 15/63/35/21 |
| eightC-1792 | 1791.9 | 1795.23 | 10.24 | 18.78 | 0 | 588 | 0.21 | 99483 | 527581 | 1 | 1.91 | 0.61 | 0.72 | 0.75 | 0.41 | 23.87 | 15/20/13/26 |

Two-shard probing cut reads by 31.6% and 28.7%. Both p95 and p99
increased in both orders, with three slow dispatches in twoC. CPU
did not consistently improve. Keep the eight-shard window. A smaller
read count is compatible with a longer critical path when the first
pair misses. This comparison does not isolate individual RPC timing.

## Writer concurrency plan

At 2,048/s the first two cache trials showed 18–20 active TCP opens
per thousand offers and p99 above 70 ms in both runs. Test a limit of
32 connections per Gateway in the private writer pool. This allows
about 31 ms of mean in-flight service at 2,048/s across two balanced
Gateways. Arrivals and deadlines remain unchanged, so waiting in the
App counts toward latency. Preserve the 64 idle connection setting
and do not cap the generator. Use the original compact cache, eight
probes, A B B A at 2,048/s. Require p95 and p99 to fall at least 10%
in both pairs, no errors, no slow dispatch, full audits and both
rates at least 99% of offer. Network namespace opens include other
processes. The mechanism may cut server overload or simply move the
queue upstream.

## Cache results

| Run | HTTP/s | ACK/s | p95 ms | p99 ms | Slow | Peak | Drain s | Starts | Reads | Conflicts | CPU | FDB | GWs | Busy | Opens/k | Audit s | p99 by 10 s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| smallA-2048 | 2046.95 | 2050.77 | 23.71 | 70.13 | 0 | 767 | 0.42 | 104246 | 501196 | 2 | 2.19 | 0.72 | 0.8 | 0.85 | 20.15 | 25.82 | 35/98/35/91 |
| largeA-2048 | 2047.88 | 2048.13 | 27.91 | 82.61 | 0 | 1054 | 0.21 | 107226 | 529161 | 4 | 1.91 | 0.61 | 0.71 | 0.81 | 18.04 | 24.12 | 26/70/83/108 |
| largeB-2048 | 2047.88 | 2045.56 | 27.89 | 53 | 0 | 1095 | 0.21 | 106350 | 520667 | 2 | 1.99 | 0.63 | 0.74 | 0.78 | 8.27 | 24.85 | 47/78/41/47 |
| smallB-2048 | 2047.85 | 2029.48 | 55.81 | 133.15 | 0 | 3638 | 0.42 | 91936 | 381569 | 4 | 2.76 | 0.84 | 1.02 | 0.95 | 57.99 | 29.53 | 50/102/112/176 |

The 192 MiB cache reduced observed CPU by 13% and 28%. In the first
pair both latency percentiles rose about 18%, in the second both fell
at least 50%. The final 10 s p99 rose from 91 to 108 ms in the first
pair and fell from 176 to 47 ms in the second. Peak full memory PSI in
run order was 0.58%, 2.14%, 1.40%, 0.45%. The highest sampled storage
query queues were 273, 391, 282 and 461. The last control was unusually
expensive across CPU, connection opens, queue depth and response time.
The latency rule failed. Keep cache size separate from the next test.

## Reproduction

Use the host lock, cached images and prerequisites in SATURATION.md.
Build with `bash stamped.sh build` and `bash first-write.sh`. Run
`bash owner-test.sh` for the probe checks. Keep the same flags throughout.

```sh
export FDB_SAMPLE=1 FDB_PULL_WINDOW=1 FDB_SQL_SET=1
export FDB_SUBSCRIBER_WORKERS=2 FDB_WRITER_POOL=1 FDB_PULL_GATE=1
export FDB_COMPACT=1 FDB_FIRST_WRITE=1
python3 -B -c 'import rotation; rotation.watch()'
RATE=2048 bash stamped.sh stamped-built
```

Use a fresh quiet minute before each block and a new log per command.
Keep other optional switches unset. In each pair the control omits
the switch. Reverse the order for the second pair.

| Block | Rate | Treatment variable | Control |
|---|---:|---|---|
| Probe | 1792 | FDB_STAGED=1 | eight |
| Cache | 2048 | FDB_LARGE_CACHE=1 | small |
| Pool | 2048 | FDB_WRITER_LIMIT=1 | free |

Every invocation has fresh databases. The compact settings, tests and
opt-ins only affect this private experiment. No change to store.Store,
the public Connect contract, stream versions or the persistent format.

## Writer concurrency results

| Run | HTTP/s | ACK/s | p95 ms | p99 ms | Slow | Peak | Drain s | Starts | Reads | Conflicts | CPU | FDB | GWs | Busy | Opens/k | Audit s | p99 by 10 s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| freeA-2048 | 2047.8 | 2047.03 | 17.11 | 57.75 | 0 | 786 | 0.41 | 103250 | 489885 | 4 | 2.07 | 0.67 | 0.77 | 0.86 | 8.58 | 25.57 | 15/37/28/101 |
| capA-2048 | 2047.03 | 2042.35 | 33.77 | 83.86 | 0 | 1198 | 0.43 | 100932 | 468145 | 1 | 2.38 | 0.77 | 0.87 | 0.89 | 9.96 | 26.87 | 30/98/107/78 |
| capB-2048 | 2047.73 | 2045.31 | 38.71 | 82.46 | 0 | 1501 | 0.41 | 94452 | 404674 | 5 | 2.58 | 0.82 | 0.95 | 0.93 | 10.27 | 28.13 | 24/103/74/76 |
| freeB-2048 | 2047.85 | 2045.84 | 44.09 | 95.77 | 0 | 1484 | 0.41 | 97622 | 436376 | 1 | 2.59 | 0.81 | 0.96 | 0.94 | 35.03 | 28.38 | 43/103/111/83 |

The connection limit increased p95 and p99 in the first pair, then
reduced both in the second pair. Active opens changed in opposite
directions too. Do not adopt the limit.

## Confirmation plan

All eight 2,048/s runs in the two comparisons, including four fresh
controls, cleared the rate gates and had no slow dispatch. Use an
independent block to check the selected configuration after the three
changes failed the latency criteria. Retain the initial failure in
the data. Require another clean 2,048/s before raising the rate in
steps of 256/s, stopping at the first slow dispatch, any earlier stop
condition or 2,816/s. Use the compact first-write control with all three
additional switches off. This is a check of delivered rates, not a
claim that the latency distribution is stationary.

## Confirmation and reuse hypothesis

| Run | HTTP/s | ACK/s | p95 ms | p99 ms | Slow | Peak | Drain s | Starts | Reads | Conflicts | CPU | FDB | GWs | Busy | Opens/k | Audit s | p99 by 10 s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| confirm-2048 | 2047.5 | 2037.26 | 21.87 | 65.16 | 0 | 787 | 0.22 | 103567 | 492381 | 2 | 2.21 | 0.72 | 0.82 | 0.86 | 17.43 | 25.14 | 17/71/60/77 |
| confirm-2304 | 2303.7 | 2296.74 | 45.22 | 107.83 | 0 | 1118 | 0.21 | 109301 | 475726 | 4 | 2.42 | 0.76 | 0.9 | 0.91 | 60.54 | 26.27 | 36/76/104/175 |

At 2,560/s the VM pressure stop fired at 6.43% full memory PSI.
At 39,009 ms the latest backlog was 16,427 events. Network namespace
active opens rose by 4,787 in the preceding five-second CPU interval.
No completed audit, latency or successful rate is reported for this arm.
Do not repeat the overloaded run. Test idle reuse at 2,304/s instead.
Keep arrivals, deadlines and active connections unrestricted. Raise the
idle limit from 64 to 256 per private Gateway transport and from 128
to 512 at the generator. Compare A B B A. Require at least 50% fewer
opens per request, 10% lower p95 and p99 and both throughputs within
1% of offer or better in both pairs, with no slow dispatch or errors.

## Audit pacing plan

In reuseB the audit finished near second 31 when unacknowledged work
peaked at 4,668. From seconds 35 to 40 there were 4,006 active opens
and the third measured 10 s p99 exceeded one second. The coincidence
suggests testing storage competition. Keep the same full history checks,
90 s fence from scan start, fatal mismatch behavior and 30 s pause
after each scan. Add a 5 ms pause after every verified page, including
the final partial page. This extends each complete scan and shifts
its timing. Measure completed scan counts and timing. Require three
scans, no errors or slow arrivals, at least 99% HTTP and ACK rates and
10% lower p95 and p99 in both orders at 2,304/s. Also report peak
unacknowledged work. Use A B B A, with prior switches disabled.

## Idle reuse results

| Run | HTTP/s | ACK/s | p95 ms | p99 ms | Slow | Peak | Drain s | Starts | Reads | Conflicts | CPU | FDB | GWs | Busy | Opens/k | Audit s | p99 by 10 s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| idleA-2304 | 2303.85 | 2306.56 | 32.63 | 84.02 | 0 | 1446 | 0.21 | 105852 | 441664 | 3 | 2.08 | 0.65 | 0.77 | 0.85 | 31.67 | 26.46 | 68/58/109/73 |
| reuseA-2304 | 2303.85 | 2300.58 | 35.64 | 138.39 | 0 | 2149 | 0.22 | 105997 | 443049 | 4 | 2.15 | 0.68 | 0.8 | 0.87 | 10.32 | 26.58 | 33/177/100/196 |
| reuseB-2304 | 2303.8 | 2310.85 | 176.58 | 1035.81 | 0 | 4668 | 0.21 | 101821 | 407118 | 3 | 2.76 | 0.82 | 1 | 0.93 | 54.86 | 31.02 | 43/110/1239/127 |
| idleB-2304 | 2303.82 | 2310.57 | 48.36 | 105.93 | 0 | 3325 | 0.41 | 101170 | 398064 | 4 | 2.5 | 0.75 | 0.93 | 0.91 | 53.2 | 29.15 | 53/79/117/128 |

Use FDB_REUSE=1 for reuse and unset for idle. The higher idle limit
reduced active opens by 67% in the first pair, then increased them by
3% in the second. Both pairs increased HTTP p95, p99 and unacknowledged
work. Reject this setting. The extreme p99 in reuseB is retained.

## Paced scan results

| Run | HTTP/s | ACK/s | p95 ms | p99 ms | Slow | Peak | Drain s | Starts | Reads | Conflicts | CPU | FDB | GWs | Busy | Opens/k | Audit s | p99 by 10 s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| burstA-2304 | 2297.03 | 2297.81 | 24.35 | 82.1 | 0 | 1542 | 0.22 | 106959 | 452393 | 3 | 2.07 | 0.65 | 0.77 | 0.82 | 29.1 | 27.01 | 22/128/71/92 |
| paceA-2304 | 2303.68 | 2291.62 | 44.34 | 98.62 | 0 | 2586 | 0.21 | 101288 | 410232 | 2 | 2.54 | 0.77 | 0.94 | 0.83 | 41.6 | 35.78 | 66/58/94/127 |
| paceB-2304 | 2303.75 | 2288.64 | 51.35 | 104.54 | 0 | 2621 | 0.42 | 102503 | 421686 | 5 | 2.67 | 0.81 | 0.98 | 0.85 | 47.14 | 35.94 | 51/82/180/91 |
| burstB-2304 | 2303.8 | 2309.92 | 50.35 | 127.78 | 175 | 1875 | 0.41 | 103888 | 423147 | 5 | 2.63 | 0.82 | 0.98 | 0.93 | 55.23 | 27.31 | 40/140/158/108 |

Use FDB_PACE=1 for pace and unset for burst. All four runs completed
three scans. The last scan finished about nine seconds later with
pacing. Both paced trials had higher p95 and peak unacknowledged work.
Only the second pair improved p99. Keep the original scanner. The
race-enabled test checks a 256-record page and a final single record.
Deleting that last history copy must stop delivery on the other Gateway.

## Decision and bounds

The last repeatable HTTP improvement remains the first-write proposal
on fresh carts. The five subsequent changes above failed to produce
another repeatable end-to-end gain across ten paired comparisons.
Keep them off. This is a local tuning plateau for this workload. Tail
latency still varies, and there is no estimate of an absolute maximum.

Across all nine 2,304/s trials the in-window HTTP range was 2,297.03
to 2,303.85/s and ACK was 2,288.64 to 2,310.85/s. The offer caps
completion throughput. The five unchanged controls at this rate
(confirm, idle A and B, burst A and B) had median HTTP 2,303.80/s,
ACK 2,306.56/s, p95 45.22 ms and p99 105.93 ms. The p95 range was
24.35–50.35 ms, p99 82.10–127.78 ms. Idle B had 191 slow dispatches
during warmup. Burst B had 175 during measurement. Two C at 1,792/s
had three during measurement. These were the only slow dispatches.
Do not use the maximum tested offer as a latency SLO.

The 23 completed runs offered 2,419,200 commands including warmup.
1,935,360 were scheduled in measurement windows. All were successful,
with no skips. Final SQL receipts, durable outcomes and ACKs matched
3,926,528 events including 65,536 seed events per run. No completed
run showed growing backlog. The partial setup (`raw/plateau-staged-partial.log`)
and partial overload (`raw/plateau-2560-partial.log`) are excluded.
They have no final audit. These are local controller samples and checks,
with no OTel sampling or DuckDB query. Single-process unreplicated FDB
and loopback networking cannot predict multi-machine saturation.
