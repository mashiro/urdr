# Higher direct AddItem rates

[Recovery windows](QUEUE_VOLUME.md) briefly completed more requests
than the fixed 8,192/s offer. Test whether that throughput persists.
Use independent first writes via HTTP and the direct FDB client.
This isolates the write path. Delivery starts after all offers and
all replies. A single-replica VM cannot measure distributed capacity.

## Procedure

Follow [Leader](LEADER_TIME.md) unpinned with the same two processes,
five CPU quota, 5 GiB, RocksDB, 90 ms storage interval and 320 HTTP
connections. Keep all timeouts, syncs, event copies and outcome
checks. In the disposable [deferred collector](CONNECTION_FILL.md#additem-without-concurrent-delivery)
apply [the limit patch](raw/ramp.patch) with `patch -p1 -F0`.
In the trial copy of stamped.sh allow five digits per direct-built
rate instead of four and change its rate bound to 12288. Keep the
six-stage loop. The new test first failed for missing validRamp.
Run TestRampBounds, TestStampedRangeAudit, TestStampedRangeTail and
TestOneShotFixture with the race detector on fresh RocksDB before
load. Higher rates must still fit the 24-bit cart ID space.

Each schedule offers 2,457,600 new commands after 65,536 seeds.
Run six 50 s stages, scoring the final 40 s of each. The driver
reopens connections between stages. Use these SYSTEM_RATES lists.

- Ramp uses 4096,6144,8192,8192,10240,12288.
- Plateau uses 6144,10240,10240,10240,6144,6144.
- Quick repeats Ramp with 45 ms storage commits, as in the
  [loop trial](RUN_LOOP.md), without fast profiling.

For this diagnostic require 99% in-window completion, scored HTTP
p99 under 100 ms, no errors, skips, late dispatches or sampled
retries and full post-load verification. A failed run cannot qualify
any rate for deployment. The driver uses a three-second timeout.
It reports HTTP and transport failures together. Do not interpret
the rate after collapse as the maximum service rate.

## Ramp and plateau

| Run | Target/s | In-window/s | p95 / p99 ms | Errors | Slow dispatch |
|---|---:|---:|---:|---:|---:|
| Ramp | 4,096 | 4095.83 | 4.23 / 7.95 | 0 | 0 |
| | 6,144 | 6143.85 | 6.03 / 9.16 | 0 | 0 |
| | 8,192 | 8191.60 | 9.87 / 14.76 | 0 | 0 |
| | 8,192 | 8191.60 | 9.36 / 12.85 | 0 | 0 |
| | 10,240 | 10238.68 | 27.60 / 94.50 | 0 | 0 |
| | 12,288 | 2971.88 | 3104.24 / 3224.67 | 365,132 | 108,651 |
| Plateau | 10,240 | 10239.20 | 19.63 / 140.68 | 0 | 0 |
| | 10,240 | 10239.23 | 15.66 / 23.47 | 0 | 0 |
| | 10,240 | 10238.08 | 16.50 / 22.68 | 0 | 0 |

Plateau delivered the offered rate closely across the three
consecutive high stages. The first missed the p99 gate. All six
stages completed with no errors, slow dispatch or sampled retries.
The deferred drain took 44.31 s. All 2,523,136 events, SQL receipts
and ACKs, 5,046,272 units and the independent frozen scan checked out.

Ramp failed. Of 365,132 error responses, 123,503 commands had durable
outcomes and 241,629 were missing after error. All 2,158,004 successes
including seeds were confirmed. SQL verified 2,281,507 receipts and
4,563,014 units. Final committed and acknowledged counts both reached
2,281,507. The collector rejected the incomplete workload, so the
later frozen scan did not run.

At 12,288/s, 320 connections allow 26.04 ms average occupancy each
at full utilization. This includes more than handler time alone.
During second 9–10, handler time averaged 26.7 ms and acquisition
after dispatch 198.4 ms. During 11–12 the means were 28.4 and 440.0
ms, with 0.5 ms mean dispatch. The first invalid timing sample was
about 14 s in. The increase in connection wait preceded widespread
request failures. TCP active opens rose from 1,625 to 147,260 by
the end of the stage. Later timings omit invalid samples and cannot
represent all requests. The initial bottleneck is visible before
the driver itself becomes late.

## Smaller storage updates

Retest the 45 ms interval at the higher rates. Hypothesize that
shorter cleanup bursts reduce connection occupancy enough to avoid
collapse. After Quick A, halve the interval again to 22.5 ms for
Tick, then repeat Quick unchanged. Keep the same gates. Tick uses
`--knob_storage_commit_interval 0.0225`. No artificial sync delays.

| Run | At 10,240/s p99 ms | At 12,288/s in-window/s | p95 / p99 ms at 12,288 | Errors | Slow dispatch | WAL syncs in first 300 s |
|---|---:|---:|---:|---:|---:|---:|
| Ramp | 94.50 | 2971.88 | 3104.24 / 3224.67 | 365,132 | 108,651 | 3,323 |
| Quick A | 17.50 | 12266.85 | 141.82 / 180.56 | 0 | 0 | 6,610 |
| Tick | 15.25 | 12183.85 | 346.68 / 498.18 | 0 | 0 | 13,103 |
| Quick B | 20.80 | 8455.43 | 2994.60 / 3078.68 | 144,732 | 34,497 | 6,608 |

Quick A and Tick each verified all 2,523,136 events, receipts and
ACKs and 5,046,272 units with a complete frozen scan. Both missed
the p99 gate. Quick B confirmed 2,378,404 successes including seeds
and found 48,872 durable commands among errors. Another 95,860 were
missing after error. Both final ACK checks matched 2,427,276
committed events, also verified as SQL receipts with 4,854,552
units. The incomplete workload failed before a frozen scan.
Neither failed run lost a confirmed success. The different amounts
of completed work preclude treating the sync counts as a per-command
cost comparison.

At 10,240/s both Quick trials had zero errors, mean handler times
of 4.03 and 4.12 ms and mean connection waits of 14 and 26 µs. At
12,288/s even Quick A saw 5,116 of 15,360 scored samples take at
least 30 ms. The first completion did not reproduce. Keep current
defaults. Each rate arrives at a different database size, and the
highest rate always runs last. Repeated high stages with a clean
settlement are needed to qualify sustained operation.

Data (`raw/ramp-local.jsonl`) stores the stage offset in µs, warm,
scored and four ten-second reports, successful responses by second
including a final overflow bucket and [timing sums](HEAD_CACHE.md)
across valid scored samples. Cross-check all nine sums against WRITES
and every scheduled sample against the one-in-32 spacing. Retry and
slow count valid samples with extra attempts and at least 30 ms
respectively. Seconds gives total and valid samples, summed µs for
dispatch, connection wait, handler, Head after Version, staging and
commit, then storage and transaction leader runtime and CPU wait
in µs and throttle count. Threads uses the [leader format](LEADER_TIME.md).
CPU gives relative µs, active opens, retransmits, cgroup usage µs,
periods and throttles, then process ticks in the trial script's role
order. Sync counts successful traced calls, storage WAL calls and
queue calls starting in the scored stage or the first 300 s overall.
Closed, drain, visits, passes, SQL, durable, final and scan retain
the [deferred verification](CONNECTION_FILL.md) including failures.

[Connection limits and first-write layouts](RAMP_PRESSURE.md) follow up on Quick.
