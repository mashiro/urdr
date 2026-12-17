# Compression over 7,169 decisions per active stream

Check whether the [short pressure result](HYBRID_PRESSURE.md) survives
a longer run. Use the default budget of 1,048,576 units per Gateway
so even the uncompressed control fits. The compressed arm uses the
same 512 words per promoted stream as the short trial. Its positive
rate should grow as active carts accumulate more commands, forcing
additional durable reads. Do not trade away exact replay for memory.
Measure the space in logical units, omitted lookups, last eight blocks,
number of blocks below 20,000/s, lag and tail latency. A faster short
run alone cannot justify changing the default.

Repeat the [56-block hint trial](HYBRID_HINT.md) with HYBRID_HINT=1,
HYBRID_COMPACT_SQL=1, HYBRID_SQL_STATS=1, 256 active carts, the default
packet limit of eight and HYBRID_DURATION=minute. Use fresh databases
for each arm. The control leaves HYBRID_PRESSURE unset. The compressed
arm sets HYBRID_PRESSURE=full-summary. Retain the original audit expiry,
all post-load checks and the live SQL replica. Query no additional
tables during writes. Use 32,768 creations followed by 1,835,008
appends per run, counting elapsed block time including gaps.

## First compressed run rejected

The first attempt (`raw/hybrid-summary-minute-incomplete.txt`) completed
54 append blocks before failing the timing gate in block 55. The
storage process read 619.3 MiB in that block, up from 25.7 MiB in
block 54. Only 32,670 of 32,768 timings were present. The group clock
excludes responses without a committed timestamp, including independent
fallback and some replay paths. This run cannot identify the path for
the missing 98 timings. The subsequent child EOF messages followed
the failed assertion. There is no final SQL proof, FDB audit or ACK
verification and no valid throughput result. Do not infer either
event loss or a verified successful replay from the timing counter.

The first eight blocks averaged 2.20 ms in the read phase and 4.84 ms
in commit. Blocks 41–48 averaged 5.21 and 6.04 ms respectively. The
peak of 29,056 outstanding rows at the end of block 36 had fallen to
16 by the end of block 48. These partial observations motivate
scheduling probable matches alongside the head read. They do not
establish that the filter caused the stall.

Keep the 56-block attempt above as failed. Run a separate matched
40-block diagnostic with HYBRID_DURATION=sustained, first uncompressed
and then compressed. This covers 5,121 decisions per active cart,
including its creation. Use the same assertions and expiry. The
shorter comparison cannot certify the longer target.

## Uncompressed run rejected

The uncompressed control (`raw/hybrid-control-minute-incomplete.txt`)
completed all 56 append blocks in 90.073 seconds of active writer time,
excluding gaps and creations. ACK stopped at 1,771,477 rows with
"log audit expired". The last block ended with 96,299 rows outstanding.
The final proof did not run. Retain the 90-second guard. A long run
with live delivery needs a way to validate new ranges while processing
the replica, or a separately measured audit renewal mechanism. The
previous [successful run](HYBRID_HINT.md) does not establish that the
same settings can sustain this rate across trials. Neither failed run
supports a comparison of completed throughput.

## Matched 40-block diagnostics

Each trial created 32,768 carts and appended 1,310,720 events with
256 active writers. Appends and ACKs per second use wall time including
block gaps. Late refers to blocks 33–40. Latencies are the highest
per-block percentiles in milliseconds. Below counts blocks taking more
than 1.6384 seconds. Read and commit are member-weighted mean milliseconds
for the last eight blocks.

| Index | Appends/s | Late/s | ACK/s | Below | p95 | p99 | Read | Commit | Peak lag | Final lag |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Uncompressed (`raw/hybrid-control-repeat40.txt`) | 21,182 | 19,661 | 21,181 | 11 | 28.56 | 69.94 | 4.43 | 6.39 | 23,146 | 54 |
| Compressed (`raw/hybrid-summary-repeat40.txt`) | 19,832 | 16,516 | 19,832 | 15 | 32.30 | 64.30 | 5.81 | 7.12 | 16,678 | 13 |

Each compressed peer reported 81,792 units across 16,384 streams.
The uncompressed work accounts for 671,744 decisions per peer, one
unit per confirmed decision, below the 1,048,576 cap. The logical
saving was 87.8%. These are budget units, not measured RSS. Skipped
lookups including creations fell from 1,341,033 to 1,325,562. Extra
append attempts fell from 3,785 to 3,445. Physical storage reads grew
from 248.3 to 306.6 MiB. A possible match can delay its entire packet.
The difference in skipped probes is not a direct false-positive count
because retries and individual attempts also differ.

In the control (`raw/hybrid-control-repeat40-pg.txt`) the four delivery
workers spent 5.711 seconds saving in block 34 over 1.752 seconds of
wall time. The logged WAL checkpoint began 2.13 seconds after the end
of that block. In the compressed trial (`raw/hybrid-summary-repeat40-pg.txt`)
lag fell to five at block 34, yet all six remaining blocks stayed
below 20,000/s. The single pair lost 6.4% overall and 16.0% late with
compression. Initial throughput also differed. Do not infer a causal
effect size or enable compression by default.

Both 40-block runs drained, verified all 1,343,488 SQL rows and
reconciled histories, the FDB log and final subscriber positions.
They do not reverse the failed 56-block results.
