# Sustained writes through the shared cart

The [cached head comparison](HYBRID_CACHED_HEAD.md) missed its short
tail gate. Retain the unmodified single-queue binary configuration
without cached heads as the baseline. Run it first for 56 blocks of
32,768 AddItem appends each on the shared cart. Use HYBRID_DURATION=minute
with the [codec trial settings](HYBRID_CODEC.md). Keep all 256 active
carts, three SKUs, live SQL writes, 90-second audit expiry and the
post-load gates. No concurrent diagnostic queries.

Compare a separate run with HYBRID_HEAD_CACHE=1 as a diagnostic
for growing FDB read cost. Do not promote it on mean rate. Count
blocks below 20,000/s, last eight blocks, slowest block, worst p95
and p99, retries, peak and remaining lag, drain and durable ACKs.
Preserve a failed run as evidence. Report successful rates only
after all checks. A single pair cannot establish repeatability.

## First matched pair

Each row covers 1,835,008 appends after 32,768 initial calls.
Wall time spans all 56 blocks. Late covers the last eight. Below
counts blocks under 20,000/s. Tail columns use the highest block
percentiles in ms. Lag is pending events sampled at block ends.

| Arm | Seconds | Appends/s | ACK/s | Late/s | Slowest/s | Below | p95 | p99 | Peak lag | Final lag | Drain ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Base (`raw/hybrid-model-minute-binary-baseline.txt`) | 78.044 | 23,512 | 23,512 | 19,671 | 18,007 | 8 | 28.80 | 49.75 | 28,536 | 20 | 6.00 |

Base passed all integrity checks. Its eight-block rates were 30,700,
25,931, 24,131, 23,653, 20,944, 22,587 and 19,671/s. Member-weighted
FDB read time rose from 2.14 to 4.32 ms and commit from 4.52 to
6.63 ms between the first and last groups. Five of the last eight
blocks missed 20,000/s. The worst block was 36.

The cached run (`raw/hybrid-model-minute-binary-head-failed.txt`)
failed. All 56 blocks returned, but only 1,765,136 of the 1,867,776
initial and append events had been acknowledged. The 90-second
audit expired and the ACK gate stopped progress. The two killed
children appear after the ACK failure during teardown. No final
SQL or replay proof ran. Exclude this run from successful throughput
comparisons. Across returned appends, read time was 2.37 ms versus
3.32 in base, but commit was 7.25 ms versus 5.72 and joined CPU
was 94.6 versus 81.5 microseconds per call. This single failure
cannot assign causality to the cache. Keep the default unchanged.
The one-time audit prevents an indefinite delivery test regardless
of throughput. A production design needs renewal under load.
