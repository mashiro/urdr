# Shorter keys on the synchronous write path

The [cache trial](HEAD_CACHE.md) did not serve current reads.
[Embedding an outcome](FIRST_OUTCOME.md) saved a mutation but had to
move it later. Test a different cost shared by first and later appends.
Keep all five mutations and both copies of each event. Reduce only
the prefix repeated in each key.

## Layout and checks

In a disposable copy apply [the patch](raw/short-keys.patch) with
`patch -p1 -F0` from this directory. Use a fresh database for each
run. The head-probe layout now binds as 9, so opening a layout 7
domain fails. The original layout and source registry remain in the
same transaction and require matching domain, source, type and shard
count. The data tuple starts with integer 9 and the full domain name.
A numeric family tag follows. Counter, head, history, lane, log and
outcome use 0 through 5 in that order. Keep the original suffixes
including shard, stream, command ID, stream version and stamp where
applicable. The layout binding already identifies a single source per
domain. Never reuse that name for a new source.

For shop and shop-1, the three original components take 21 bytes.
The replacement takes eight. The counter tag takes one byte, the
other tags two. Compared with the five original family names, a
one-event command saves 21 + 17 + 20 + 16 + 20 = 94 key bytes.
The versionstamped payloads and read conflict checks are unchanged.
Shorter keys alone do not split a hot stream or add fault isolation.
To change an existing cell would require a write fence and verified
key rewrite, preserving source, positions, outcomes, checkpoints and
in-flight work. No migration or owner move is included.

TestStampedShortKeys first failed on the old counter prefix. Check
the new prefix for every family and decode histories with embedded
zero and multibyte IDs. Reject unknown tags. Apply the patch to
the uninstrumented experiment for the race suite. Run the stamped
tests on a fresh single RocksDB with two FDB processes. All 37
passed, including first-decision races, retries, damage detection
and ACK during renewal. An earlier run using a timing overlay failed
the two renewal timing checks because it used an older pause formula.
Use that overlay only for paired measurements with deferred delivery.

## Measurement

Repeat the [HalfStep configuration](COMMIT_RETURN.md) with the
[deferred driver](CONNECTION_FILL.md#additem-without-concurrent-delivery).
Apply the key patch to every instrumented binary copy for Short,
including the seeder, writer, reader, collector and frozen verifier.
Keep the same 90 ms storage commit interval, 320 HTTP connections,
five CPUs and 5 GiB. No diagnostic queries, subscription or projection
during offers. Each run uses six 50 s stages of fresh carts at 8,192/s.
Score the last 40 s of each stage. Include warmup for errors and slow
dispatch. Drain all 2,457,600 new events afterward.

Compare HalfStep C with Short A, then Short B with HalfStep D. Require
at least 10% fewer mutation bytes, lower mean handler latency and lower
worst stage p99 in both orders. Reject errors, missing outcomes, slow
dispatch, sampled retries or over 10% longer drain or frozen verification.
Stop on correctness failure. Examine compaction through shutdown.

Estimate bytes per offer from the difference in cumulative storage
MutationBytes between the first and last samples within offers, divided
by elapsed seconds and 8,192. This includes brief gaps between stages.
It measures logical mutations. Sum RocksDB CompactWriteBytes separately
for reports ending during offers and after offers. These are five-second
intervals and the last one can be partial.

## Results

| Run | Bytes/offer | Minimum HTTP/s | Worst p95 / p99 ms | Mean handler / head ms | Drain s | Frozen s | Compaction MiB during / after |
|---|---:|---:|---:|---:|---:|---:|---:|
| HalfStep C | 561.44 | 8,191.48 | 14.53 / 22.13 | 3.58 / 1.25 | 48.41 | 5.17 | 1,651 / 311 |
| Short A | 467.73 | 8,191.53 | 10.79 / 51.15 | 2.97 / 1.06 | 41.92 | 4.46 | 1,309 / 261 |
| Short B | 467.89 | 8,191.20 | 10.17 / 20.75 | 2.94 / 1.05 | 40.89 | 4.57 | 1,310 / 260 |
| HalfStep D | 561.99 | 8,191.00 | 10.53 / 22.17 | 3.06 / 1.03 | 43.93 | 5.12 | 1,646 / 315 |

Both comparisons saved about 94 mutation bytes per offer (17%) and
20% of reported compaction output through shutdown. Flush output
during offers rose from about 813 to 832 MiB. At the last sample
during offers each run had two active compactions. Estimated pending
bytes fell from 323–324 to 263–264 MiB and reached zero by the final
report in all four. No RocksDB stall time was reported.

Mean handler time fell 17% and 4%. Head after version did not improve
in the reverse pair. The worst stage p99 more than doubled in Short A,
so keep this layout experimental. In that run stages two and three
had p99 of 51.15 and 30.47 ms. The others were below 17 ms. Fewer
bytes did not consistently prevent queueing. A fixed offer at this
rate cannot establish a higher saturation point.

Each run completed with no slow dispatch, HTTP errors, duplicate
projection inputs or retries in 61,440 scored samples. All verified
2,523,136 events, receipts and ACKs, 5,046,272 units and a complete
frozen scan. In D one unrelated sync probe ended 268 µs before its
start on the VM wall clock. Omit sync duration analysis. D started
after a disk space preflight initially declined to launch it. C was
the earlier control before the separate cache trial.

Data (`raw/short-keys-local.jsonl`) gives warm and scored summaries,
stage sums in the [cache trial format](HEAD_CACHE.md), settlement
and scan results. First and last give relative µs, cumulative mutation
bytes and mutation count. During and post give report count, compaction
and flush bytes, stall µs and the last pending bytes and active count.
Exclude rolled copies of metrics. Cross-check all timing sums with
the four ten-second WRITES groups per stage.

[Diagnostic writes](TRACE_WRITES.md) follows the Short A bursts and
compares both key layouts with guest discard timing.
