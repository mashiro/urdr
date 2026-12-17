# FDB storage loop samples

Follow the [leader procedure](LEADER_TIME.md) without pinning. Add
`--knob_run_loop_profiling_interval 0.005` only to the storage
server. Keep the stock yield threshold. Capture Net2RunLoopTrace,
StartingRunLoopProfilingThread, RunLoopBlocked, RunLoopProfilingSetupFailed
and Net2RunLoopProfilerOverflow in the exit dump. Check that the
storage and transaction servers report 5 and 125 ms respectively.
As before, submit independent AddItem commands at 8,192/s in six
50 s stages, score the last 40 s of each, and defer delivery and
database checks until the offers have finished.

Use the [7.4.8 arm64 release](https://github.com/apple/foundationdb/releases/tag/7.4.8).
The installed server and fdbserver.debug.aarch64 both have ELF
build ID `25d6f9494bd9beabb5e54d50ca2afeb35987492f`. SHA-256:

```
b273a576772d630c85265fc3551826ffde5f5ebb6164bea66991be2f60bd8fdb  fdbserver
04b3615a568d66892265d04f69a4e8e675d45599d078d8df5750e42665b85200  fdbserver.debug.aarch64
```

For port 4500 take the first 300 s from the first STAGE including
warmup and stage gaps. Use TraceTime in Net2RunLoopTrace, since
Time can reflect an earlier iteration. Deduplicate executable
addresses in Trace, omitting shared library addresses. Resolve
one address per line with `addr2line -f -C -e fdbserver.debug.aarch64`
on Linux. Count a stack once if any function begins with
`changeDurableVersion(`. The [profiler](https://github.com/apple/foundationdb/blob/3ce230b69616/flow/Platform.actor.cpp#L3956-L4024)
checks for a stalled or saturated loop and backs off. These counts
do not estimate CPU shares. A shorter uninterrupted task may also
disappear from the sample even if total work stays constant.

## Hypothesis

At 90 ms, 2,304 of 2,931 stacks contained that function. Across
five groups without guest discards, six of ten stacks in the first
50 ms contained it, versus three of four one second earlier and
three of three one second later. The two groups with discards had
four such hits among six onset stacks. This frequent activity
cannot alone explain rare stalls. After the engine commits,
[FDB searches its in-memory tree](https://github.com/apple/foundationdb/blob/3ce230b69616/fdbserver/storageserver.actor.cpp#L7734-L7775)
for each mutation and removes entries that have become durable.
A set can require a second search. Test whether doing less of this
work at once helps read latency.

Compare 90 ms then 45 ms with only `--knob_storage_commit_interval`
changed. Require lower median MutationBytes per UpdateStorageCommitStats
event, fewer stacks with changeDurableVersion, lower mean Head after
Version, lower worst stage p95 and p99 and fewer scored samples of
at least 30 ms. Allow up to 10% more sync calls, mean handler time
and drain time. Reject errors, sampled retries, slow dispatch or
incomplete checks. Require a reverse pair before adoption.

## Results

Run Prof A, Tiny A, Tiny B, Prof B in that order. Exclude Prof B
from performance comparisons due to slow dispatch. Repeat that arm
once as Prof C. Compare Tiny B with C. Counts cover the first 300 s
for the profiler and syncs. Slow counts use 61,440 scored samples
per run. Each percentile is the worst of six scored HTTP windows.

| Run | Interval ms | Median bytes | Hits / stacks | All syncs / WAL | Head ms | Handler ms | Slow | p95 / p99 ms | Drain s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Prof A | 90 | 3656640 | 2304 / 2931 | 204294 / 3329 | 1.114 | 3.139 | 269 | 11.25 / 72.99 | 48.79 |
| Tiny A | 45 | 1829696 | 611 / 1362 | 204351 / 6638 | 0.992 | 3.076 | 238 | 10.21 / 37.14 | 45.96 |
| Tiny B | 45 | 1829656 | 278 / 699 | 208474 / 6642 | 0.818 | 2.666 | 185 | 7.71 / 62.83 | 44.16 |
| Prof B excluded | 90 | 3657650 | 2984 / 4140 | 188245 / 3316 | 2.157 | 5.493 | 3411 | 2352.73 / 2550.58 | 48.02 |
| Prof C | 90 | 3657614 | 2316 / 2935 | 205140 / 3327 | 1.096 | 3.084 | 250 | 10.60 / 43.29 | 45.55 |

Reject the change. Mean Head after Version fell 11% and 25%, and
slow counts fell 12% and 26%. Worst p99 improved in A but rose 45%
in the reverse comparison. Storage leader runtime rose from 144.3 to
154.9 s and from 143.7 to 145.2 s. Smaller commits split the work
without saving CPU. WAL syncs roughly doubled. In all four valid
runs a group around 249 s overlapped at least 1.2 GB of guest
discard. Those groups averaged 29.6–42.5 ms waiting for a connection
after dispatch. This association does not establish a single cause.
The minimum scored rate across valid runs was 8,190.6/s. This fixed
offer test cannot establish higher maximum throughput.

Prof B had 11,049 slow dispatches in stage five and 200 in stage
six. At 247.813 s, a sampled 2,750 ms response included 462 ms to
dispatch, another 2,250 ms to acquire a connection and 30 ms inside
the handler. Over the dispatch interval the storage and transaction
leaders accumulated 205 and 80 ms of CPU, respectively. The longest
gap between probes there was 21 ms. Both processes made progress
during that delay. Charging the entire response to FDB would be
misleading.

All five trials completed without HTTP errors or sampled retries.
Each verified 2,523,136 durable events, SQL receipts and ACKs,
5,046,272 units and the frozen scan. No production setting changed.

Data (`raw/run-loop-local.jsonl`) extends the [leader rows](LEADER_TIME.md).
Profile gives the first stage epoch in µs, [stacks, hits], matching
addresses, group offsets in µs, and group start followed by the same
counts in half-open 50 ms windows at those offsets. Commits gives
count, median, p95, p99 and maximum mutation bytes. Sync gives all
successful traced syncs starting in the interval and the subset on
.log files. Prof B incidents include the two groups over 1,000 slow
samples, all sampled due times in each range counted as n, dispatch
delays of at least 50 ms, peak dispatch sample as relative due µs
followed by [the timing fields](HEAD_CACHE.md), and leader deltas
across each group and the peak dispatch delay.

[Delayed SST reclamation](RECLAMATION.md) tests whether the large guest discard follows file release.
