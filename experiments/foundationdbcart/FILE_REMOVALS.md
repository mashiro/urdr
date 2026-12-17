# Which files disappear before a large discard?

Follow up on the [guest discard observations](TRACE_WRITES.md).
Distinguish time inside file removal calls from later device work.
Record successful regular-file removals in the two fdbserver processes.
Test whether changing when RocksDB compacts changes when the large
discards and request delays occur.

## Reproduction

Use the [local sync setup](LOG_SYNC.md#local-probes). Apply
[the removal patch](raw/local-removal.patch) after the local sync
patch with `patch -p1 -F0` in a disposable copy. Build as before.
Run `sh raw/removal-test.sh` beside sync.so in a fresh container.
The sync-only library initially produced no removal records. Under
/tmp/data create, write seven bytes, fsync and close a regular file.
Repeat with unlink, directory-relative unlinkat and remove. Check
ENOENT on a second unlink each time. Do the same outside both tracked
directories. Require three sync records and exactly three removal
records for the expected file with size seven. Do not reuse the test
container for a trial.

Export /dev/shm/removals at exit beside /dev/shm/syncs. Each removal
line gives start and end realtime ns around the call, logical bytes,
allocated bytes (st_blocks times 512) and path. File status is read
before timing. This probe adds a metadata lookup, preserves the
underlying call and errno and covers calls through those three libc
symbols. It cannot see all filesystem activity, later releases of open
files, truncations or the kernel's choice of discard extents.

Keep the [HalfStep configuration](COMMIT_RETURN.md) with the original
keys, on-disk XML, 90 ms storage interval, 320 connections and the
[deferred driver](CONNECTION_FILL.md#additem-without-concurrent-delivery).
Run Remove A, Six A, Six B and Remove B. On the storage process only
in Six set `--knob_rocksdb_level0_filenum_compaction_trigger 6`.
The [FDB default](https://github.com/apple/foundationdb/blob/3ce230b69616/fdbclient/ServerKnobs.cpp#L597)
is four. FDB [passes this to RocksDB](https://github.com/apple/foundationdb/blob/3ce230b69616/fdbserver/KeyValueStoreRocksDB.actor.cpp#L195).
Check level0_file_num_compaction_trigger=6 in the OPTIONS file before
starting offers. This trigger does not specify the number of input
files across all levels.

Group SST removals separated by up to 100 ms. Use the same grouping
of increases in guest discarded sectors, selecting groups of at least
512 MiB. For each such group count file removals overlapping the
sample interval padded by 100 ms at both ends. Count sampled requests
due in that interval taking at least 30 ms. Repeat one second earlier
and later. These exploratory windows vary in length. For whole-run
comparisons use the 61,440 scored samples and also count slow requests
among all 76,800 samples including warmup. Keep six 50 s stages of
8,192 new carts/s and exclude ten seconds per stage for scoring.

Require fewer slow samples and lower worst stage p99 in both orders.
Reject errors, sampled retries, slow dispatch, failed verification,
over 10% longer mean handler or drain, over 10% more compaction output
through shutdown or pending compaction at the final report. Check for
work shifted into warmup or beyond the last offer.

## Timing

All six large discard groups during offers followed successful
RocksDB SST removals. No other captured file class was removed
inside the padded windows. The two shifted sets contained no
captured removals. The table shows allocated SST MiB, guest MiB
discarded and the time from the last observed removal return to
the guest sample immediately before the counter increase.

| Run | Removal start s | Files | SST MiB | Guest MiB | Lead ms | Slow / sampled |
|---|---:|---:|---:|---:|---:|---:|
| Remove A | 167.558 | 12 | 391 | 620 | 16.64 | 80 / 101 |
| Remove A | 249.490 | 10 | 486 | 1,007 | 29.29 | 60 / 92 |
| Six A | 236.528 | 16 | 585 | 1,192 | 51.05 | 74 / 103 |
| Six B | 236.267 | 10 | 390 | 923 | 34.65 | 48 / 82 |
| Remove B | 167.759 | 11 | 391 | 844 | 22.21 | 10 / 70 |
| Remove B | 249.949 | 10 | 487 | 981 | 35.17 | 67 / 93 |

The middle windows had 339 slow samples out of 541. The windows
one second earlier had 0 of 541 and those later had 7 of 479.
Some later windows cross a stage gap. The longest individual SST
removal during offers was 96 µs. Delays occurred after the calls
returned. Discard counters indicate completions, not the time a
device began work. Byte counts do not match and cgroup discard bytes
stayed at zero. The intervention links compaction timing with this
class of stalls but cannot attribute every guest discard to FDB.

## Load and settlement

| Run | Slow scored / including warmup | Acquisition ≥50 ms | Worst p99 ms | Mean handler ms | Slow dispatch | Drain s | Compaction MiB during / after |
|---|---:|---:|---:|---:|---:|---:|---:|
| Remove A | 379 / 406 | 52 | 35.82 | 3.62 | 0 | 45.78 | 1,652 / 309 |
| Six A | 246 / 256 | 19 | 30.70 | 3.12 | 0 | 42.84 | 1,042 / 464 |
| Six B | 606 / 633 | 311 | 199.04 | 3.74 | 99 | 48.51 | 1,041 / 469 |
| Remove B | 1,143 / 1,188 | 713 | 299.29 | 4.19 | 384 | 52.72 | 1,650 / 315 |

Six reduced total compaction output by about 23% in each order,
including work after offers. The last report before offers ended
showed about 421 MiB pending in Six and 323 MiB in Remove. After
offers another large discard occurred around 340 s in Six and 320 s
in Remove. The final report showed no pending bytes or active
compactions in all four. The fixed-load result includes no evidence
of a higher saturation point or of long-term steady state.

Keep the original setting. Slow dispatch failed the gate in Six B
and Remove B. Both second runs were much slower. Remove B alone
had groups of 332 and 484 slow samples starting at 286.34 and
294.32 s. Neither included a guest discard or a queue sync over
20 ms even with 50 ms before and 100 ms after. Six B also had
groups of 152 and 249 slow samples starting at 117.46 and 278.14 s
without discards. These episodes remain unexplained.

All runs completed without HTTP errors, sampled retries or duplicate
projection inputs. Each reconciled 2,523,136 events, receipts and
ACKs, 5,046,272 SQL units and a frozen scan. The shared local VM
and single-replica first-write workload limit generalization.

Results (`raw/file-removals-local.jsonl`) extend the [trace data](TRACE_WRITES.md).
Rows give removal start and end µs relative to the first stage,
logical and allocated bytes and normalized path. All and postRemoval
give count, logical and allocated bytes, total and maximum µs per
extension. Clusters give start and end µs, SST count and bytes in
the same order. Groups contain the guest samples and three padded
windows. After gives subsequent discard start and end µs, bytes,
discard and flush ms. Matched gives file count, allocated bytes
and lead µs for live then subsequent groups. Opts records the
explicit override checked in Six. Slow groups (`raw/removal-bursts.jsonl`)
use the previous grouping with eight or more slow samples. Device
gives sample bounds in µs, cgroup and guest writes and guest discard
in bytes, discard, flush and write ms, write and flush counts.

[Leader scheduling](LEADER_TIME.md) examines delays with and without
guest discards in the same setup.
