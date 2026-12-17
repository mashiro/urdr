# Store the first outcome in the head

The [request traces](FLOW_YIELD.md) found that reading a missing
head can take tens of milliseconds during storage commits even
though the reader thread often completes in microseconds. Polling
more often did not settle the problem. Test whether reducing the
mutations per first decision changes both the number of storage
commits and the time spent waiting for the read.

## Disposable layout

Apply the [experiment patch](raw/first-outcome.patch) with
`patch -p1 -F0` to separate copies of the experiment **after**
instrumenting each binary as in control B. Test on fresh databases
only. This replaces layout 7 by layout 8 in those copies. Writers,
readers, seed, system tests and auditor must agree on the layout.
No migration is supplied. Leave the repository driver unchanged.

For an absent head, append a first eventful decision as a single
versionstamped value containing the 12-byte stamp, big-endian
two-byte command ID length, command ID and original outcome tuple.
The last zero-based ordinal plus one is the stream version. Fall
back to ordinary separate keys if the result exceeds the value
budget. Preserve the separate history and log, counter and conflict
read. A first decision with no events keeps the prior empty marker
and separate outcome. An eventless decision on an existing stream
does not replace its head.

Lookup also reads the head when history was not requested. A later
append moves the embedded outcome to its independent key with the
original stamp in the transaction that replaces the head. A stream
that grows pays for that move. This experiment favors the specific
single-append workload. It cannot show an advantage for long carts.

TestStampedInline initially found a separate key immediately after
the first append. Require the key to appear only on replacement.
Check two events, an intervening command without events, another
append and replay from a second gateway before and after each
change. Verify the original token, history length and changed
payload rejection. Run the stamped race suite including the
concurrent first decision and audit tests on real local RocksDB.

The first full run failed final reconciliation at the eight-byte
head decoder. Stop the next setup before load. In the disposable
system test expand each inline head into the numeric head and
outcome with the original command ID and stamp before checking
proofs. This uses the reader's decoder. The separate command,
payload hash, version, event body, token, duplicate, SQL and ACK
checks still apply. Repeat on clean databases. Exclude the failed
run and interrupted setup.

## Comparison

Reuse control B, run fold A and B, then restore control C. Keep
the default polling, storage commit interval and cache, the
same two FDB processes in the local VM and the six 50-second
stages of 8,192 offers/s including ten warmup seconds per stage.
Compare A against control B and B against control C. Require
lower mutation bytes, lower mean read after version for starts
during engine commits and lower worst HTTP p99 in both pairs.
Keep the previous service gates and reject increases over 10%
in peak pending, age through ACK or WAL syncs.

Take cumulative StorageMetrics deltas from the last sample before
the first offer to the first at least six seconds after the last
stage to include delayed commits. Divide by 2,457,600 live offers.
These counters also include background operations. Sum RocksDB
CountWalFileSyncs for reports ending after the start through ten
seconds beyond the last stage. The five-second reports straddle
the edges. These are engine counters, not device IOPS.

## Results

| Run | Mutations/offer | Mutation bytes/offer | Logical input B/offer | KV commits | WAL syncs | Overlap samples | Mean read ms during commits | Reads ≥20 ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Control B | 5.041 | 574.23 | 503.66 | 1,555 | 1,553 | 456 | 21.45 | 304 |
| Fold A | 4.056 | 512.42 | 455.64 | 1,176 | 1,174 | 319 | 13.65 | 149 |
| Fold B | 4.051 | 511.14 | 454.43 | 1,171 | 1,172 | 331 | 14.58 | 187 |
| Control C | 5.041 | 574.23 | 503.66 | 1,552 | 1,553 | 444 | 19.92 | 277 |

Read time is Go read after version as before. The final column counts
all slow scored samples, including those starting outside commits.
Control B has one missing detailed trace as documented previously.
Control C has 3,839 scored samples by writer start. Both fold runs
have 3,840. All 4,800 calls matched per new run before selecting the
scored windows.

Both pairs saved about 20% of mutations, 11% of mutation bytes and
24% of WAL syncs. Mean read time during commits fell 36% and 27%.
Each comparison also had fewer reads overlapping storage commits.
There was no change to the offered rate.

| Run | HTTP p99 ms by stage | Peak pending | Mean age ms | Min ACK/s | Span s | Growing stages |
|---|---|---:|---:|---:|---:|---|
| Control B | 45 / 54 / 118 / 117 / 265 / 129 | 39,098 | 474.69 | 8,141.18 | 86.06 | 2 |
| Fold A | 31 / 35 / 39 / 55 / 340 / 224 | 43,615 | 400.27 | 8,155.74 | 90.04 | 4 |
| Fold B | 29 / 68 / 86 / 107 / 122 / 79 | 25,321 | 300.34 | 8,175.07 | 74.64 | none |
| Control C | 49 / 122 / 98 / 91 / 134 / 175 | 28,174 | 394.25 | 8,161.56 | 85.34 | 1, 6 |

Only fold B qualified. Fold A raised peak pending by 11.6% and
worst p99 by 28%. Its last two live passes took 26.14 and 33.90 s
with a 30 s pause. The renewal span exceeded 90 s by 42 ms. This
does not prove any Pull was rejected during that interval. All four
completed final reconciliation of 2,523,136 events, ACKs and SQL
receipts with 5,046,272 units, zero HTTP errors
and zero slow dispatches. Fold A logged 12 duplicate projection inputs
with no SQL error. The next ACK sample on shard 23 covered 12 events
with a mean age of 10.76 s. The duplicate log has no shard or event IDs,
so it cannot prove which ACK failed. The other three runs had no such
input. Keep layout 8 experimental. The savings
did not reliably eliminate stalls through delivery and audit.

Trial rows (`raw/first-outcome-local.jsonl`) extend the request traces.
The l and u arrays contain relative microseconds and the counters
listed in key. The wal array gives relative end microseconds, syncs
and bytes with the preceding report first. Omit that first report
from the sums.
