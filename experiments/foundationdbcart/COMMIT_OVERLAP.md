# Head reads during storage commits

Use the three original Single runs from [connection holders](CONNECTION_HOLDERS.md).
Classify each valid scored request at GotConn, when its HTTP
connection became available. Call it inside a storage engine commit
if that instant falls within the half-open interval ending at
UpdateStorageCommitStats Time and lasting CommitDuration. Use
completed PASSCLOCK intervals for periodic audits. Read minus Version
is time from observing the read version through the head check.
It includes client work and scheduling. A read may complete after
the commit ends or enter a later commit. GotConn precedes server
execution. These are timing associations.

## Separate the two effects

Mean Read minus Version in ms at 8,192 offers/s. The first three
runs used the default storage read limit of 70. Reuse C as the first
control and repeat with only
`--knob_storage_server_read_concurrency 224` on storage for Slots A
and B. Return to the default for Single D. This fits the 192 HTTP
slots plus 32 other reads if each active request needs one read.
Leave the four RocksDB reader threads and all other knobs alone.
Run the stamped race suite on RocksDB before load. Require both
new trials to pass the prior service checks, reduce mean residual
during engine commits, acquisition and worst HTTP p99, with peak
pending and mean age no more than 10% above their control.

| Trial | Neither | Commit only | Audit only | Both | All during commits | Mean acquisition | Worst HTTP p99 |
|---|---:|---:|---:|---:|---:|---:|---:|
| Single A | 1.67 | 17.91 | 3.93 | 22.76 | 19.85 | 15.16 | 362 |
| Single B | 2.36 | 18.44 | 4.74 | 22.68 | 20.05 | 24.63 | 458 |
| Single C | 2.38 | 19.59 | 4.08 | 23.02 | 20.98 | 13.08 | 347 |
| Slots A | 2.12 | 18.49 | 4.08 | 22.89 | 20.33 | 13.52 | 328 |
| Slots B | 2.05 | 19.24 | 3.77 | 21.59 | 20.21 | 9.73 | 225 |
| Single D | 1.92 | 18.93 | 3.76 | 22.95 | 20.56 | 11.18 | 329 |

Within every stage of the three initial controls, separating
observations by audit status still left at least 14 ms extra on
average during commits. The current audit cannot account for
the entire difference. A request arriving behind a queued request
can wait to acquire a connection long after a commit finishes.

## Did the server run out of read slots?

[The server](https://github.com/apple/foundationdb/blob/3ce230b69616/fdbserver/storageserver.actor.cpp#L2538-L2556)
acquires its read lock before waiting for a version. The default
[limit](https://github.com/apple/foundationdb/blob/3ce230b69616/fdbclient/ServerKnobs.cpp#L1126-L1132)
is separate from the RocksDB reader thread count. Count every
StorageMetrics sample in scored time. These checks sample the
queue every 250 ms and can miss short waits.

| Trial | Max active | Waiting samples | Max waiting | Renewal span s | Peak pending | Growing stages |
|---|---:|---:|---:|---:|---:|---|
| Single C | 70 | 23/950 | 122 | 84.99 | 23,480 | 2, 6 |
| Slots A | 191 | 0/949 | 0 | 91.47 | 24,431 | none |
| Slots B | 178 | 0/950 | 0 | 86.24 | 34,284 | 1 |
| Single D | 70 | 21/949 | 125 | 86.93 | 19,804 | 1 |

Reject the increase. More reads were admitted and the sampled
queue disappeared. Mean residual during commits still exceeded
20 ms in both new runs. Slots A missed renewal and increased
acquisition time. Slots B grew pending and increased the peak by
73% compared with D. All four had 61,440 valid samples and no errors
or slow dispatches. All 2,523,136 events had matching ACKs and SQL
receipts with 5,046,272 units and no duplicate inputs.

## Time on the RocksDB reader threads

Export storage Histogram, ReadLatencyMetrics, ReadVersionWaitMetrics
and ReadQueueWaitMetrics from /tmp/trace*.xml after 300 seconds
of process time. Keep the first histogram report and first five
minute reports. This includes startup and the seed. The histograms
ended about 252 seconds into the workload and omit most of stage six.
Use all storage point reads, across callers. The engine records
[queue time](https://github.com/apple/foundationdb/blob/3ce230b69616/fdbserver/KeyValueStoreRocksDB.actor.cpp#L1792-L1796)
and [action and total latency](https://github.com/apple/foundationdb/blob/3ce230b69616/fdbserver/KeyValueStoreRocksDB.actor.cpp#L1843-L1849).
Count observations in bins above the LessThan8.192 bucket in ms.

| Trial | Point reads | Queue | Action | Total |
|---|---:|---:|---:|---:|
| Slots A | 2,391,891 | 106 | 31 | 142 |
| Slots B | 2,384,470 | 93 | 12 | 106 |
| Single D | 2,384,348 | 16 | 22 | 39 |

The counts differ because queue and action times can each be below
the threshold while their sum exceeds it. These rare long engine
reads cannot directly account for thousands of slow head checks.
They do not measure delay before the engine request is created or
after its worker returns a result. The two tables cover different
populations. Avoid subtracting their means.

## How much is in the Go caller?

Run a separate, disposable diagnostic with the default 70 slots
and normal cache and sample settings. Apply [this patch](raw/client-get.patch)
to the writer alone on cd61c71 with `patch -p1 -F0` in a fresh copy
of the experiment. It includes the HEADS probe. Keep the other
binaries from Single. Create /tmp/client and set PRIVATE_TRACE=1
only for the writer. Run TestStampedWriterTiming alone in a fresh
process. Without the patch the HTTP check passed but had no client
trace. Require a Get for ticket-cart1 with the patch. The stamped
RocksDB race suite passed. An older temporary writer overlay also
contained an obsolete range verifier that failed TestStampedRangeTail.
Remove that overlay before building. The live verifier has its own
process in all trials.

Keep FDB_WRITE_SAMPLE=2 in the six-stage test. Mark every sixteenth
sample to reach the writer with its unique synthetic cart ID.
Require one Go attempt, one TransactionTrace_GetVersion, one Get
with the corresponding head key and no value, and one Commit. Export
those events from /tmp/client/trace*.xml before exit. This option
can log transaction content. Use only synthetic disposable data.
Match by ID and keep duration summaries only. Do not use start time
subtraction between FDB logs and Go. In 3,543 of 3,840 scored
observations the FDB version event timestamp was even earlier than
the Go start. The overlap estimates throughout this report are
sensitive to clock offsets near boundaries.

The [native client](https://github.com/apple/foundationdb/blob/3ce230b69616/fdbclient/NativeAPI.actor.cpp#L3626-L3712)
starts its Get timer after starting the transaction and getting the
key location. This includes the load-balanced request and reply.
All 4,800 traces matched. Select the 640 per stage whose writer
start is in scored time. Classify by that start here instead of
GotConn. The last row is an overlapping subset. Durations are
means in ms.

| At writer start | Samples | Go version | Go read after version | Native Get | Go commit | Native commit |
|---|---:|---:|---:|---:|---:|---:|
| Neither | 1,983 | 0.84 | 1.95 | 1.81 | 3.34 | 3.13 |
| Commit only | 253 | 0.95 | 17.68 | 17.00 | 6.00 | 5.71 |
| Audit only | 1,421 | 1.39 | 3.73 | 3.37 | 5.52 | 5.26 |
| Both | 183 | 1.18 | 20.44 | 19.66 | 6.93 | 6.62 |
| Go read after version ≥20 ms | 250 | 1.15 | 31.23 | 30.32 | 7.79 | 7.52 |

The long delays are also present in the native Get. Subtracting
these overlapping durations cannot isolate Go overhead. The
[server metric](https://github.com/apple/foundationdb/blob/3ce230b69616/fdbserver/storageserver.actor.cpp#L2646-L2656)
covers another interval, beginning at server request time. In the
fifth minute its GetValueMetrics mean was 1.69 ms over 534,056
point reads by all callers. Do not equate that population with
the 250 selected requests. This run missed renewal at 92.36 s
and drained in 9.15 s. All 2,523,136 events reconciled. There
were 73 duplicate SQL inputs.

## Cost of internal measurements

The [default sampling rate](https://github.com/apple/foundationdb/blob/3ce230b69616/fdbclient/ServerKnobs.cpp#L537)
is one. RocksDB [posts timings](https://github.com/apple/foundationdb/blob/3ce230b69616/fdbserver/KeyValueStoreRocksDB.actor.cpp#L2112-L2119)
from each reader and the writer. Return to the original writer
without transaction tracing. Repeat Single D, Sparse A, Sparse B,
Single E, reusing D. Change only the storage histogram sampling
rate to 0.01 with `--knob_rocksdb_histograms_sample_rate 0.01`
in Sparse. Run the stamped race tests on RocksDB first. Apply
the same gates as the read slot comparison.

| Trial | Histogram samples | Valid scored | Head during commits ms | Acquisition ms | Worst HTTP p99 ms | Peak pending |
|---|---:|---:|---:|---:|---:|---:|
| Single D | 2,384,348 | 61,440 | 20.56 | 11.18 | 329 | 19,804 |
| Sparse A | 23,987 | 54,026 | 18.86 | 159.96 | 3,400 | 30,396 |
| Sparse B | 23,970 | 61,440 | 19.32 | 8.92 | 291 | 34,108 |
| Single E | 2,380,189 | 61,440 | 19.94 | 12.10 | 430 | 28,605 |

Reject reduced sampling. In Sparse A stage six had 237,091 HTTP
errors. The averages exclude 7,414 invalid timing samples. Of those
failed requests, 120,168 persisted and 116,923 were absent.
No confirmed event was lost. All 2,406,213 stored events matched
ACKs and SQL receipts with 4,812,426 units. There were 38 duplicate
SQL inputs. As in the previous test, rejoin exported lines interrupted
by idle HEADS and sleeping PULSE logs before validating the counters.

A history step took 1.121 s starting 261.611 s after first offer.
The writer sampler had gaps of 407 and 397 ms and storage snapshots
had a gap of 1,036 ms in the same interval. Between 261.558 and
262.665 s the cgroup CPU full pressure counter advanced by 456 ms,
I/O full by 18 ms and memory full by zero. This was a shared
scheduling disruption. The measurements cannot establish its cause
or attribute the failed stage to the histogram setting.

Sparse B had no such failure but grew pending in stage one.
Peak pending rose 19% over E. Single E grew pending in stage six
and missed the ACK threshold. Both reconciled all events and
receipts without HTTP errors. Reducing the number of histogram
observations by two orders of magnitude still left a large delay
during storage commits.

## Data

Stage rows (`raw/commit-overlap-local.jsonl`) extend the previous
trial summaries. Each stage and the pooled totals have four rows
in the first table's order. Fields are valid count, summed Read
minus Version, Version, Commit, Stage, Serve and acquisition
microseconds, and count with Read minus Version at least 20 ms.
Check each sum against all four WRITES windows. The q array counts
scored snapshots, maximum active reads, snapshots with waiting
reads and maximum waiting. Gap contains relative sample microseconds,
[device](BLOCK_CACHE.md) and [CPU](AUDIT_PRIORITY.md) rows and
slow audit step start, end, phase, shard and number.

Histogram rows (`raw/commit-overlap-hist.jsonl`) give operation,
relative end microseconds, count and pairs of bucket edge in ms
and count. Latencies in lat give event, relative end microseconds,
elapsed seconds, count, mean, p95, p99, p99.9 and maximum in seconds.
Client rows (`raw/client-get-local.json`) use the native comparison
table order per stage and overall. Each row gives count, summed
Go version, Go residual, native Get, native version, Go commit and
native commit microseconds, and count of early version timestamps.

[Request tracing](FLOW_YIELD.md) matches the client and storage events for each sampled head.
