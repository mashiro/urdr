# Can a separate reader serve the stream head?

[Snowflake hybrid tables](https://docs.snowflake.com/en/user-guide/tables-hybrid)
maintain the operational row store and indexes synchronously. They
copy data asynchronously for larger scans and present one consistent
logical table. Their [workload isolation guidance](https://docs.snowflake.com/en/user-guide/tables-hybrid-best-practices)
also distinguishes compute isolation from caching.

Here the event, command outcome and stream head must agree at commit.
Layout 7 uses an absent head to rule out previous commands, even for
decisions that wrote no event. A stale negative from an asynchronous
projection could let a duplicate through. Keep the head read and its
conflict range in the FDB transaction. A projection can serve reports
at a known checkpoint. It cannot answer that transactional question.
The application's SQL projection can lag and has no shared snapshot
with FDB. The [single-body experiment](INDEX.md) also shows why making
history an index changes the cost of rebuilding a stream.

## Local trial

Use the [deferred setup](CONNECTION_FILL.md#additem-without-concurrent-delivery)
and [HalfStep C](COMMIT_RETURN.md) as control. Apply
[the cache patch](raw/local-head-cache.patch) after the deferred patch
with `patch -p1 -F0` in the disposable copy only. Require FDB_SPLIT=1,
the original tuple keys, shop and shop-1. Include CacheMetrics and
GetValueDebug from all three server logs. Start an additional
storage_cache process on port 4502 inside the same five CPU, 5 GiB
limit. Use [cache_range](https://github.com/apple/foundationdb/blob/3ce230b69616/fdbcli/CacheRangeCommand.actor.cpp#L31-L54)
for just the head prefix. The [cache reader](https://github.com/apple/foundationdb/blob/3ce230b69616/fdbserver/StorageCache.actor.cpp#L430-L490)
waits for the requested read version. All new carts exercise negative
lookups. There is no repeated access to a popular cart in this trial.

Keep 90 ms storage commits, 320 HTTP connections, direct AddItem and
six 50 s stages at 8,192/s. Exclude the first ten seconds of each
stage from latency scoring. Hold delivery and verification until all
responses arrive. This isolates the command path in time. It does
not test a separate analytics cluster or concurrent production delivery.

Plan control C, cache A, cache B, control D. Require evidence of cache
reads and lower mean head time after read version and worst stage p99
in both pairs. Reject over 10% longer mean handler or drain, any slow
dispatch, error, missing outcome, cache failure or failed verification.
Stop on failure or no cache reads.

## Result

| Run | Minimum HTTP/s | Worst p95 ms | Worst p99 ms | Mean handler ms | Slow dispatch | Drain s |
|---|---:|---:|---:|---:|---:|---:|
| HalfStep C | 8,191.48 | 14.53 | 22.13 | 3.58 | 0 | 48.41 |
| Cache A | 8,030.30 | 1,408.76 | 1,615.91 | 12.31 | 3,807 | 43.99 |

Stop after A. The cache process stayed alive but its reported Version
was 13,192 in all 61 samples during offers. The storage server advanced
from 43,539,767 to 343,871,757. This configuration failed to provide
a current cache. The cause of the stalled version is unresolved.

Join all attempts for each of 4,800 trace tickets via
TransactionBeingTraced and GetValueAttachID. All 27 tickets that
reached cache DoRead lacked a cache AfterVersion. All completed on
storage. Of those 27, 19 retried and spent at least 900 ms from
transaction start through the final version probe. The other 4,773
tickets had no retry. For cart12094976 the storage DoRead came
1,010,643 µs after cache DoRead. This matches the scale of the
[version wait timeout](https://github.com/apple/foundationdb/blob/3ce230b69616/fdbserver/StorageCache.actor.cpp#L379-L408).
No individual error code was recorded.

In the separate 61,440 scored timing samples, all 261 retries also
took at least 900 ms through the final probe. The probe time includes
earlier attempts. Subtracting it from read time would hide those
waits. Retain the failed trial without ranking normal head latency or
extrapolating to a functioning cache. Both runs returned every command
without HTTP errors. Each verified 2,523,136 durable events, SQL
receipts and ACKs, 5,046,272 units and a complete frozen scan.

Data (`raw/head-cache-local.jsonl`) includes per-stage warm and scored
summaries. Sums are dispatch, acquisition from due, total, handler,
read, stage, commit, attempts and elapsed through the last read version
probe in µs except attempts. Check all nine against the WRITES totals
for each stage. Ticket groups use 2 for cache and 0 for storage. Slow
counts version probe times of at least 900 ms, sum and max are µs.
Examples give cart, elapsed µs, attempts and server events relative
to first DoRead in µs.
