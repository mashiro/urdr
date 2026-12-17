# Where the head read waits

Repeat the [client trace](COMMIT_OVERLAP.md#how-much-is-in-the-go-caller)
at e1a6dca. Apply [the server tracing addition](raw/server-get.patch)
with the same patch command after the client patch. Use only synthetic
data. On TestStampedWriterTiming the previous writer logged ticket-cart1
but produced no GetValueAttachID. Require that attachment and storage
GetValueDebug events with the new writer. Also run the stamped RocksDB
race suite before each configuration.

## Match a single call

Export TransactionBeingTraced, GetValueAttachID and GetValueDebug from
the writer client and GetValueDebug from the server in addition to the
previous events. For each ticket use DebugTransactionID to find its
ServerTraceID. Match that ID to [GetValueAttachID](https://github.com/apple/foundationdb/blob/3ce230b69616/fdbclient/NativeAPI.actor.cpp#L3892-L3908)
and use To as the child ID for all eight GetValueDebug events.

1. NativeAPI.getValue.Before in the writer.
2. [storageServer.received](https://github.com/apple/foundationdb/blob/3ce230b69616/fdbserver/storageserver.actor.cpp#L14913-L14927) at the high priority endpoint.
3. [getValueQ.DoRead](https://github.com/apple/foundationdb/blob/3ce230b69616/fdbserver/storageserver.actor.cpp#L2539-L2561) after scheduling and admission.
4. getValueQ.AfterVersion.
5. [Reader.Before](https://github.com/apple/foundationdb/blob/3ce230b69616/fdbserver/KeyValueStoreRocksDB.actor.cpp#L1792-L1834) on the RocksDB thread.
6. Reader.After.
7. getValueQ.AfterRead on the storage event loop.
8. NativeAPI.getValue.After in the writer.

Use [MonotonicTime](https://github.com/apple/foundationdb/blob/3ce230b69616/flow/Trace.cpp#L1469-L1478)
for adjacent differences. Both processes share the same Linux guest
[CLOCK_MONOTONIC](https://github.com/apple/foundationdb/blob/3ce230b69616/flow/Platform.actor.cpp#L1854-L1869),
each with a different fixed offset. Bound storage minus client offset
by minus the shortest observed return and the shortest observed
outbound interval. Both true intervals must be nonnegative. Allow
a microsecond for rounding. The other five differences and total
round trip cancel offsets. The outbound leg includes work on both
sides of the socket before the endpoint runs. The return includes
work after AfterRead. Neither isolates network latency.

## Scheduling hypothesis

The [arm64 counter](https://github.com/apple/foundationdb/blob/3ce230b69616/flow/include/flow/Platform.h#L489-L497)
is CNTVCT_EL0. Inside the same local aarch64 Docker VM, CNTFRQ_EL0
reported 24,000,000 Hz. The counter delta divided by elapsed monotonic
seconds over a 250 ms sleep gave 23,999,912 Hz. The
[default](https://github.com/apple/foundationdb/blob/3ce230b69616/flow/Knobs.cpp#L214-L223)
of 1,000,000 ticks is about 41.67 ms here. The
[event loop](https://github.com/apple/foundationdb/blob/3ce230b69616/flow/Net2.actor.cpp#L1755-L1805)
also polls during a batch and can
[yield earlier](https://github.com/apple/foundationdb/blob/3ce230b69616/flow/Net2.actor.cpp#L1968-L2002).
Tasks must cooperate. The interval is neither a fixed sleep nor
an upper bound on a task.

Reject the first proposal. At a nominal 0.5 ms, fdbserver 7.4.8
terminated with SIGSEGV before the race suite could run. A short
startup-only retry did not reproduce it. No load was applied to
this configuration. The cause remains unconfirmed. Leave the tick
budget unchanged in every measured run.

Instead test polling after eight tasks instead of 100. Run control A,
poll A, poll B, control B on fresh databases. Change only the storage
process with `--knob_tasks_per_reactor_check 8` for poll. Confirm
the change on port 4500 and its absence on 4501 in /proc. Leave
the transaction process, clients, sync policy, cache, audits and
offers unchanged. Require both poll trials to reduce mean time to
receipt and mean Go read after version during storage commits as
well as worst stage HTTP p99 against their adjacent controls. Keep
the [service gates](BLOCK_CACHE.md) with peak pending and mean age
through ACK at most 10% above control.

## Results

All 4,800 tickets per run matched a single native Get of a missing
head and a single attempt. Of 19,200 tickets, 19,197 had all eight
timestamps. Exclude three incomplete calls from the breakdown.
Poll A lacked Reader.Before, poll B lacked NativeAPI.getValue.After
and control B lacked getValueQ.AfterRead. Each took less than 4 ms
after the version and fell outside an engine commit. The incomplete
poll B ticket was in warmup.
Ignore repeated StorageMetrics with OriginalTime at trace rotation.

For scored Go reads taking at least 20 ms after version, show mean
ms by leg. Use the midpoint of each clock bound. The largest half
width was 25 microseconds before rounding. The rows use server
minus client offsets of 676.5, 340.5, −5 and 1,972 microseconds.

| Run | Count | Go after version | Native round trip | To receipt | Admission | Version | To reader | Reader | Resume | Return |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Control A | 285 | 31.50 | 31.07 | 17.18 | 3.16 | 0.78 | 0.76 | 0.02 | 0.29 | 8.90 |
| Poll A | 283 | 29.78 | 29.40 | 13.47 | 3.15 | 2.04 | 0.62 | 0.02 | 0.32 | 9.78 |
| Poll B | 290 | 33.37 | 33.00 | 14.48 | 3.14 | 2.87 | 0.67 | 0.02 | 0.40 | 11.42 |
| Control B | 304 | 32.21 | 31.80 | 19.40 | 2.72 | 1.34 | 0.75 | 0.02 | 0.30 | 7.26 |

In both controls about 84% of the slow round trip fell outside the
interval from endpoint receipt through AfterRead. The RocksDB
reader itself took about 20 microseconds. This result concerns
missing heads in this workload. It does not measure cache misses
on existing streams.

Select all scored writer starts during storage engine commits as in
the client comparison, including fast reads. All durations in ms
except renewal span in seconds. Age runs from recording through ACK.

| Run | Count | To receipt | Return | Go after version | Worst HTTP p99 | Peak pending | Age | Min ACK/s | Span s | Growing stages |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| Control A | 451 | 10.87 | 5.41 | 20.09 | 494.12 | 22,293 | 352.36 | 7,822.23 | 92.80 | none |
| Poll A | 446 | 9.25 | 6.18 | 19.81 | 249.37 | 27,756 | 308.02 | 8,151.58 | 76.58 | 6 |
| Poll B | 457 | 9.30 | 6.86 | 21.26 | 300.13 | 23,251 | 374.47 | 8,170.41 | 83.37 | 2, 4 |
| Control B | 456 | 12.56 | 4.77 | 21.45 | 264.65 | 39,098 | 474.69 | 8,141.18 | 86.06 | 2 |

Reject the polling change. Receipt was earlier but return and version
waits increased. Mean Go residual fell by less than 0.3 ms in either
pair. Poll A raised peak pending by 25% and poll B raised worst p99.
Neither met the backlog requirement. Both controls also failed service
checks. All four had zero HTTP errors and slow dispatches, reconciled
2,523,136 ACKs and SQL receipts including seed with 5,046,272 units,
and completed the final scan.

Data (`raw/flow-yield-local.jsonl`) gives the clock bounds in us,
stage rows and totals for neither, commit alone, audit alone, both,
slow and remaining reads. Each row gives count and summed us for Go
after version, TransactionTrace_Get latency, monotonic round trip and
the seven unadjusted legs in order. Subtract the offset from the mean
first leg and add it to the last. Missing gives relative start us, Go
after version us and presence bits in timestamp order. The remaining
fields follow the client comparison.

Control A logged 86 duplicate projection inputs with no SQL error.
The SQL totals above count each event once. None of the other three
runs logged duplicates. See the [first outcome test](FIRST_OUTCOME.md)
for a separate experiment reducing mutations at the writer.
