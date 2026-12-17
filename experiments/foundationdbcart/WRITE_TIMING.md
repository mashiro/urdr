# Where a direct AddItem waits

Follow the [subscriber stall setup](PULL_STALL.md) on one local host,
including the original 64 shards, two gateways, two subscriber workers,
one Pull in flight, 192 HTTP connections, PostgreSQL 19 and all final
audits. Each stage offers 8,192 independent first decisions per second
for 50 seconds, including a 10-second warmup. Rebuild both test binaries
and set the exports on that page before running the following commands.

```sh
FDB_WRITE_SAMPLE=1 FDB_SHARD_READ=1 ../../bin/fleet-lock bash stamped.sh direct-built
FDB_WRITE_SAMPLE=2 FDB_SHARD_READ=1 ../../bin/fleet-lock bash stamped.sh direct-built
```

The driver samples every 32nd scheduled arrival. For sampled calls the
writer puts local elapsed times into an HTTP response header. An
httptrace GotConn hook in the driver marks when it acquired the
connection. Nothing crosses clocks except elapsed durations. The
application still runs its generated AddItem, waits for FDB commit and
returns the original token. The primary workload continues to time
every response including reading the body.

## Interpretation

Each WRITES line holds the scored ten-second window number (1–4),
population, invalid samples and sums over the valid samples. The first
line per window covers 2,560 scheduled samples. The second covers the
slowest 26 of those same requests by time to headers. Report means
over this subset, not a percentile difference. A stage has 10,240
samples and 104 selected requests. Reject incomplete timing evidence.
The per-stage writes arrays in the data (`raw/write-timing-local.jsonl`)
flatten the fields in this order. Durations are microseconds.

1. Window, population and invalid count.
2. Total from scheduled arrival to receipt of HTTP headers.
3. Dispatch from scheduled arrival up to initiating the HTTP call.
4. Acquisition from that point to GotConn, including connection setup,
   scheduling and time queued at the transport.
5. Serve from handler entry through successful validation of the result.
6. Read from entering the transaction wrapper through validation of the
   stream head. This includes the read version, database client scheduling
   and any prior transaction attempts.
7. Stage from the validated head through staging the mutations and asking
   for the commit stamp.
8. Commit from there through transaction completion and stamp retrieval.
9. Count of transaction callback entries.
10. In mode 2, elapsed time from transaction entry until the read version
    is available to Go. The sampled transaction starts its normal head
    read first and then also waits for GetReadVersion. This value is
    part of Read. Subtracting it leaves time through head validation,
    including binding and scheduler overhead. It cannot isolate device
    latency. Mode 1 has no extra future and reports zero for this field.

Dispatch, acquisition and Serve are parts of Total. Read, Stage and
Commit are parts of Serve. The unaccounted time includes transport,
request handling and application work. The sampled groups need not
represent all requests, and the extra future may affect the result.

## Results

The initial writeA attempt finished the audit, then the shell failed
after the script changed during that run. Exclude it. Repeat with the
script fixed, twice with the extra future and once without it.

The table shows means in milliseconds for the same 104 selected requests
in each stage. HTTP p99 is the separate full workload statistic. The
version column is included in Read. Stage took at most 0.02 ms on average
in every row. All 92,160 scored samples were valid. Each entered the
transaction callback exactly once.

| Run | Stage | HTTP p99 | Total | Acquisition | Read | Version | Commit |
|---|---:|---:|---:|---:|---:|---:|---:|
| writeProbeA | 1 | 45.62 | 52.45 | 16.84 | 21.58 | 1.42 | 12.54 |
| writeProbeA | 2 | 48.07 | 53.99 | 17.73 | 24.79 | 1.51 | 9.84 |
| writeProbeA | 3 | 69.50 | 85.08 | 50.69 | 22.01 | 1.78 | 10.71 |
| writeProbeB | 1 | 72.05 | 69.59 | 36.20 | 23.63 | 1.82 | 7.94 |
| writeProbeB | 2 | 58.71 | 64.37 | 26.98 | 25.06 | 1.64 | 10.37 |
| writeProbeB | 3 | 60.91 | 67.55 | 29.86 | 22.33 | 1.91 | 13.54 |
| writeB | 1 | 43.67 | 50.57 | 15.70 | 22.78 | — | 10.90 |
| writeB | 2 | 66.76 | 72.36 | 33.49 | 20.52 | — | 16.09 |
| writeB | 3 | 105.04 | 107.49 | 74.58 | 20.86 | — | 9.63 |

The third-stage head read after waiting for the read version accounted
for about 20 ms in both sampled tails with the extra future. Over all
third-stage samples those same differences were only 3.30 and 3.48 ms.
The transaction client, storage service and their scheduling are still
combined. The larger delay before getting a connection can be a result
of earlier requests occupying the pool, even when a later request
itself gets a fast FDB response. Increasing concurrency can push that
queue downstream.

All three runs reached the original HTTP and ACK rate thresholds and
reconciled 1,294,336 events, ACKs and SQL receipts and 2,588,672 units
each with no HTTP errors, lost, invalid or unconfirmed events. All
three failed the original backlog criterion. Pending counts rose in
stage one of writeProbeA, stage two of writeProbeB and the first two
stages of writeB. None establishes stable capacity.

## More HTTP connections

For a temporary mode-2 build, change just the 192 branch of offerTransport
to allow 256 active and idle connections. Keep the same scheduling,
callback, FDB and ACK settings. Compare each trial against writeProbe
with the same letter. Require both to pass the full checks, lower mean
acquisition time in the selected last-stage requests, and no more than
10% regression in either final-stage HTTP p99 or peak pending.

| Run | Connections | Last HTTP p99 ms | Selected acquisition ms | Selected read ms | Selected commit ms | Peak pending |
|---|---:|---:|---:|---:|---:|---:|
| writeProbeA | 192 | 69.50 | 50.69 | 22.01 | 10.71 | 2306 |
| writePoolA | 256 | 78.51 | 39.09 | 35.55 | 9.51 | 4497 |
| writeProbeB | 192 | 60.91 | 29.86 | 22.33 | 13.54 | 3471 |
| writePoolB | 256 | 234.99 | 83.94 | 32.62 | 13.04 | 5969 |

Reject the increase. Both 256-connection trials failed the second-stage
backlog check. The first also had 515 slow dispatches in stage three.
The second had no slow dispatches, yet both acquisition and head read
time rose. Neither had a sampled callback retry. Both reconciled all
1,294,336 events, receipts and ACKs and 2,588,672 units with zero HTTP
errors, invalid, lost or unconfirmed writes. The temporary driver was
mounted only for those runs. No pool limit changed in the repository.

See [storage reads](READ_PATH.md) for the reader and transaction client comparisons.
