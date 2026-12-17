# When the HTTP connection pool fills

Repeat the [holder analysis](CONNECTION_HOLDERS.md#attribution)
for the three [256 MiB projection runs](LOG_SYNC.md#postgresql-buffer-pressure).
Pgcache C had a worst p99 of 426 ms despite far fewer slow queue
syncs. Investigate the time before acquisition delays rise. Keep the
same 192 HTTP connections. Measure sampled occupancy through headers,
excluding response bodies.

## Method

Use the same onset rule, including the eight preceding bins below
50 ms. Reconcile each scored bin of 2,560 samples against WRITES.
For each onset T, integrate the active intervals of **earlier and
concurrent** sampled requests over six 50 ms windows starting at
T minus 200, 100 and 50 ms, T, T plus 50 and 100 ms. Include warmup
requests if still active. Intersect each phase's conservative
bounds with the window before summing. Count time outside definite
phases as unknown. Weight each sampled request by 32 to estimate
occupancy. Systematic sampling can even give estimates just above
192. Phase shares use unscaled sampled time.

Reconstruct [storage commit groups](ENGINE_COMMITS.md#measurement)
including gaps between commits until one costs under 10 million
mutation bytes. Check contiguous sequence IDs, normal completions,
no incomplete duration and no fetched bytes. Compare wall time in
groups, individual engine commits and live audits separately. These
can overlap. This method cannot assign an individual write to the
request it delayed.

## Onset

Each row gives the mean estimated number of occupied connections
and shares of observation time during commit groups and audits.
Head and Commit are percentages of sampled occupied time in Read
after Version and in transaction Commit. The earlier control window
ends 150 ms before onset. It is selected by the onset rule too.

| Run | Onsets | Window start ms | Occupied | Group % | Audit % | Head % | Commit % |
|---|---:|---:|---:|---:|---:|---:|---:|
| Pgcache A | 51 | −200 | 53 | 0 | 55 | 20 | 42 |
| | | −50 | 170 | 94 | 55 | 69 | 19 |
| | | 0 | 191 | 75 | 55 | 71 | 17 |
| Pgcache B | 47 | −200 | 55 | 0 | 72 | 22 | 41 |
| | | −50 | 170 | 93 | 70 | 72 | 15 |
| | | 0 | 190 | 80 | 70 | 64 | 24 |
| Pgcache C | 39 | −200 | 47 | 0 | 41 | 20 | 42 |
| | | −50 | 160 | 87 | 41 | 65 | 22 |
| | | 0 | 192 | 81 | 41 | 69 | 21 |

At +100 ms group coverage fell to 7–15% but occupancy remained
near 190. Long connection waits can extend beyond an engine burst.
Outside audits, mean Read after Version for requests acquiring a
connection during engine commits was 19.6–19.7 ms versus 1.8–1.9 ms
outside them. Inside audits the corresponding means were 22.2–22.7
and 3.6–3.8 ms. The [earlier server trace](FLOW_YIELD.md) shows why
this interval should not be interpreted as time in a RocksDB reader.

## Comparison

Start from 0aaa9c0 and the six-stage Pgcache C diagnostics.
Repeat the [180 ms test](AUDIT_SHARDS.md#recheck-180-ms) after the
renewal and PostgreSQL changes. Keep PostgreSQL shared_buffers
at 256 MB in all runs. Use fresh databases, one storage process
and a separate transaction process on one guest. Change only
`--knob_storage_commit_interval 0.18` on storage for Spaced.
Run the real RocksDB stamped race tests before load. Compare
Pgcache C to Spaced A and Spaced B to Pgcache D. Keep all six stages
at 8,192 first writes/s with the same warmup and diagnostic probes.

Require fewer sampled acquisitions taking at least 50 ms, lower
mean acquisition and lower worst HTTP p99 in both pairs. Reject
increases over 10% in storage WAL sync count, mean age through ACK
or peak pending. Require the [service checks](LOG_SYNC.md) including
no growing backlog and full reconciliation. Keep all syncs enabled.

| Run | Single / double / triple / four | Group s | Onsets | Wait ≥50 ms | Mean wait ms | Worst p99 ms | WAL syncs | Peak pending | Age ms | Growing |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---|
| Pgcache C | 0 / 32 / 392 / 1 | 41.36 | 39 | 3,368 | 12.72 | 426.3 | 1,245 | 6,886 | 236 | 1 |
| Spaced A | 1,327 / 4 / 0 / 0 | 18.94 | 7 | 373 | 0.98 | 103.1 | 1,335 | 4,027 | 177 | 1 |
| Spaced B | 1,319 / 7 / 0 / 0 | 22.08 | 15 | 12,296 | 104.35 | 3,041.2 | 1,333 | 7,291 | 379 | 2, 5 |
| Pgcache D | 0 / 40 / 384 / 1 | 41.70 | 44 | 1,987 | 7.69 | 168.0 | 1,238 | 5,404 | 246 | 1 |

Spaced A reduced wait and p99. However, in its first stage the
number of successful grants per scored ten seconds fell from 3,070
to 2,491. Mean Pull grew from 3.37 to 4.21 ms, Apply from 0.74 to
0.93 ms and ACK from 2.39 to 2.87 ms. The mean gap on the same
shard grew from 208 to 256 ms. This was enough to trip the pending
trend even with 8,191 ACKs/s. A falling grant rate can be offset by
larger grants while events spend longer in the queue.

Spaced B also nearly eliminated successive engine commits but failed
with 59,155 HTTP errors in stage four. Of these, 31,690 persisted and
27,465 did not. All 2,463,981 confirmed events including seed were
present. Final SQL and ACK both reached 2,495,671, with 4,991,342
units. The incomplete workload failed before the frozen scan.
Wait durations exclude 1,835 invalid samples. This failed trial
cannot qualify the shorter interval. Keep the default. Pgcache C,
Spaced A and Pgcache D all reconciled 2,523,136 events with no HTTP
errors and completed the frozen verification.

## No concurrent diagnostic queries

To measure ordinary application work without repeated scans, use two
fresh isolated databases. Keep the 256 MiB buffer and default storage
interval. Compare against Pgcache A–D above. Use exactly the same
six stages, command code, two delivery gateways, SQL projection, ACK
checks, head tracing and sync probes. Do not run PostgreSQL statistics
queries, fdbcli status or the once-per-second sysProgress transaction
during offers. Keep the actual reads and writes for AddItem, Pull,
projection and ACK. Retain the HTTP receipt collector, passive OS
counters, between-stage drain checks and final full verification.

For this diagnostic only, build a separate copy of the auditor with
a single seed pass. Replace the published lifetime and the wait after
a successful pass with ten minutes in that copy only. Use the ordinary
delivery gateways. This gives a fixed deadline through the test, with
no renewal during load. Verify that a controlled clock at nine minutes
allows Pull and at ten minutes refuses it. The original expiry failed
the first assertion. Run the range corruption and tail tests on real
RocksDB with the race detector too. Check exactly one PASSCLOCK ending
before offers, and the end of offers before the deadline. No live
detection of later corruption is claimed. This build remains outside
the driver. These rows cannot qualify the ordinary live renewal policy.

For the capacity collector in a disposable copy of capacity_run_test.go,
omit the monitor and status goroutines and BACKLOG output. Keep
readK6, cohort timings, settlement, indexedAudit and its failure path.
After each stage bucket successful HTTP completions by integer second
from the existing slots, with a final bucket at or beyond 50 s. Count
successful VISIT events by ACK return during the 40 scored seconds.
Compare this ACK rate with the **same** calculation on the controls.
At each second from 10 through 49 subtract cumulative returned ACK
event counts since the stage start from cumulative successful HTTP
responses. This passive difference is affected by reply timing.
It cannot replace the earlier consistent read of committed and
acknowledged counts. Collectors run on the same guest clock, with
the stage start truncated to milliseconds.

The [diagnostic patch](raw/local-quiet.patch) applies with
`patch -p1 -F0` in a disposable copy of the instrumented Pgcache C
auditor directory. Build the auditor and capacity collector only
from that directory. Continue to use the unchanged seed, writer,
subscriber, delivery and final scan binaries. Confirm the regular
range tests and TestOneShotFixture with the race detector in the
patched copy. Never use this extended deadline for a live source.

In Once A and B the minimum stage HTTP rates were 8,182.8 and
8,184.2/s. The minimum ACK rates from successful visits were
8,150.8 and 8,180.7/s. Both trials reconciled all 2,523,136 events
including seed with no HTTP errors. Yet the 32 and 25 acquisition
onsets still had 79% and 97% group coverage over the preceding
50 ms. Mean Read after Version was 19.56 and 20.55 ms during engine
commits versus 2.23 and 1.99 ms outside. This association survives
removal of the diagnostic queries. Multiple queries were removed
together, so comparing to earlier trials cannot isolate the cost
of the auditor alone.

Repeat the storage interval comparison on this fixture only.
Use Once B, Only A, Only B, Once C. Only uses 180 ms on storage.
Compare adjacent pairs. Require lower mean connection wait and
worst HTTP p99 in each pair, no errors or missing events, matched
SQL and ACK and a full final scan. Report passive backlog and
delivery separately.

| Run | Interval ms | Onsets | Group s | Wait ≥50 ms | Mean wait ms | Worst p95 ms | Worst p99 ms | Min HTTP/s | Min ACK/s | Age ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Once A | 500 | 32 | 40.41 | 2,605 | 8.04 | 141.6 | 197.0 | 8,182.8 | 8,150.8 | 231 |
| Once B | 500 | 25 | 40.33 | 917 | 5.20 | 68.8 | 164.2 | 8,184.2 | 8,180.7 | 195 |
| Only A | 180 | 8 | 19.97 | 1,791 | 5.45 | 200.6 | 322.7 | 8,186.2 | 8,146.6 | 217 |
| Only B | 180 | 11 | 20.95 | 493 | 1.85 | 48.0 | 92.7 | 8,182.6 | 8,140.8 | 249 |
| Once C | 500 | 24 | 41.15 | 1,380 | 8.37 | 143.4 | 675.2 | 8,176.3 | 8,166.9 | 207 |

All five runs reconciled 2,523,136 events and SQL receipts including
seed, 5,046,272 units, no duplicate inputs and zero HTTP errors.
All completed the frozen scan. Only B had 95 dispatches more than
50 ms late in stage three. Do not treat these fixed offer rates
as measured saturation throughput.

Only A and B reduced mean Read after Version during engine commits
to 4.43 and 5.10 ms. At the same time the mean outside those
commits rose to 3.20 and 3.32 ms. With fewer onsets, a handful of
long queues mattered more. In Only A, stage five saw four onsets.
Two fell in PostgreSQL write bursts at 212.74 and 225.14 s from
the start of offers. Eight of ten slow log queue syncs overlapped
such bursts. The regular SQL projection was still writing. Keep
the original storage interval. A shorter interval has not reliably
improved end-to-end latency on this host.

The worst Once C stage was the fifth. A six-commit group ran
from 246.681 through 247.618 s. Acquisition crossed the episode
threshold at 246.723 s. The second commit lasted 576 ms. A full
sync on the storage .rocksdb directory started at 246.758 s and
lasted 529 ms. A 155 ms log queue sync ended at nearly the same
instant. The directory call started **after** onset and cannot
explain its beginning. This was an outlier. Across the other
four runs the longest scored directory sync was 43 ms. A slow
call includes time descheduled in the guest. There is insufficient
evidence to attribute that delay to physical media.

Long sync calls (`raw/connection-sync-local.jsonl`) gives counts
and maximum µs for directory syncs, then every scored sync at least
20 ms as start, end, call type and path under /tmp with identifiers
removed. Spot gives the six engine starts, ends and mutation byte
counts. The call counts by file class reconcile to the previous
sync statistics.

## Data

Rows (`raw/connection-fill-local.jsonl`) use µs for interval
boundaries relative to the first offer. Engine gives counts of
groups with one through the largest observed size (at least four bins), selected by first start in
scored time. GroupUS sums their durations. Each event has onset
then a row per offset containing sampled active, Version, Head,
Stage, Commit and unknown µs followed by wall µs in engine commits,
groups and audits. Totals sum each offset over events.

Pooled groups requests by acquisition under 5 ms, 5 to under 50 ms
and at least 50 ms. Count and wait are request count and summed
acquisition µs. Remaining fields are counts at dispatch, with
active calls counted each time observed. Joint gives per-stage rows
for neither, engine only, audit only and both at acquisition. Each
row holds count, summed Head, Version, Commit, Stage, Serve and
acquisition µs and count with Head at least 20 ms.

Periods follows [ACK timing](ACK_VISITS.md) in ten-second scored
bins. Each bin contains grant count, event count, total age µs,
summed Pull, Apply, ACK and same-shard gap µs, sum of grant distances
and sum of squared gap µs. Trial and io follow the
[previous format](LOG_SYNC.md#data). Pgcache A–C use the existing
trial rows. For Once and Only, ack is the VISIT rate, observations
is empty and b is null. Passive gives per-second completion counts,
the difference series and its ten-second means.

## AddItem without concurrent delivery

Keep the Once configuration (500 ms storage interval) and isolate
the command path. Start the subscriber only after the last HTTP
response of all six stages. This removes Pull, SQL projection and
ACK together, including their CPU and I/O competition. It also
removes the short waits for settlement between stages. It does
not identify which removed operation costs most. The writer still
reads stream state and commits through the direct FDB client.

Apply [the deferred patch](raw/local-deferred.patch) with
`patch -p1 -F0` after the quiet patch in a fresh disposable copy.
Include stamped.sh alongside _dense. Use the same binary selection
as Once. Keep FDB_DEFER=0 so the six-stage offer loop runs. The
subscriber launcher waits for a file in the fresh container. The
collector creates it only after readK6 has consumed all responses
and a post-load read has checked that ACK is still at seed. Check
that no VISIT precedes CLOSED, that no progress, status, backlog
or audit sample occurs during offers and that all 2,457,600 new
events are delivered afterward. Keep the indexed checks and the
independent frozen scan. Never use this fixture to qualify live
delivery or as a production lease setting.

Use the same 8,192 requests/s, six 50-second stages, first ten
seconds excluded per stage. Compare with Once A–C above. Wait is
sampled HTTP connection acquisition. Head is mean stream read time
after Version, grouped by whether acquisition occurred during a
storage engine commit. Drain includes the first post-load progress
read, subscriber startup and polling at 200 ms intervals.

| Run | Minimum HTTP/s | Worst p95 ms | Worst p99 ms | Mean wait ms | Wait ≥50 ms | Head outside / inside ms | Drain s |
|---|---:|---:|---:|---:|---:|---:|---:|
| Write A | 8,191.4 | 34.6 | 53.1 | 1.05 | 52 | 0.82 / 15.91 | 44.75 |
| Write B | 8,191.0 | 30.1 | 43.2 | 0.73 | 7 | 0.71 / 14.89 | 43.71 |

Both runs returned every response successfully with no slow
dispatches. CLOSED saw 2,523,136 committed and only the 65,536 seed
events acknowledged. First visit returns followed by 600 and 307 ms.
Both ended with 2,523,136 ACKs and SQL receipts, 5,046,272 units,
zero duplicates, no invalid or missing outcomes and a successful
frozen scan. The backlog during offers is intentional. Customers
waiting for projections would experience the delay.

In each run 61,440 scored samples contributed to acquisition
timings. With delivery overlapping in Once A–C, 917–2,605 waited
at least 50 ms, and the worst stage p99 ranged from 164 to 675 ms.
The two deferred runs had much shorter queues at the same offered
rate. The PostgreSQL cgroup wrote about 4 MiB during offers in
each deferred run compared with 3,891–3,899 MiB in Once. The FDB
container still wrote 5,758–5,768 MiB compared with 5,841–5,866 MiB.
Stream reads during engine commits still took much longer than
those outside. This direct single-VM test shows contention with
concurrent delivery even without diagnostic queries. It does not
measure peak capacity or justify delaying production delivery.

Deferred rows (`raw/local-deferred.jsonl`) follow the trial and
joint formats above. Closed gives time in µs relative to the first
stage, committed and acknowledged counts. Visits gives count, first
and last return µs. DrainNS is elapsed time from CLOSED's timestamp.
Per-stage drain is null. I/O rows (`raw/local-interference.jsonl`)
include the three Once controls. Whole brackets all offers, including
warmups, with the nearest samples outside the interval. Top lists
up to three longest scored syncs of at least 20 ms with start and
end µs, kind and path. Each pair of sample vectors gives FDB then
PostgreSQL. Fields are µs before and after the interval, cgroup
write bytes, guest device write and discard bytes and flush ms.
The guest device is shared. Do not sum its two observations.

## Shorter storage interval without delivery

Repeat the [storage interval comparison](ENGINE_COMMITS.md#change-under-test)
on the deferred fixture. Use Write B above, Small A, Small B and
Write C in order. Only Small adds `--knob_storage_commit_interval 0.18`
to the storage server. Run the RocksDB race tests first. Require
lower mean acquisition wait, fewer waits of at least 50 ms and
lower worst stage p99 in **each** adjacent pair. Reject more than
10% extra scored RocksDB WAL syncs or 10% slower final drain, any
HTTP error or slow dispatch, or a failed final check. Keep every
stage, including the first.

| Run | Storage ms | Group s | Head inside ms | Mean wait ms | Wait ≥50 ms | Worst p95 ms | Worst p99 ms | WAL syncs | Drain s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Write B | 500 | 32.87 | 14.89 | 0.727 | 7 | 30.08 | 43.15 | 1,310 | 43.71 |
| Small A | 180 | 15.23 | 1.66 | 0.063 | 4 | 16.68 | 25.64 | 1,333 | 44.15 |
| Small B | 180 | 14.89 | 1.88 | 0.245 | 144 | 18.41 | 86.94 | 1,332 | 44.13 |
| Write C | 500 | 33.44 | 15.38 | 0.990 | 94 | 32.91 | 52.66 | 1,308 | 43.95 |

All 2,665 scored groups in Small contained one commit. Write B
and C had 869 triples and two doubles combined. At 180 ms mean Head
during a commit fell by 88–89%, while Head outside rose from
0.71–0.75 to 1.36–1.49 ms. Worst stage p95 fell in both comparisons.
Small B failed on long waits and worst p99. Keep the default. All
four runs delivered at least 8,189 HTTP responses/s within every
scored stage, with no HTTP errors or slow dispatches. Each matched
2,523,136 outcomes, receipts and ACKs, 5,046,272 units, zero
duplicates and the final frozen scan. See the deferred rows above.

In Small B, **all 144** long waits were due between 44.899 and
45.504 s from the first stage start (rounded). The mean wait in
a 25 ms bin first crossed 50 ms at 44.900 s. In the preceding
50 ms, no engine commit ran. A transaction log queue sync lasted
26 ms from 44.840 s. The surrounding virtual disk samples recorded
only 3 ms of flush time, so the sync duration alone cannot establish
a device stall. The next 50 ms included 29.5 ms of engine commit.
Requests due at 45.250–45.300 s took 114.2 ms on average, including
95.4 ms for acquisition after dispatch and 16.9 ms of service.
A short queue can dominate this metric even after the original
multi-commit groups disappear.

Queue detail (`raw/deferred-queue.json`) gives the first and last
scheduled µs of slow samples and the onset windows in the format
above. Each 50 ms bin contains scheduled start µs, count, slow
count and mean µs to dispatch, acquisition and response from due
time, followed by mean Serve, Read, Stage, Commit and Version µs.
Read includes Version. All clocks are relative to the first stage.

## Connection limit with 180 ms storage commits

Repeat the **deferred** method above at 180 ms in order Small B,
Wide A, Wide B, Small C. Small B is the previous run. Compare adjacent
pairs. Rebuild the offer binary with [timeline sampling](OFFER_TIMELINE.md)
and use `FDB_BOUNDED_OFFER=320` for Wide. This sets active and idle
HTTP/1.1 limits in the local load generator. Small keeps 192.
The maximum mean occupancy budget at 8,192 requests/s rises from
23.44 to 39.06 ms per connection use. Keep the arrival schedule,
writer, CPU, PostgreSQL settings, instrumentation and final checks.
Require lower mean acquisition, fewer waits of at least 50 ms and
lower worst stage p99 in both pairs. Reject a rise above 10% in
mean handler duration, WAL sync count or drain, any slow dispatch,
HTTP error or incomplete reconciliation.

| Run | Connections | Mean wait ms | Wait ≥50 ms | Mean handler ms | Worst p99 ms | Min HTTP/s | WAL syncs | Drain s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Small B | 192 | 0.245 | 144 | 3.497 | 86.94 | 8,191.4 | 1,332 | 44.13 |
| Wide A | 320 | 0.160 | 92 | 3.838 | 74.68 | 8,189.6 | 1,333 | 44.35 |
| Wide B | 320 | 0.013 | 0 | 3.680 | 26.21 | 8,188.8 | 1,333 | 47.41 |
| Small C | 192 | 0.551 | 211 | 4.190 | 107.83 | 8,173.7 | 1,335 | 44.40 |

Both comparisons passed, with handler time up 9.74% in Wide A and
down 12.18% in Wide B. Each reconciled 2,523,136 events, ACKs and
SQL receipts including seed, 5,046,272 units, zero duplicate inputs
and the frozen scan. No errors or slow dispatches. Keep 320 selectable
for local diagnostics. The earlier Small A reached 25.64 ms worst
p99 with 192. Host variability remains large. This trial cannot show
that more connections raise FDB capacity or help concurrent delivery.

For each scored ten-second window take the 26 slowest of 2,560
sampled responses through headers. In Wide B those 624 samples
averaged 28.60 ms, with 0.21 ms waiting for a connection, 18.92 ms
reading the head after Version and 7.30 ms in Commit. Wide A averaged
33.54 ms, with 4.48, 19.06 and 7.62 ms respectively.

Use the independent [native trace](FLOW_YIELD.md#match-a-single-call)
for each of the 4,800 tickets per run. All matched. Of 3,840 scored
handler starts per run (3,839 in Small C, where a stage-five start
fell 62.425 ms after the boundary), 8, 22, 16 and 20 respectively
took at least 20 ms in Head after Version. Of their summed native
round-trip time, 77%, 82%, 80% and 86% fell before storage endpoint
receipt or after AfterRead. The two clock offsets cancel in the
sum. The RocksDB Reader itself averaged only 16–23 µs. These few
slow calls locate the delay outside the reader but cannot separate
socket waits, scheduling and other work in FDB.

Width rows (`raw/deferred-width.jsonl`) give all and tail sums,
then the same two rows per stage. Each holds count and summed µs
for total, dispatch, acquisition after dispatch, handler, Version,
Head after Version, staging, commit and residual outside the handler
after connection acquisition. Check all rows against the joint
sums above. Clock bounds are µs before rounding allowance. Totals
group tickets by neither, engine, audit, both, slow Head and remaining
Head. Each row gives count, summed Go Head after Version, native
Get, native round trip and seven consecutive trace legs in µs before
offset correction. Use the deferred and I/O rows above for the full
trial results.

See [head reads after storage commits](COMMIT_RETURN.md) for the
next interval comparison and a failed scheduler experiment.
