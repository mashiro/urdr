# Inside the FDB commit future

**The future accounts for almost all of the residual.** Even with
loopback HTTP, at least 93.8% of that future interval elapsed between
submission return and the Go readiness observation. The trace cannot
separate server work from client dispatch. At 32 VUs the slowdown
recurred and a fresh database did not restore the initial rate.
Keep the existing settings.

## Predictions before running

On c2928d6 the residual after subtracting decision callbacks averaged
64–66% of transaction time at 256 clients. The cached 3ce230b69616
database.go calls CreateTransaction once then runs the callback and,
on success, tr.Commit().Get() inside retryable. OnError().Get() and a
new callback can follow an error. transaction.go submits to C and wraps
the future. futures.go tests readiness, registers a callback on the
pending path, locks a mutex until unlockMutex in fdb.go signals, then
checks the C error. This leaves several possible contributors.

1. Predict Commit through Get return exceeds half the residual on each
   measured 128/256 direct and HTTP pass. Reject on any pass at or below
   half. Use sums over matched windows, including all attempts.
2. Predict most of that interval precedes the Go readiness signal after
   submission. Reject if the submit-return to signal interval is at most
   half the total. The signal includes callback dispatch. Time from signal
   to Get return includes wake-up and checking the result.
3. Compare against an unmodified binding. Flag consistent losses above
   5% in rate or increases above 5% in p95 across both paired runs.
   A noisy comparison cannot establish negligible overhead.
4. If growing history alone explains the earlier 32 VU fall, the return
   should remain slow after a pause and a fresh cluster should restore
   throughput. Recovery without resetting history or continued poor
   throughput on reset weakens this explanation. CPU and storage share
   the same VM throughout. Make no tuning changes.

## Reproduce locally

Use the offline prerequisites in [LOCAL_COMMIT.md](LOCAL_COMMIT.md)
and a clean experiments/foundationdbcart directory. Run each command
to completion before the next. The scripts use the local Docker socket
on arm64 with an 8 CPU, 8 GB VM. No pulls or published ports. Every run
gets an internal network, three FDB 7.4.8 containers with double SSD,
three coordinators and the previous low memory limits (960 MiB per
server, 128 MiB cache). FDB recommends more memory. All volumes share
the VM. The script removes its Docker resources on exit. Build outputs
and captures are private to .local.

```sh
cd experiments/foundationdbcart
export MISE_OFFLINE=1
bash local-build.sh
python3 -u future_app.py history >.local/history
python3 -u future_app.py fresh >.local/fresh
bash future-build.sh
python3 -u future.py test >.local/futuretest
python3 -u future.py measure >.local/measure
python3 -u future.py fault >.local/fault
python3 -m unittest future_report_test
python3 future_report.py .local/measure
```

The second build copies the pinned Go module source into .local, applies
[future.patch](future.patch) there and uses a private modfile replacement
only for the probed test binary. The original binary uses the untouched
module. The cached module is mounted read-only. No changes to application
storage, commit guarantees, retry conditions, versions or command IDs in
the App. Repository-wide checks can fetch dependencies and were excluded.
The normal package sweep also skips this experimental directory.

## What the timestamps mean

The original trial measures Transact wall time less the sum of decision
callback durations per call. The new clock starts immediately before
Commit. The three intervals, using monotonic time, are

- **Submit** through Commit returning its future. Includes entering C,
  submission, future construction and any scheduling delay.
- **Pending** until the existing readiness callback enters Go and records
  a timestamp just before unlocking the existing mutex. On an already
  ready future we timestamp the successful readiness check instead. Both
  are observations after readiness. This includes callback registration,
  client networking, server work and any delay reaching Go. It cannot
  identify the instant of server durability.
- **Resume** through the existing error check and Get return. Includes
  mutex handoff, scheduling and C error retrieval. This is an upper
  bound on scheduling after the signal, not a scheduler trace.

The patch records the split using the same single callback and mutex
protocol, with an extra integer beside the mutex. No additional wait
or polling. The transaction loop still receives the original error.
An observer after Get adds fixed histogram and per-second counters.
That cost, setup and OnError waits remain in residual outside the
three intervals. Original and probed clients both use the earlier
service timers. The binding sees every Commit attempt. Failed callbacks
without a Commit do not create samples. Compare summed future intervals
against summed residual across the same stage. Means use integer
microseconds, percentiles use histogram bin ceilings. Never subtract
percentiles.

## Matched workload

The commit-only workload uses the same per-stream ten AddItem writes,
fixed key widths, 80-byte payload, 16-byte event, four writes, real FDB
and loopback Connect or direct service call as the prior sweep. Every
run has a distinct leading stream digit. Four successive client
processes share one growing cluster. Each has a 3 CPU cap, two 3 s
warm-ups at 32 and four 12 s measured stages. Runs 1 and 2 use 128
direct, 128 HTTP, 256 HTTP, 256 direct. Runs 3 and 4 swap 128 and 256.
Original, probed, probed, original order matches the path order within
each comparison and reverses which build runs first. Sustained drift,
different numbers of records and cache state can still affect results.
Replay responses require pinned history and counter reconciliation.

## App return to 32 VUs

History run (`raw/future-history.log`) and fresh control (`raw/future-fresh.log`).
Both used the original binding with service timers, one API restarted
at every stage, one gateway and one SQL subscriber. The load is the
same command-ID cart mix, two queries, ten adds per cart, 160 idle
connections and 10 s warm-up as in LOCAL_COMMIT. All measured stages
ran 30 s. Each VU creates new carts. Returning to 32 does not read
ever longer individual streams. The subscriber continues polling
through the 30 s pause. The fresh control restarts the entire cluster,
apps and PostgreSQL with new volumes on the same VM.

|Stage|VUs|Adds/s|Add p95/p99 ms|Mean read ms|Mean residual ms|Mean Transact ms|
|---|---:|---:|---:|---:|---:|---:|
|Initial|32|2021.4|20.25/32.53|1.54|4.43|5.99|
|Raise|128|2289.0|63.07/105.32|6.09|11.05|17.16|
|Raise|256|1531.4|200.53/700.65|18.24|31.01|49.28|
|Return|32|1050.7|37.25/62.16|3.13|6.91|10.08|
|After pause|32|1479.7|26.37/49.28|2.19|5.24|7.45|
|Fresh control|32|1166.5|29.61/49.20|2.73|6.97|9.73|

The 48% fall repeats the earlier 2,071 to 1,064 drop. Both read and
residual increased. Rate recovered 41% with history retained, then
remained 42% below the initial rate on a fresh database. Growing
history alone is insufficient. This single ordered comparison cannot
exclude a history contribution or distinguish VM load, background
work, cache effects, placement, disk service or thermal conditions.
No evidence supports a setting change here.

All 988,717 checks passed including warm-ups. Every stage drained.
Final receipts were 299,132 and 51,863 with 271,740 and 47,121 units.
Both SQL audits matched quantities, SKU totals and progress. No
service conflicts or callback retries were observed. PostgreSQL fsync
and synchronous_commit were on.

## Commit measurements

Combined client and server log (`raw/future-measure.log`). Each interval
line gives run and epoch milliseconds at start and end. The future line
records failed Get count and histograms per attempt. Second lines record
epoch second of completion, count and sums of whole and pending
nanoseconds. Sweep lines retain the [earlier format](LOCAL_COMMIT.md).
Service retries and conflicts are cumulative per process.

Across all eight instrumented stages Commit through Get consumed
99.96–99.98% of the summed residual. Pending consumed 98.4–98.7% of
the whole interval directly and 93.8–95.3% over HTTP. Neither rejection
threshold was reached. The mean resume fraction was larger on the HTTP
path. At 256 clients resume p99 was 1.79–2.43 ms direct and 6.14–7.17 ms
HTTP. This leaves room for scheduling and contention in the shared Go
process but little residual outside the future. No instrumented stage
had a commit error or extra callback. These proportions do not describe
retry storms, Ack or the end-to-end AddItem RPC.

Pairs in rate and client p95 columns are original/probed. Share divides
the whole interval sum by residual. Stage means follow. Times are ms
except submit in µs.

|Probed run|Path|Clients|Success/s|Client p95|Share|Submit µs|Pending|Resume|Whole|Whole p95/p99|
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
|2|direct|128|8357/7314|41.0/41.0|99.97%|3.1|11.46|0.18|11.65|31.7/77.8|
|2|HTTP|128|6619/5033|45.1/61.4|99.96%|1.4|13.69|0.90|14.59|36.9/73.7|
|2|HTTP|256|5855/6207|110.6/81.9|99.98%|1.2|22.00|1.22|23.23|55.3/81.9|
|2|direct|256|6851/6751|98.3/86.0|99.98%|1.2|22.34|0.29|22.64|57.3/94.2|
|3|direct|256|8024/8397|77.8/63.5|99.98%|0.9|18.05|0.24|18.30|45.1/73.7|
|3|HTTP|256|6146/6450|86.0/81.9|99.98%|1.2|22.47|1.12|23.59|57.3/81.9|
|3|HTTP|128|6229/6148|45.1/47.1|99.96%|1.2|12.34|0.72|13.06|34.8/53.2|
|3|direct|128|6518/6891|47.1/49.2|99.97%|0.9|12.58|0.18|12.76|36.9/69.6|

No path and level exceeded the 5% regression threshold in the same
metric twice. This is weak evidence about overhead. The first 128 HTTP
pair lost 24% in throughput and its p95 rose 36%. The second lost 1%
and its p95 rose 5% or less. Both 256 HTTP comparisons favored the
timed build. Variation is larger than a small timer effect and the
split describes the measured binary only. The patch changes the size
of the callback signal for all pending futures, including reads, even
though it records timestamps only on the commit path.

The 16 measured stages returned 1,297,734 successful responses
(640,834 probed), no replays and no service version conflicts. The
original binary had 29 extra callbacks in the first warm-up and none
afterwards. There were no additional retries in measured stages.
Trial tests (`raw/future-tests.log`) passed with the patched binding.
In the separate fault run (`raw/future-fault.log`) the original durable
commit followed by callback replay again produced zero counted events
and one SQL receipt. The outcome, history, feed and receipt positions
agreed. The FDB cursor reached the SQL stamp after subscriber restart,
with the same response token on resend and one unit in totals.

## Server alignment

The default FDB XML trace supplied roughly five-second ProxyMetrics
and TLogMetrics without polling during the load. The runner extracts
selected fields after the run, retaining the cumulative counter from
each rate/roughness/counter triple. Match by epoch time within the
shared VM. Keep only whole proxy intervals inside a measured arm and
only whole one-second client completion buckets inside each interval.
The ten resulting comparisons each cover four seconds of client
completions. They are not request-level matches. Log samples are
within 250 ms of the proxy endpoint. Each row uses maxima over the
three logs independently.

Txn and batches are cumulative In less Out at the proxy sample,
including in-flight work. Version gap is Version less QueueCommittedVersion.
Bytes is BytesInput less BytesDurable. Neither difference measures
individual commit latency. QueueDiskBytesUsed in the raw log is disk
occupancy. None of these counters measures an individual flush.

|End epoch|Run|Path|Clients|Completions|Whole ms|Pending ms|Txn|Batches|Logs|Version gap|Bytes|
|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
|1797184890.93|2|direct|128|27420|12.78|12.58|61|1|3|28172|31118487|
|1797184900.93|2|HTTP|128|18454|16.68|15.58|0|0|3|0|23477411|
|1797184910.93|2|HTTP|256|26678|22.52|21.19|0|0|3|0|30801189|
|1797184915.93|2|HTTP|256|26039|21.44|20.25|159|4|3|5982|33744904|
|1797184925.93|2|direct|256|22942|28.27|27.98|0|0|3|0|32562403|
|1797184945.93|3|direct|256|30353|20.76|20.54|256|4|3|16983|39493536|
|1797184955.93|3|HTTP|256|25185|23.94|22.77|176|3|3|0|31794273|
|1797184965.93|3|HTTP|128|24934|12.86|12.14|0|0|3|6502|31797797|
|1797184970.93|3|HTTP|128|23574|13.52|12.81|22|1|3|0|33260002|
|1797184980.93|3|direct|128|20594|16.62|16.36|0|0|3|0|34413600|

The longest aligned mean (28.27 ms) ended with zero proxy gap and
zero log version gap. Another 256 direct sample averaged 20.76 ms
and ended with 256 transactions and four batches outstanding. One
proxy on host 1 covered the measured probe windows. Its cumulative
TxnConflicts rose from 30 to 76 between epochs 1797184885.93 and
1797184980.93 despite no matching client callback retries. The proxy
covers other work too. TxnCommitErrors and TxnRejectedForQueuedTooLong
remained zero there. These sparse endpoints miss spikes and do not
exclude queueing. No attribution to log disk, EBS, proxy, network or
client dispatch follows. The next discriminating evidence would be
server-side batch residence and flush durations linked to the same
commit batches. Preserve synchronous commits and deduplication.
