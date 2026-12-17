# Local server timing on a5f5eae

**Keep the current settings.** Log push was the largest phase but
accounted for 38–52% of pending time. Neither lower concurrency level
kept throughput reliably. Storage sync coincided with longer log waits
on a small subset of requests.

## Predictions recorded before load

The earlier 256 direct runs spent over 98% of Commit waiting for the
Go readiness observation. Test on the same double SSD configuration.

1. Expect proxy log push to average over half of pending time in each
   fully aligned high-load window. Reject on a smaller share. If samples
   have incompatible weights or boundaries, leave attribution open.
   Check batch formation separately and look for concurrent storage
   work and VM pressure. An overlapping interval cannot prove contention.
2. If excess concurrency drives waiting, 128 direct clients should keep
   at least 95% of 256 throughput and lower both client tails in both
   orders. If this fails, test 192 against 256 under the same rule.
   Require a rate gain and lower tails in both orders before testing
   a candidate on the App. Never relax replication or synchronous writes.
3. If accumulated history alone drives decay, equal-load returns on an
   aged cluster should slow and resetting volumes should restore rate
   within 10% of initial. Compare early and late windows, free capacity
   and VM activity. Flag observation cost above 5% in rate or p95 in
   both orders. Treat inconsistent differences as unresolved.

## Trial order

Use trace A and control B at 256,128,192,256. Reverse instrumentation
order with control C and trace D at 256,192,128,256. Compare each
interior stage with its adjacent outer stage (128 against the first
256 in A/B and last in C/D, the reverse for 192). Each cluster has
a three-second 32-client warm-up followed by four 12-second stages.
Require the retention criteria across both traced and control pairs.

## Follow-up prediction after A

A concurrent storage sync within a long TLog interval can be a
consequence of measuring a longer interval. Before examining start
exposure, predict that TLog waits already exposed to a storage sync
on that process at AfterTLogCommit have higher mean duration in both
traces than unexposed waits. Compare with exposure shifted 500 ms
earlier as a timing control. Require at least 30 exposed observations
per trace and a larger gap than the control. Use all logged children,
without selecting the latest, and deduplicate by TLog request ID.
This is an association test only.

## Reproduce offline

Run from a clean checkout on arm64 with the local Docker socket,
8 CPUs, 8 GB RAM, about 28 GiB free on the host, cached urdr-fdb748
(image b2c50fa27daf here), postgres:19.0, Go 1.27.5, buf, patch,
Python 3 and the cached modules in [LOCAL_COMMIT.md](LOCAL_COMMIT.md).
The builds use disabled module downloads and isolated build containers.
The experiment uses internal networks, no published ports and no pulls.
Do not run these commands concurrently. Each process removes its own
Docker resources. Use a fresh .local directory for the builds.

```sh
cd experiments/foundationdbcart
export MISE_OFFLINE=1 GOPROXY=off GOSUMDB=off GOTOOLCHAIN=local GOTELEMETRY=off
bash local-build.sh
bash future-build.sh
bash server-build.sh
python3 -m unittest server_timing_test future_report_test
python3 -u server_run.py a trace 256,128,192,256 >.local/a.log
python3 -u server_run.py b control 256,128,192,256 >.local/b.log
python3 -u server_run.py c control 256,192,128,256 >.local/c.log
python3 -u server_run.py d trace 256,192,128,256 >.local/d.log
python3 server_timing.py .local/a .local/b .local/c .local/d
grep -E 'audit|progress|free GiB|sweep' .local/[abcd].log
```

Each trial uses the three 2-CPU, 1 GiB servers from
[FUTURE.md](FUTURE.md), 960 MiB server memory and 128 MiB cache,
three logical zones on one VM. Initial status reports double and
ssd-2 for logs and storage. Replication health was still unknown at
startup. The experiment does not certify fault tolerance. The 3-CPU,
1 GiB client runs TestLocalSweep against real FDB with direct calls,
ten adds per stream and a distinct key range per stage. Both builds
use the same future timers. Trace adds client and server logging
and the sync observer together. Only .local copies of Go files change.
VM samples from /proc/stat exclude idle and iowait from busy and
use the first and last samples inside the stage. Memory is minimum
MemAvailable. Filesystem usage is VM-wide df at the last sample.
The 1 s sampler runs in both modes.

## What the trace identifies

The local binary reports FoundationDB 7.4.8, 3ce230b69616. Inspect
with `docker run --pull=never --rm --network none urdr-fdb748 sh -c
'fdbserver --version; nm -D $(which fdbserver) | grep sync'`.
Default XML included CommitDebug on internal requests. The cached
Go binding exposes SetServerRequestTracing (406). Use it and
SetDebugTransactionIdentifier on every 128th commit attempt before
starting the timer. TransactionBeingTraced maps the cart label to
ServerTraceID. Follow CommitAttachID from there to the NativeAPI
ID, then to the batch, then to each TLog child. Exclude resolver
children. Require one path to the batch, ordered boundaries and
three distinct log hosts. Multiple samples can share one batch.
Only successful samples contained in the stage's millisecond bounds
enter the path analysis.

CommitDebug MonotonicTime has epoch seconds with six fractional
digits here. Time can repeat across locations in one event loop
iteration. Go projects monotonic deltas onto one Unix nanosecond
origin. The sync observer uses CLOCK_REALTIME nanoseconds. Cross-clock
order and the agreement of sampled and full pending means provide
sanity checks. Small offsets and clock adjustments remain possible.
Do not interpret microsecond differences as precise dispatch costs.

In the summary (`raw/server-timing.log`), stage rows give start/end
epoch seconds, clients, successes/s, success count, client and future
p95/p99 bin ceilings in µs, full pending mean in µs, cumulative
conflicts and callback retries, stage replays and future errors.
Sample triples give mean/p95/p99 in ms by nearest rank for quantiles.
The successive boundaries from submission return to Get are

1. issue to NativeAPI.commit.Before, send to CommitProxyServer.batcher
2. batch to commitBatch.Before, resolve to AfterResolution (also split
   at GettingCommitVersion and GotCommitVersion), process to AfterStoreCommits
3. push to AfterLogPush, report to AfterReportRawCommittedVersion
4. reply to NativeAPI.commit.After, notify to the Go ready observation,
   resume to Get return.

The push interval includes transport, scheduling and log work. For
each linked sample take the TLog child with the latest observed After
(break ties by highest server number).
Log is AfterTLogCommit to After on that child. This selection describes
a late reply without identifying a quorum or a physical durability
instant. Queue and storage are the time within that interval covered
by the union of same-process sync calls on logqueue-* and storage-*
respectively. These can overlap. The local shared library forwards
fsync and fdatasync to libc once, preserves return value and errno,
and records data file paths and boundaries in tmpfs. Calls can cover
several batches and have no transaction IDs. Sync rows pool complete
calls across hosts. They exclude other I/O paths and cannot measure
device service in isolation.

## Direct results

A and D include tracing. B and C are controls. Client times cover the
service call. Rates include construction and drain. All times below
are ms. The generated summary also includes same-window VM observations.

|Run|Clients|Success/s|Client p95/p99|Future p95/p99|Mean pending|
|---|---:|---:|---:|---:|---:|
|A1|256|11373.8|63.5/139.3|45.1/94.2|14.27|
|A2|128|9676.5|34.8/77.8|25.6/57.3|8.42|
|A3|192|9624.1|53.2/94.2|38.9/69.6|12.29|
|A4|256|8778.6|65.5/98.3|47.1/81.9|19.14|
|B1|256|6360.1|139.3/221.2|102.4/196.6|26.70|
|B2|128|4075.6|94.2/204.8|69.6/172.0|21.00|
|B3|192|4161.3|122.9/221.2|98.3/180.2|30.70|
|B4|256|5369.2|155.6/311.3|118.8/278.5|33.16|
|C1|256|7809.1|81.9/229.4|53.2/204.8|21.14|
|C2|192|6689.3|81.9/172.0|57.3/155.6|19.01|
|C3|128|5337.7|86.0/127.0|59.4/110.6|16.53|
|C4|256|7169.6|81.9/118.8|65.5/98.3|23.79|
|D1|256|8552.3|81.9/147.5|49.2/77.8|17.07|
|D2|192|6904.7|65.5/110.6|47.1/77.8|16.78|
|D3|128|6132.0|51.2/73.7|38.9/55.3|13.58|
|D4|256|6674.6|94.2/147.5|69.6/110.6|24.46|

The 128 arm retained 85%, 64%, 74% and 92% of adjacent 256 rate.
The alternative 192 retained 110%, 78%, 86% and 81%. Only A3 beat
its reference on rate and both tails. Neither passed the 95% rule.
No candidate qualified for a live App comparison. Keep settings
unchanged. These direct trials do not measure end-to-end App latency.

At fixed 256 the return lost 23%, 16%, 8% and 22%. Each trial wrote
to new streams while the database grew. Resetting volumes between A
and B still left B1 44% below A1. C1 and D1 were also over 10% below
A1. History alone fails the recovery prediction. VM busy rose from
35% in A1 to 48% in B1 despite lower throughput, then fell to 41%
in C1. Across stages iowait was 2.7–7.1%, available VM memory stayed
at least 1,786 MiB and VM filesystem use grew by 109–545 MiB between
the first and last measured endpoints per trial. Host checks reported
at least 26 GiB free. No observed space exhaustion. VM averages can
hide saturated threads, pressure inside individual memory caps,
background data movement and varying disk service. Fresh volumes
reset history, cache and placement together. Time and VM load were
measured but could not be held fixed.

A beat B at every stage. D4 lost 6.9% in rate against C4 and p95
rose 15%. No repeated 5% penalty in both orders, but large drift
makes even that paired comparison inconclusive. Sampling, trace I/O,
sync interception, the sample counter and stdout can perturb results.
The 1 s VM sampler and future timers were common to all arms.

## Same-transaction decomposition

6,358 linked samples passed the checks. The sampled means track full
pending means within 0.21 ms. Each row uses the same transactions
across columns. Log and queue overlap are nested diagnostics.

|Run|Linked|Pending|Batch|Resolve|Push|Push share|Log|Queue overlap|Notify µs|
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
|A1|1067|14.32|0.36|2.41|7.49|52.3%|5.18|2.36|8|
|A2|911|8.33|0.33|1.36|4.33|52.0%|2.97|1.35|8|
|A3|902|12.30|0.41|2.66|5.33|43.4%|3.12|0.77|8|
|A4|825|19.13|0.53|4.03|9.32|48.7%|6.78|3.32|9|
|D1|803|17.28|0.39|3.40|7.18|41.6%|4.46|1.71|13|
|D2|648|16.61|0.41|3.45|8.13|49.0%|4.56|1.69|14|
|D3|576|13.75|0.42|3.04|6.34|46.1%|3.49|0.99|14|
|D4|626|24.38|0.72|6.37|9.16|37.6%|5.36|1.66|12|

Push was the largest mean phase throughout but exceeded half in only
two windows. Reject universal dominance. At 256, push p95/p99 was
32.4/53.2, 29.5/47.7, 25.2/42.3 and 29.1/55.7 ms in A1, A4, D1
and D4. For the slowest 5% by pending time in D4, mean pending was
90.4 ms, including 33.8 push, 22.9 through resolution from batch
start and 2.2 batch formation. Only 5.5 ms on average overlapped
queue sync in the selected log interval. D4 version acquisition alone
had p99 26.4 ms and NativeAPI.Before to batcher had p99 35.8 ms.
These percentiles need not describe the same request. The native
completion to Go observation was small even there. Earlier client
network dispatch and later Go resumption are separate costs.

Across all unique linked TLog children, 202 of 11,115 in A started
the final wait during storage sync. Mean wait was 15.87 ms exposed
versus 2.85 otherwise. D had 76 of 7,959, 13.84 versus 3.11 ms.
Testing storage activity 500 ms earlier gave gaps of 1.30 and
4.39 ms versus contemporaneous gaps of 13.02 and 10.73. This meets
the follow-up prediction. Exposure was rare and the shifted control
also showed a gap. Shared stalls can lengthen both operations and
make exposure more likely. This warrants testing role separation on
independent resources, without attributing the whole tail to storage
or claiming that moving processes on one disk will fix it.

## Durability and scope

Audit captures (`raw/server-audit.log`) include warm-ups. All 1,379,710
measured calls succeeded. Zero extra callbacks, service conflicts,
future errors or replay responses, including warm-ups. No event
counter gap occurred. After each client exited, a new gateway and
subscriber drained the persisted feed into fresh PostgreSQL 19 with
fsync and synchronous_commit on. Each line below gives the common
value for successes, counted events, unique SQL receipts, quantity,
SKU total and received progress. Receipt position is primary and
(cart, version) unique. No wrong SKU or non-unit receipt was found.
The escaped FDB progress bytes matched the SQL stamp in every run.

|Trial|Count|Final position stamp|
|---|---:|---|
|A|498109|0000000009032c6a0036|
|B|250745|000000000918162c002e|
|C|346939|0000000009042d5f0036|
|D|368989|000000000903fd2c0000|

These checks establish persisted delivery for this workload. They
cannot exclude duplicate delivery attempts absorbed by SQL or reproduce
the earlier unknown-result fault. Keep auditing durable identities
when counters fall short. No hot-head, failure, physical isolation,
expansion or migration claim follows. The offline build and targeted
tests cover this private overlay. The repository check can fetch
dependencies and was excluded.
