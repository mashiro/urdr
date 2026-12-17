# Moving the transaction directory off the writable layer

Test whether avoiding the container writable layer makes the
[transaction sync path](SYNC_RECOVERY.md) faster. Use the unpinned
[Leader procedure](LEADER_TIME.md) and no artificial delays. First
use the existing layout. Then add `-v /tmp/txn` to the trial container
only. This creates a fresh anonymous Docker volume. The whole
transaction process directory moves, including the queue and its
SQLite files. Both arms still share a guest disk with storage.
Neither isolates a physical device or tests a different durability
policy.

Before starting FDB run [this check](raw/queue-volume-check.sh) with
layer or volume. A volume check on the original layout failed as
expected. The actual volume was empty on ext4, mounted on the same
guest vda device. Verify the recorded volume ID is absent from
`docker volume ls -q` after the trial container exits with --rm.
The first volume attempt stopped before container creation because
less than 12 GiB was free. Retry once space is back. Check the
volume was removed after settlement.

Time all successful logqueue .fdq syncs starting in the six scored
40 s intervals. Use nearest-rank percentiles. Require less summed
time in calls lasting at least 20 ms and lower p99.9. Also require
fewer slow HTTP samples, lower worst stage p99, at most 10% more
mean handler and drain time, no errors, sampled retries or slow
dispatch and full reconciliation. Stop on a miss.

| Layout | Syncs | p50 / p99 / p99.9 µs | Slow syncs / total ms | Slow samples | Worst HTTP p99 ms | Handler ms | Drain s |
|---|---:|---:|---:|---:|---:|---:|---:|
| Layer | 154,634 | 80 / 934 / 3,298 | 4 / 192.8 | 561 | 132.32 | 3.68 | 44.95 |
| Volume | 153,518 | 82 / 982 / 2,644 | 3 / 145.3 | 637 | 157.70 | 3.90 | 44.55 |

Reject the change. Despite shorter extreme syncs the sum across
all scored sync calls increased from 24.41 to 29.36 s. The largest
slow groups started at 275.178 and 263.395 s respectively. Neither
included a guest discard. The longest overlapping transaction queue
sync was 12.1 and 7.6 ms respectively, while mean acquisition after
dispatch reached 82 and 100 ms. Both runs verified 2,523,136 events,
receipts and ACKs, 5,046,272 units and the frozen scan. No errors,
sampled retries or late dispatches occurred. A single pair cannot
establish a general performance difference between filesystems.

Data (`raw/queue-volume.jsonl`) extends the leader rows. Queue stages,
all scored calls and the first 300 s including warmup give counts,
p50, p95, p99, p99.9 and maximum µs, slow counts, summed slow µs and
summed µs. Slow lists scored start and end µs from stage one and
queue file suffix. Swaps are changes in observed file suffix by sync
start time.

## Does adaptive batching delay recovery?

Revisit the [300 ms queue holds](SYNC_RECOVERY.md) with 320 HTTP
connections. In LongHold A the six 100 ms windows before holds had
406 queue sync starts in total. The six immediately after had only
107. FDB [updates the batch interval](https://github.com/apple/foundationdb/blob/3ce230b69616/fdbserver/CommitProxyServer.actor.cpp#L2823-L2832)
based on elapsed time. Test whether this feedback slows recovery.
In FixedHold A add `--knob_commit_transaction_batch_interval_max 0.001`
to the transaction process only. This sets the upper bound to the
ordinary 1 ms minimum. Leave the idle path unchanged. Keep the same
six permutations and real sync calls. No direct measurement of the
internal batching window was available.

Require more queue sync starts in the first 100 ms after queue holds,
fewer new slow arrivals and lower mean response in the following
500 ms starting at release, and lower worst stage HTTP p99. Allow
at most 10% higher response during queue and sham holds, drain time
or queue sync count in the first 300 s. Require the same correctness
and dispatch checks as above. Stop at the first failed pair.

| Arm | Queue calls | Slow after | Mean after ms | During queue / sham ms | Worst p99 ms | Drain s |
|---|---:|---:|---:|---:|---:|---:|
| LongHold A | 198,701 | 426/768 | 58.12 | 236.54 / 3.75 | 137.89 | 42.14 |
| FixedHold A | 188,912 | 462/768 | 62.86 | 238.94 / 4.43 | 149.94 | 58.14 |

Reject the cap. Both runs passed delivery, SQL, frozen scan, HTTP
and dispatch checks. As a follow-up, merge the actual queue sync
intervals excluding artificial waits and count the time covered in
each window. Also count sampled HTTP responses by scheduled arrival
plus measured time to headers, including those already queued.
Sum over the six queue holds, giving 600 ms exposure per row.

| Offset ms | Sync starts, default / capped | Covered ms | Sampled responses |
|---|---:|---:|---:|
| Last 100 before hold | 406 / 404 | 57.00 / 60.94 | 152 / 152 |
| 0–100 after release | 107 / 91 | 38.67 / 30.69 | 270 / 260 |
| 100–200 | 114 / 119 | 32.84 / 35.09 | 307 / 305 |
| 200–300 | 137 / 116 | 48.27 / 36.15 | 293 / 291 |
| 300–400 | 301 / 268 | 57.28 / 86.34 | 199 / 210 |
| 400–500 | 371 / 357 | 67.54 / 71.46 | 156 / 162 |

Fewer sync calls coincided with *more* completed responses. The
first 300 ms after release had 870 sampled responses with ordinary
batching and 856 with the cap. At the offered rate only about 461
new sampled arrivals were due in those windows. The system was
working off a backlog. Waiting for another queue sync occupied
little wall time in aggregate. Counting syncs alone would give a
misleading view of recovery. These are sampled client completions,
not transaction counts assigned to individual syncs.

Recovery data (`raw/queue-cadence.jsonl`) uses the sync recovery rows.
QueueCalls counts starts in the first 300 s. Cadence counts use five
100 ms bins before each hold and ten after release. Each gives union
coverage in µs, sampled responses, sync starts, sum and maximum µs
of calls starting within the bin.

[Higher direct rates](RAMP.md) test whether short recovery throughput persists under load.
