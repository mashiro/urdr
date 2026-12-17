# Recovery after a slow log sync

In [Release A](RECLAMATION.md), the transaction queue and RocksDB
WAL syncs overlapped. Distinguish waiting for one sync to return
from a guest-wide stall. Test whether a delayed queue return fills
the HTTP pool and whether a delayed storage WAL return does the same.

## Controlled delay

Use the [Leader configuration](LEADER_TIME.md) without pinning,
delayed file release or fast profiling. Apply [this patch](raw/sync-hold.patch)
to server_sync.c after [the removal patch](FILE_REMOVALS.md).
In a disposable Linux trial image compile the library as before,
then run `sh raw/sync-hold-test.sh` with it mounted at /diag.
The old probe failed to consume the queue marker. Check that each
marker survives the wrong file, affects the intended file only
once, holds for at least 100 ms and preserves five successful syncs.
Use fresh containers for measurements.

Immediately before the BURST conditional after the 40 s startup
wait in stamped.sh, start the [schedule](raw/sync-hold-schedule.sh)
in the background with stdout redirected to /dev/shm/marks. Dump
that file at exit. Each of six 50 s stages has three markers, about
16, 27 and 38 s in, in all six possible orders. For each real marker
the first matching successful call to consume it sleeps **after**
the actual sync and before returning to FDB. Only use the probe on
the two test fdbserver commands. Never skip a sync. The measured
sync duration excludes the extra wait. Parse SYNC HOLD lines
separately for the start and end in realtime ns. Require one such
interval starting within a second of each queue and wal marker.
A sham marker has no consumer. Start its comparison window at the
printed timestamp and use the nominal delay.

First use 100 ms. Then repeat with 300000000 instead of 100000000
in the patch to approximate the natural 339 ms stall. Keep the same
8,192/s independent writes, six stages, 320 connections and deferred
delivery. Only reconcile after every HTTP call returns. Use scheduled
arrival times of the one-in-32 timing sample. Slow means at least
30 ms from due to response. Count calls during each actual hold,
then **new arrivals** in the next 500 ms. Do not count earlier
requests that simply completed in the recovery period. Wait is mean
acquisition time after dispatch. Response includes dispatch and wait.

| Hold | Target | Slow during | Wait / response ms | Slow after | Wait / response ms |
|---|---|---:|---:|---:|---:|
| 100 ms | Queue | 154/154 | 28.85 / 70.36 | 44/768 | 1.32 / 6.94 |
| | WAL | 0/156 | 0.01 / 2.38 | 1/768 | 0.01 / 4.84 |
| | Sham | 0/155 | 0.01 / 3.75 | 0/768 | 0.01 / 3.75 |
| 300 ms | Queue | 461/461 | 182.46 / 236.54 | 426/768 | 44.23 / 58.12 |
| | WAL | 0/460 | 0.01 / 2.68 | 18/768 | 0.02 / 5.98 |
| | Sham | 0/462 | 0.01 / 3.75 | 0/768 | 0.01 / 3.46 |

In consecutive 100 ms windows after the 300 ms queue hold the
mean acquisition wait fell from 121 to 74, 25, 0.90 and 0.01 ms.
The first two windows had 307 slow arrivals out of 307. During
the first window the mean handler took 18.5 ms of 140.8 ms total.
After WAL holds some read delays were visible but little acquisition
delay. This isolates a sensitivity to the return of the transaction
queue sync. Artificial sleeps do not simulate a busy device, delayed
write submission, guest scheduling or effects on other processes.

## Natural delays

In the two Leader and two Release runs select every successful
transaction logqueue .fdq sync lasting at least 50 ms starting
within 300 s of the first stage and ending before 299 s. Include
warmup. Of seven occurrences, Release A at 129.695 s took 339 ms.
All 87 arrivals during that sync were slow. Mean acquisition wait
afterward was 215, 164, 113, 67 and 27 ms across the next five
100 ms windows. All 121 slow arrivals in those windows were followed
by five windows without a slow arrival. In Leader A at 229.218 s
even a 61 ms sync was followed by a full second of slow arrivals.
That episode had started 436 ms **before** the sync. Sync duration
alone cannot explain all the queueing.

## Fewer connections

Repeat 300 ms with FDB_BOUNDED_OFFER=192. Require fewer slow
arrivals and lower mean response in the 500 ms after queue holds,
lower worst stage p99, at most 10% extra mean response during queue
holds and drain, and no errors, sampled retries, slow dispatch or
failed checks. Stop at the first failed comparison.

| Connections | Slow after | Mean handler / wait / response after ms | Mean response during ms | Worst p99 ms | Drain s |
|---|---:|---:|---:|---:|---:|
| 320 | 426/768 | 12.85 / 44.23 / 58.12 | 236.54 | 137.89 | 42.14 |
| 192 | 529/768 | 10.18 / 71.15 / 82.32 | 252.39 | 210.66 | 47.55 |

Reject 192. It reduced handler time but added more time waiting for
a connection. Mean wait remained 12.87 ms even 400–500 ms after the
queue hold. All three runs had no errors, sampled retries or slow
dispatch and verified 2,523,136 events, receipts and ACKs, 5,046,272
units and the frozen scan. These are single-replica diagnostic runs
on a shared VM with a fixed offered rate. The artificial waits do not
measure how often a real device stalls.

Controlled rows (`raw/sync-recovery.jsonl`) extend the [leader rows](LEADER_TIME.md).
Times are µs from the first stage. Each marker records kind, mark,
start, end, normalized file, bins at windows in ms relative to start,
during, post (500 ms) and recovery (ten consecutive 100 ms windows
after end). Each aggregate contains sample count, slow count, µs sums
for dispatch, acquisition after dispatch, response, handler, Head
after Version and commit, then maximum acquisition after dispatch.
Natural rows (`raw/natural-recovery.jsonl`) use the same during and
recovery fields. Use half-open intervals throughout.

[Transaction directory placement](QUEUE_VOLUME.md) tests the same guest disk through a Docker volume.
