# Separating SST removal from space reclamation

[Storage profiles](RUN_LOOP.md) repeatedly showed slow requests
around 249 s. [File removal traces](FILE_REMOVALS.md) showed SST
deletions shortly before large guest discards. Test whether changing
when the filesystem can reclaim an unlinked SST changes those bursts.

## Probe

Use the existing [Leader A and B trials](LEADER_TIME.md) as historical
controls. Repeat the unpinned setup twice with one extra process in
the trial container. No fast loop profiler. Keep the original keys,
90 ms storage interval, 320 connections and six 50 s stages at 8,192
independent AddItem calls/s. Only start delivery and database checks
after the last response.

From this directory run the following before starting the trial.
Use a disposable directory for SCHED containing the leader sampler.

```sh
go test -race ./raw/_release
go vet ./raw/_release
CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -o "$SCHED/release" ./raw/_release
```

Mount SCHED read-only at /sched. Immediately after launching the
storage process, start the helper in the trial shell.

```sh
GOMAXPROCS=1 /sched/release >/dev/shm/released &
```

Export /dev/shm/released at exit. [The probe](raw/_release/main.go)
opens storage SST files read-only. Linux keeps the unlinked file
alive while an open descriptor references it. Every 125 ms plus
processing time, check names, delay closing for three seconds after
observing disappearance and close at most one per 500 ms. Never
read the contents, alter the database files or change sync calls.
The [test](raw/_release/main_test.go) first failed for the missing
probe. It checks delayed and staggered close on two removed SSTs
and ignores a log. The trial requires unique SST names and matches
each captured removal against a close by path and size. The trial
container exits with the helper. This is a diagnostic intervention
only. It adds metadata operations and holds extra space. Other
processes may also hold files open.

## Observations

Cluster successive guest discard counter increases at gaps up to
100 ms during the first 300 s. Use only timestamped device samples.
Release B also emitted a separate cgroup line for device 254:16 with
unchanged counters. Skip those continuation lines before computing
successive differences. For each run check that all group bytes sum
to the difference across the interval. Report decimal MB below.

| Run | Largest group MB | Total MB | MB at 249–250 s | Slow at 249–250 s | Slow at 248–260 s |
|---|---:|---:|---:|---:|---:|
| Leader A | 1,211 | 7,925 | 1,280 | 1/256 | 3/3,017 |
| Leader B | 1,603 | 7,969 | 1,642 | 93/256 | 364/3,016 |
| Release A | 334 | 7,391 | 126 | 0/256 | 9/3,016 |
| Release B | 263 | 7,255 | 41 | 0/256 | 30/3,016 |

The fixed windows are exploratory, chosen after Release A. Count
all sampled requests due in each window taking at least 30 ms,
including warmup. The longer interval includes the next stage and
the delayed closes. The driver pauses briefly between stages.
Device samples bracket each window. These counters are guest-wide,
and include other processes and filesystem activity.

In each Release trial all 30 SSTs removed during offers and 17
afterward matched a close. Delay from unlink return to close start
ranged from 3.01 to 11.14 s. Peak extra allocated bytes estimated
from unlink to close were 881 and 882 MB, including settlement.
Across the 30 close intervals padded by 100 ms on either side,
2/1,536 and 26/1,535 samples were slow. No sampled requests in
similarly padded SST removal clusters were slow in Release.
Spreading releases eliminated the large burst near 249 s in both
runs. It did not eliminate all long delays.

| Run | Slow scored / including warmup | Worst stage p99 ms | Minimum HTTP/s | Drain s |
|---|---:|---:|---:|---:|
| Leader A | 882 / 898 | 270.79 | 8191.475 | 48.97 |
| Leader B | 312 / 583 | 34.64 | 8190.600 | 50.09 |
| Release A | 560 / 604 | 232.34 | 8190.750 | 43.91 |
| Release B | 190 / 223 | 40.79 | 8190.050 | 50.87 |

In Release A the group starting at 129.694 s had 209 slow samples
and zero discard bytes. A transaction queue sync took 339 ms and
an overlapping storage WAL sync took 323 ms. The group at 285.250 s
had 208 slow samples with no tracked sync above 7 ms. Waiting to
acquire a connection averaged 181 and 87 ms respectively. The
second release run also had a worse p99 than Leader B. The controls
preceded both treatments, and even the two control runs differed
sharply. Do not deploy this helper or infer a throughput gain.

All runs had zero HTTP errors, slow dispatches and sampled retries.
Each verified 2,523,136 events, receipts and ACKs, 5,046,272 units
and the frozen scan. Final RocksDB metrics showed no pending or
active compactions.

Data (`raw/reclamation-local.jsonl`) extends the leader rows. Matched
lists unlink start and end in relative µs, logical and allocated bytes,
normalized name and optional close start and end. Before and after
use padded unlink clusters and individual closes during offers.
Windows uses [249,250), [248,260) and [0,300) seconds. Each row gives
requested bounds then device bounds in µs, discard bytes, discard
and flush ms, sampled and slow counts. High gives peak held bytes.
SlowSync lists traced successful sync calls of at least 50 ms by
relative start and end µs and path. Bursts lists groups of at least
100 MiB and maxBurst gives the largest. Each gives relative sample
bounds in µs, cgroup and device writes in bytes, device discard bytes,
discard and flush ms, cgroup discard bytes and device flush count.

[Controlled sync delays](SYNC_RECOVERY.md) isolate queue and WAL return times and measure recovery.
