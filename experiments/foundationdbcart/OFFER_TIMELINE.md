# What preceded connection waits

The [Pull comparison](PULL_SLOTS.md) showed long client acquisition
times. Check the 192-connection HTTP/1.1 offer process against the
direct writer's head reads, storage commits and scheduler counters.
Keep one in-flight Pull and two workers. This is a timing diagnostic
at 8,192 offers/s on a shared local host. Do not use it to raise the
capacity estimate.

## Method

Start from 197987e with the [overlap setup](PULL_OVERLAP.md),
including the [head sampler](READ_BURSTS.md) without a semaphore.
Use the same three 50-second stages, warmup, live audit and SQL
receipts. In a disposable copy of this directory run these commands
in the existing build environment.

```sh
mkdir -p _sched
patch -p1 -F0 <raw/offer-timeline.patch
go test -race ./_offer ./_sched
go build -o /out/offer ./_offer
go build -o /out/sched ./_sched
```

The [probe](raw/offer-timeline.patch) writes existing mode 2 samples
in scheduled order after all offers in a stage finish and before
the original sort. Read /tmp/write-timeline before container exit.
Each FLOW row contains the scheduled Unix microsecond and offsets to
dispatch, GotConn and receipt of headers, followed by handler, head
read, staging, commit, attempt count and read version. Durations are
microseconds. Acquisition is GotConn minus dispatch. Validate 12,800
samples per stage, the exact arrival spacing up to rounding and the
original [WRITES sums](WRITE_TIMING.md) including all slow subsets.
All sampled requests took one transaction attempt.

Run timelineA then timelineB. For schedA and schedB also start
`GOMAXPROCS=1 /out/sched "$storage" "$transaction" >/tmp/sched.log &`
when starting CPU collection. Save its PID, send TERM after the
workload and export the flushed file. This reads the Linux schedstat
of the two FDB process leaders every five milliseconds. It does not
cover background storage threads. Timestamp each pair at the midpoint
between the start and end of the two reads. Check monotone counters.

## Observations

| Run | Final HTTP p99 ms | Mean age through ACK ms | Final episodes | Failed gate |
|---|---:|---:|---:|---|
| timelineA | 65.93 | 158.3 | 2 | stage 1 backlog |
| timelineB | 403.17 | 239.2 | 12 | stage 2 backlog |
| schedA | 78.76 | 150.9 | 5 | stage 2 backlog |
| schedB | 70.00 | 173.0 | 4 | stage 1 late dispatches (319) |

All four reconciled 1,294,336 events, ACKs and SQL receipts,
2,588,672 units and all 1,228,800 unseeded events through observed
ACKs. There were no HTTP errors or duplicate receipts. The largest
adjacent audit duration sum including the pause was 61.66 seconds.
One schedA storage snapshot lacked a head sample within 3 ms.

Select episodes in the final stage. Split scored time into 25 ms
bins by scheduled arrival. Select a mean acquisition of at least
50 ms after eight consecutive bins below that threshold. Require
eight bins available on each side, excluding the last eight possible
starts. This definition was chosen during diagnosis. Nearby windows
can overlap. Summarize two bins per row. For the other columns use
actual HEADS sample times and GotConn times respectively. Handler
durations for a cohort can extend beyond the bin. Count sampled
acquisitions per episode. Pool durations over individual calls.

| Start relative to threshold ms | Acquisition ms | Active heads | Acquisitions | Handler ms | Head ms | Commit ms |
|---:|---:|---:|---:|---:|---:|---:|
| -150 | 1.22 | 23.9 | 13.43 | 5.84 | 2.87 | 2.95 |
| -100 | 0.58 | 35.0 | 12.96 | 13.64 | 8.62 | 5.00 |
| -50 | 22.20 | 112.9 | 7.26 | 47.36 | 26.93 | 20.38 |
| 0 | 60.91 | 118.3 | 4.96 | 41.48 | 28.40 | 13.07 |
| 50 | 55.87 | 84.7 | 12.57 | 19.41 | 10.06 | 9.31 |
| 100 | 41.39 | 85.7 | 15.26 | 15.67 | 8.63 | 7.02 |

Across 23 episodes the writer already had more head reads in flight
before the threshold. The handler slowdown affected both read and
commit. Acquisitions then recovered while the queue was still draining.
The mean read version component in the -50 ms cohort was only 2.08 ms
of the 26.93 ms head time. It overlaps the head request.

In the 50 ms before onset, storage leader CPU use was 81.4% and
60.7% of one core in schedA and schedB. Runnable wait was 3.4%
and 3.8%, down from 4.9% and 4.6% one bin earlier. Transaction
leader CPU fell from 37.1% and 36.6% to 22.8% and 21.9%.
Use nearest samples at the edges and divide summed counter deltas
by summed measured intervals. Final-stage edges missed targets by
at most 3.31 ms. This does not show increased runnable wait for
the storage leader. Guest scheduling counters cannot exclude host
pauses or waits for I/O.

Of 628 complete scored final-stage storage intervals, 350 included
an engine commit start. They contained 20 of 23 onsets. For samples
scheduled there, 1,305 of 22,796 took at least 50 ms to acquire a
connection, versus 596 of 17,821 elsewhere. Mean acquisition was
16.39 versus 8.42 ms. These are roughly 250 ms intervals. They do
not order individual engine commits and stalled reads. The evidence
supports investigating storage work during commits. It does not
justify increasing the pool or weakening persistence.

## Data

Rows (`raw/offer-timeline-local.jsonl`) extend the progress format.
All relative times below use microseconds from the first stage start
rounded down to a millisecond. Stage indices start at zero.

* flow aligns with commitPeriods. Its first two fields sum time
  overlapping each interval from dispatch to acquisition and from
  acquisition to headers. Next come two groups selected by due time
  and GotConn time, each with count and sums of acquisition, total,
  handler, head, commit and read version. The last field counts due
  samples with acquisition at least 50 ms.
* episodes stores stage, relative onset and 16 bins starting 200 ms
  before onset. Each bin stores due count and summed acquisition,
  HEADS count, sum and maximum, then GotConn count and summed
  handler, head, commit and version. Use stage 2 for the table.
* sched follows episodes in the last two runs. Each of eight 50 ms
  rows has signed offsets at both edges, maximum probe duration,
  then storage and transaction triples of CPU nanoseconds, run queue
  nanoseconds and timeslice count. Earlier stages include one edge
  off by over 20 ms. Avoid interpreting them at 5 ms resolution.

See [engine commit timing](ENGINE_COMMITS.md) for the finer storage trace.
