# Scheduling on the two FDB processes

The [file removal trials](FILE_REMOVALS.md) also showed long delays
without guest discards. Test whether the Linux thread group leaders
of the two FDB processes are running or waiting to run near onset.

## Probe

In a fresh eight-vCPU trial container run `sh raw/leader-test.sh`.
The [test](raw/leader-test.sh) checks 100 samples of a sleeping
process and a busy process sharing a CPU with a second busy one.
It also requires failure on a missing PID. Build [the sampler](raw/leader-sample.c)
with `gcc -O2 -Wall -Werror raw/leader-sample.c -o sample`. Mount
the containing directory at /sched. In the [Remove setup](FILE_REMOVALS.md)
run the following immediately after starting the second fdbserver.

```sh
/sched/sample "$storage" "$transaction" >/dev/shm/leaders &
```

Export the lines with a THREAD prefix at exit. Each line gives
realtime µs, read duration µs, then the two leaders' cumulative
[CPU ns, run queue ns and timeslices](https://docs.kernel.org/scheduler/sched-stats.html)
and instantaneous task state, followed by cgroup CPU and I/O
[some pressure](https://docs.kernel.org/accounting/psi.html) totals
in µs and nr_throttled. Sample every 10 ms plus probe and scheduler
overhead. This records one thread per server, not aggregate CPU.
Cgroup pressure includes the driver and helper processes. Remaining
time includes ordinary sleep and blocking. Neither a sleeping sample
nor a gap between syncs identifies a device wait. The guest cannot
resolve host scheduling. Never issue a database query to measure
these counters.

## Trial

Keep six 50 s stages at 8,192/s, ten seconds of warmup per stage,
direct independent AddItem, 320 connections, the default compaction
trigger, 90 ms storage commits, five CPU quota and 5 GiB. Deliver
only after offers. Use the [same grouping](TRACE_WRITES.md) for
samples taking at least 30 ms. Compare groups of at least eight
scored samples with no increase in guest discarded bytes from
50 ms before first due to 100 ms after last due against the rest.
Use 50 ms windows starting at offsets from the first due time.
For each boundary take the most recent probe sample at or before
that time. Sum deltas and divide by summed actual window durations.
The group label includes the full episode. Discards can happen
after onset.

Compare Leader A to Pin A and Pin B to Leader B. In Pin run
`taskset -pc 0-5 $$` in the container shell before launching FDB.
After the 40 s preparation wait, before offers, run

```sh
taskset -pc 6 "$storage"
taskset -pc 7 "$transaction"
```

Check Cpus_allowed_list in /proc/PID/status for both leaders and
the parent before offers and after settlement. Existing helpers
retain CPUs 0–5. New threads may inherit a leader mask. Other
containers and kernel tasks can share the CPUs. This tests a whole
placement policy in a single VM. It does not reserve physical cores.

Require lower leader run queue time, fewer scored slow samples,
lower worst stage p99 and fewer connection waits of at least 50 ms
in both orders. Reject errors, retries in the timing sample, slow
dispatch, incomplete verification or over 10% longer mean handler
or drain. Count slow samples during warmup separately.

## Results

Run queue seconds cover the first 300 s including warmup and short
stage gaps. Slow counts are scored samples followed by the additional
warmup samples. Acquisition counts use scored samples only.

| Run | Run queue s storage / transaction | Slow scored + warmup | Acquisition ≥50 ms | Worst p99 ms | Mean handler ms | Drain s |
|---|---:|---:|---:|---:|---:|---:|
| Leader A | 4.45 / 6.34 | 882 + 16 | 530 | 270.79 | 4.12 | 48.97 |
| Pin A | 2.48 / 5.96 | 1,525 + 64 | 375 | 171.86 | 5.16 | 56.65 |
| Pin B | 2.39 / 5.94 | 608 + 23 | 218 | 146.29 | 3.99 | 49.24 |
| Leader B | 4.53 / 6.34 | 312 + 271 | 40 | 34.64 | 3.42 | 50.09 |

Reject this placement. Storage run queue time fell 44% and 47%.
Both pinned runs had more slow samples and longer mean handler time.
Only the first pair improved worst stage p99. Pin B had to wait for
disk space before launching. Every run completed all six stages
without slow dispatch, HTTP errors, sampled retries or duplicate
projection inputs. Each verified 2,523,136 durable events, SQL
receipts and ACKs, 5,046,272 units and the frozen scan.

## Onset

Of 58 groups, 48 had no guest discard in the selected interval.
In those groups the following shares describe the storage leader
from 100 to 50 ms before first due and from first due to 50 ms later.

| Run | Groups | Running % before / onset | Waiting for CPU % before / onset | Cgroup CPU pressure % before / onset |
|---|---:|---:|---:|---:|
| Leader A | 9 | 54.4 / 70.3 | 1.8 / 3.4 | 5.1 / 14.0 |
| Pin A | 21 | 67.9 / 69.2 | 0.5 / 3.1 | 5.5 / 14.3 |
| Pin B | 11 | 59.6 / 66.5 | 0.2 / 1.8 | 3.1 / 15.5 |
| Leader B | 7 | 53.3 / 59.6 | 1.4 / 9.6 | 3.9 / 28.2 |

The only quota throttle occurred at 229.279 s in Leader A, about
497 ms after its largest group began. No other trial showed a
throttle during the first 300 s. Some long episodes showed a busy
storage leader with very little run queue delay. For example, Pin A
had 134 slow samples in a group starting at 242.553 s without
discards. In its second window storage accrued 51.89 ms of runtime
and 4 µs of CPU wait over 51.72 ms elapsed, with one additional
timeslice. Counters can charge time across sample boundaries.
This does not prove a single FDB task consumed that interval.
The 259-sample Pin A group at 249.381 s had guest discards and
20.54 ms of cgroup I/O pressure in the first window. CPU placement
alone cannot address both patterns. The next question is which
storage loop tasks occupy these busy intervals.

Data (`raw/leader-local.jsonl`) extends the [diagnostic trace rows](TRACE_WRITES.md).
Pins list the masks before and after. Throttles give relative µs and
increments. Cost gives sampler read duration p50, p99 and maximum in
µs. Total and each group window give actual start and end µs, then
per leader runtime and run queue µs, timeslices and counts of R and
D samples, then cgroup CPU and I/O pressure µs, throttle count and
maximum sample gap µs. Bins follow offsets in µs. Device matches
the [file removal groups](FILE_REMOVALS.md). IncludingWarm counts
all samples taking at least 30 ms.

[Storage loop profiles](RUN_LOOP.md) identify the recurring tree operations and test smaller updates.
