# Cost of the Gateway boundary and transaction grouping

Use the [four-shard layout 11 configuration](HYBRID_CAPACITY.md) with
four concurrent delivery workers, 16 creators and 128 appending writers.
Keep one generated AddItem call per item. The command path, event
count, SQL persistence and final checks remain the same. The Gateway
uses the generated ClusterService interface in both cases.

```sh
export HYBRID_POOL=1 HYBRID_SWEEP=hold HYBRID_PROPOSE=all
export HYBRID_APP=1 HYBRID_RECENT=1 HYBRID_BULK=1
HYBRID_TRANSPORT=local ../../bin/fleet-lock bash hybrid.sh
HYBRID_TRANSPORT=group ../../bin/fleet-lock bash hybrid.sh
```

## Bypass only the loopback HTTP hop

Raw results (`raw/hybrid-boundary.txt`). Control runs 0 and 3 used
Connect over loopback HTTP. Runs 1 and 2 supplied the same Gateway
as the typed RPC client inside the process. This retains Gateway
validation, FDB transactions, command outcomes and application folds.
A fault test loses a reply and checks replay and cross-client updates
between the two paths. The application already shares a process with
the Gateway in the control. The result measures the effect of
removing HTTP and serialization locally, including any CPU effects on
other workers. It says nothing about remote round-trip latency.

| Path | Append/s | ACK/s during append | Remaining |
|---|---:|---:|---:|
| HTTP | 15,471 | 15,440 | 184 |
| Local | 15,407 | 15,358 | 336 |
| Local | 15,857 | 15,747 | 818 |
| HTTP | 14,523 | 14,454 | 544 |

Pooled append throughput rose from 14,982 to 15,629/s (+4.3%).
One pair even favored HTTP. Dropping this boundary alone does not
reach the objective. Keep Connect in the next comparison.

## Group independent proposals

Each Gateway request still has its own result and retry identity.
Runs 1 and 2 send already validated requests to the existing bounded
per-shard FIFO. A worker takes up to 32 distinct streams, 256 events
and 1 MiB per group without waiting to fill it. Read all heads and
outcomes concurrently in one FDB transaction. Use a common transaction
stamp and consecutive ordinals across new events. An empty decision or
replay consumes no ordinal. Each command retains the position of its
last event. Rebuild all offsets after an FDB transaction retry.
An invalid version aborts the group and retries each member separately.
An uncertain outcome returns Unavailable for ordinary idempotent
recovery. The queue is experiment-only and has no cross-process owner.

Expect fewer commits to release CPU for delivery, but one transaction
at a time per shard could increase queueing and head-of-line blocking.
Compare both orders at the same offered concurrency, including p95,
p99, ACK rate and remaining backlog. A reduction in commits alone does
not justify adoption. BATCH reports dispatch groups and their member
count before storage retries. Require exact final reconciliation.

Grouped run (`raw/hybrid-group.txt`). With a single dispatcher per
shard we sent 163,840 commands as 23,186 and 23,242 groups in the
two runs. Average width was 7.1. Append rates were 14,321 and 12,608/s
against 14,923 and 13,708/s in their paired controls. Live ACK rates
were 14,309 and 12,596/s. Do not select this mode. Check whether four
independent queues per shard can retain some grouping while overlapping
storage waits. No log format change or change to the number of shards.

```sh
HYBRID_TRANSPORT=split ../../bin/fleet-lock bash hybrid.sh
```

Split run (`raw/hybrid-split.txt`). Route a cart to a stable CRC32
bucket inside its shard. Four queues dispatched 57,922 and 58,002
groups for 163,840 commands per trial. Width fell to about 2.8.
Append rates were 14,415 and 14,547/s against 15,507 and 13,953/s.
One order favored splitting. The other did not. Live ACK rates
were 14,406 and 14,537/s with three and seven rows remaining at
the last append. Drain includes joining all workers, including
empty polls. The first control took 994 ms for this step.

Pooled command rates below combine counts over elapsed time.
Latency columns show the range of per-block p95 and the maximum
per-block p99 across the eight append blocks in each arm.

| Series | Path | Creates/s | Appends/s | p95 ms | Highest p99 ms |
|---|---|---:|---:|---:|---:|
| Local | HTTP control | 7,543 | 14,982 | 12.6–15.4 | 20.6 |
| Local | In process | 8,393 | 15,629 | 14.2–18.9 | 24.0 |
| Group | HTTP control | 7,518 | 14,290 | 13.4–18.2 | 25.2 |
| Group | One queue | 4,424 | 13,410 | 12.0–17.2 | 27.4 |
| Split | HTTP control | 7,784 | 14,689 | 12.8–16.5 | 25.0 |
| Split | Four queues | 5,966 | 14,481 | 12.7–14.9 | 23.6 |

Retain independent commits as the baseline. Neither grouping strategy
improved both orders. Both hurt new cart throughput. All 12 trials
passed the final SQL, ACK, history and audit checks. No public API
or command-line default changed. These runs use short, closed-loop
periods and a single host. No sustained-capacity claim follows.
