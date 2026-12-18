# Place FDB on the other side of a private network

The [shop trials](HYBRID_SCALE_OUT.md) used loopback for all
requests. Put both FDB processes in a separate container on each
shop's private internal bridge. The joined App and Gateway, driver
and subscriber remain together. SQL accepts loopback connections
only. No host port is published. Share the PID namespace with the
FDB container for existing process CPU and IO counters. CPU cgroup
and memory samples now describe only the client container.

Keep 2.5 CPUs and 2 GiB per shop outside SQL. Allocate 1.05 CPUs and
1,280 MiB to the FDB pair and 1.45 CPUs and 768 MiB to the client
group. These separate caps can change throttling, so this comparison
cannot attribute a difference solely to the network. Each shop keeps
one single-copy database and the VM still shares physical resources.

Set HYBRID_BRIDGE=1 on the extended solo, pair and hot runs. Require
the actual FDB host in both placement checks, all correctness gates,
distinct source labels and removal of trial containers and networks.
Measure scheduled latency, transaction time, queues and throughput.
Do not extrapolate to physical machines or replicated databases.

WALL reports completions per absolute second of the shared VM.
Use elapsed monotonic time anchored at each append start. Exclude
partial seconds at both ends of the common interval. Keep COMPLETED
for per-shop scheduling analysis. This common clock assumption
does not carry to synchronized physical hosts without a skew bound.

## Isolation and capacity follow-ups

With HYBRID_OUTAGE=1 on an extended pair, suspend both FDB
processes in the first shop after four append blocks. Record the
interval after both processes report stopped and before resuming.
Require explicit zero completions in that shop and positive counts
in its peer in every whole second inside the pause. Require normal
end-to-end reconciliation after recovery. A temporary suspension
does not simulate loss of durable media or a replica election.

The first networked 40-block pair had 602/639 and 632/645 throttled
client periods. As a control, change only the client group CPU cap
from 1.45 to 2.10 per shop (replace `memory=768m cpu=1.45` in a
temporary sibling copy of hybrid.sh). This keeps aggregate quotas
at 7.8 of the VM's eight CPUs including both SQL and FDB groups.
The generator, SQL copier and App still compete within that cap.
Predict shorter scheduled queues and a final eight-block rate above
20,000/s. Reject the sustained claim if the late rate falls short,
any shared full second misses the threshold or any audit fails.

## First networked screen

Each shop received 262,144 scheduled appends after 16,384 initial
requests. Rates use block boundaries. Queue counts outstanding
arrivals at local second boundaries and lag counts pending SQL
copies at block boundaries. Both p99 columns use the worst block
in milliseconds. Read and commit cover the last eight blocks in ms.

| Shop | Appends/s | Late/s | RPC p99 | Scheduled p99 | Queue | Lag | Read | Commit |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Solo (`raw/hybrid-bridge-extended-solo-0.txt`) | 10,499 | 10,499 | 59.37 | 98.84 | 813 | 440 | 1.32 | 2.82 |
| Balanced left (`raw/hybrid-bridge-extended-pair-0.txt`) | 10,487 | 10,550 | 37.82 | 185.16 | 1,814 | 418 | 2.07 | 4.88 |
| Balanced right (`raw/hybrid-bridge-extended-pair-1.txt`) | 10,493 | 10,570 | 42.78 | 189.75 | 1,985 | 435 | 2.23 | 5.30 |
| Hot left (`raw/hybrid-bridge-extended-hot-0.txt`) | 10,531 | 10,575 | 51.38 | 8,252.03 | 84,666 | 53 | 2.99 | 6.30 |
| Neighbor right (`raw/hybrid-bridge-extended-hot-1.txt`) | 10,468 | 10,648 | 49.21 | 337.65 | 3,109 | 317 | 3.09 | 6.14 |

Balanced throughput reached 20,949/s over the enclosing interval.
Two of 24 common seconds fell below 20,000 (minimum 19,264).
At 15,750/s offered on the left the right retained 99.8% of its
previous throughput but its scheduled tail grew 78%. Three of 23
shared seconds missed 20,000 (minimum 19,580). All five shops passed
the full 278,528-event reconciliation.

## Forty blocks across the bridges

The left (`raw/hybrid-bridge-sustained-pair-0.txt`) completed 10,249/s
and the right (`raw/hybrid-bridge-sustained-pair-1.txt`) 10,147/s.
The combined 1,310,720 appends averaged 20,293/s but the final
eight blocks fell to 18,253/s. Of 63 common seconds 18 missed
20,000 (minimum 17,116). Peak scheduled queues reached 13,393 and
19,687 and worst scheduled p99 reached 1,546 and 2,216 ms. Peak
sampled replication lag was 375 and 632 events. All 671,744 events
per shop passed SQL, ACK, replay and log checks. The mean hides
a backlog in front of the application. It cannot establish sustained
capacity. Late reads averaged 3.53 and 3.40 ms and commits 6.84
and 7.03 ms. Timing includes time waiting for the client to run.

## Accounting during the stall

The first injection (`raw/hybrid-bridge-extended-outage-failed.txt`)
failed. The first shop received every RPC reply in block five but
recorded 16,248 normal commit timings for 16,384 responses. The
second shop timed out at the final measurement barrier. There is
no successful audit or rate for this trial.

A retry can find an existing outcome and return its original token
without a new versionstamp. A group that cannot commit can also
fall back to independent decisions without a shared commit timing.
Test both paths with real commands, counting only successful results
with tokens. RECOVERY records timed decisions, untimed replayed
outcomes and other untimed successes separately. Accept these
categories only for the paused shop and only if their sum matches
the full response count. Do not estimate missing timings or change
the RPC, token, database or delivery checks. The original run cannot
identify how its missing observations split between these paths.

## Client headroom control

The 2.10 CPU pair averaged 20,945/s with 20,844/s over the final
eight blocks. No client throttling was recorded in 624 and 622
periods. The left (`raw/hybrid-bridge-sustained-room-0.txt`) and
right (`raw/hybrid-bridge-sustained-room-1.txt`) peaked at 1,679
and 1,569 queued arrivals. Worst scheduled p99 dropped to 205 and
200 ms, although RPC p99 reached 48 and 61 ms. Sampled replication
lag grew to 4,992 and 6,435, then fell to 212 and 171 before the
drain. Both shops passed the 671,744-event verification.

Five of 62 common seconds missed 20,000. The lowest combined
second (17,160) had 8,607 and 8,553 replies from the two shops.
In the second lowest (18,481), they returned 9,317 and 9,164.
These coincident dips do not identify the cause. A larger client
allocation removed the long queue but did not meet the per-second
criterion. Next [separate the service](HYBRID_REMOTE.md).

Recompute the shared rates from the extracted logs with Go from
this directory. Replace sustained-room with another pair prefix to
compare trials. The calculation requires both source labels, all
scheduled completions, matching block counts and explicit samples
even in a second without completions.

```sh
HYBRID_RESULTS="$PWD/raw/hybrid-bridge-sustained-room" \
  go test -count=1 -v ../../tools/fleet -run '^TestHybridSummary$'
```

The second injection (`raw/hybrid-bridge-extended-recovery-failed.txt`)
accounted for all replies in the affected block (16,255 normal,
112 replayed and 17 other untimed). It failed before the left SQL
proof because the healthy-path test expected no outcome lookups,
no history reads and one decision attempt per command. Instead the
service saw 112 lookups, 1,904 history reads and 278,640 decision
attempts. The right finished its own checks.

Keep these counts visible. In the paused shop count errors returned
by decision attempts separately as the last RECOVERY column.
Require exactly one lookup per failed attempt and exactly the
original command count after subtracting those failed attempts.
Allow history reads only if a replay or retry occurred. In this
workload the next command after a replay can propose from a stale
snapshot because a recovered response does not advance the local
cache. A conflict then needs a new lookup and fold. This accounts
for extra work without claiming that any extra event was committed.
All normal shops still require zero lookups and zero history reads.

The third left (`raw/hybrid-bridge-extended-retry-0.txt`) and
right (`raw/hybrid-bridge-extended-retry-1.txt`) passed every gate.
The left returned 16,318 timed, 33 replayed and 33 other untimed
successes in block five. Across creation and all appends its
278,561 attempts included 33 failures with 33 lookups and 561
history reads. SQL, replay, ACK and log checks passed for all
278,528 events per shop. During the two full seconds inside the
3.001497 s suspension the left returned zero in each while the
right returned 11,124 and 13,817. Those include catch-up. The
right averaged 9,961/s for the whole run and peaked at 12,554
queued requests. The left peaked at 62,386. This demonstrates
independent progress and recovery with substantial delays.
