# Replicate one shop across three FDB localities

The [independent service](HYBRID_REMOTE.md) measurements used one
copy of the database. Before considering separate machines, verify
that the same cart endpoint, scheduled driver and SQL subscriber
work with replicated FDB and no shared database PID namespace.
Use the exports in that procedure and run

```sh
HYBRID_QUORUM=1 HYBRID_REMOTE=1 HYBRID_PACE=solo HYBRID_CELLS=1 \
  HYBRID_DURATION=extended ../../bin/fleet-lock bash hybrid.sh
```

Give each of three FDB containers 1.25 CPUs and 1,280 MiB, a
distinct machine ID, a storage process on 4501 and a transaction
process on 4500. Put the coordinators at all three transaction
addresses. Request double replication, RocksDB and three logs.
Use the small shard thresholds from the Fleet trial to encourage
distribution. The storage engine and cache allocation differ
from the previous Fleet measurements. Keep the 128 writers,
10,500/s single-shop offer, application and SQL caps unchanged.
Do not double the result to infer the capacity of two such shops.

Require the expected cluster string, all three coordinators,
all three logs and three storage roles at the expected addresses,
database availability, healthy data, full replication and two
remaining replicas before and after the write trial. Keep all
existing receipt, log, ACK and replay gates. Check every whole
second against 10,000/s as well as the last eight blocks. Report
the highest scheduled queue and RPC and scheduled p99. This
trial tests replica traffic on a shared VM. It does not test a
host failure, certify independent disks or establish how much
data each storage server handled. Driver CPU records report -1
for unavailable database CPU fields and omit DISK samples.

## Admission and the first sixteen blocks

Immediate admission (`raw/hybrid-bridge-quorum-admission.txt`)
failed before load. Availability and full replication alone did
not identify healthy data. On a fresh cluster FDB can still be
initializing automatic distribution at that point. Check again
up to twelve times at five-second intervals before starting.
Do not retry a failed post-load check.

The next trial (`raw/hybrid-bridge-extended-replicated-0.txt`)
needed five such intervals. Both placement checks passed and all
278,528 events reconciled. The shop averaged 10,420 appends/s
and 10,344/s over the last eight blocks. Two of 24 complete wall
seconds missed 10,000 with a low of 8,154. The queue peaked at
2,080 and sampled SQL lag at 260. Worst RPC p99 was 58.28 ms
and worst scheduled p99 was 258.32 ms. The service used 1.133
cores, throttled in 34/252 periods. For 40 blocks additionally
require the reported machine ID, zone ID and process class to
agree with each assigned container and address. The locality
IDs are labels inside this one VM.

## Forty blocks

The 40-block shop (`raw/hybrid-bridge-sustained-replicated-0.txt`)
passed the locality, replication, RPC, SQL, history, log and ACK
checks for 671,744 events. Its 655,360 scheduled appends averaged
10,498/s, including 10,495/s in the final eight blocks. Four of
61 full VM clock seconds missed 10,000 (minimum 8,480). With
seconds aligned to the first scheduled arrival instead, five
of 62 missed 10,000 (minimum 8,055). Worst RPC p99 was 54.62 ms
and worst scheduled p99 was 259.46 ms. The scheduled queue peaked
at 2,490, and sampled SQL lag peaked at 5,616 before falling to
135 at the final block and draining in 5.14 ms.

Service CPU averaged 1.165 cores with throttling in 194/623
periods. The driver averaged 0.736 cores with throttling in
67/625 periods. Read and commit times rose from 0.85 and
4.74 ms to 1.24 and 5.43 ms from the first eight blocks to
the last eight. This test had one active shop on the VM, with
more FDB resources than the single-copy pair.

## Two independent replicated shops

Use the same exports with HYBRID_PACE=pair and HYBRID_CELLS=2.
Each shop publishes its own coordinator file to three FDB
containers on its private network. Each database container now
has an 800 MiB limit to fit six in the shared VM. The per-process
FDB cache remains 128 MiB. Total CPU quotas exceed eight cores,
so a throughput loss may reflect physical contention. The smaller
memory budget and shared hardware preclude a matched scale factor.
Look for independent cluster membership, full reconciliation,
aggregate rate over the enclosing interval, shared one-second
minimum and scheduled queue growth. Start with 16 blocks. Continue
to 40 only after passing placement and correctness checks.

### Short replicated pair

The left (`raw/hybrid-bridge-extended-double-0.txt`) and
right (`raw/hybrid-bridge-extended-double-1.txt`) passed all gates
for 278,528 events each. The pair returned 15,982 appends/s overall
and 14,967/s in its last eight blocks. Of 32 common whole seconds,
31 missed 20,000 (minimum 12,148). The scheduled queues peaked at
56,965 and 59,876. Worst RPC p99 was 56.22 and 53.19 ms. Worst
scheduled p99 reached 7.55 and 7.92 seconds. Sampled SQL lag
peaked at just 31 and 124 events.

Driver groups were never throttled. Service groups saw throttling
in 0/326 and 2/328 periods. Late commits averaged 10.82 ms in
each shop. This is a new constraint compared to one replicated
shop alone on the VM. For 40 blocks also sample container CPU,
memory and cumulative block IO using Docker stats after both shops
reach append blocks 3, 12, 21, 30 and 37 (zero based). These are
spot samples, not a CPU profile. No database queries are needed.

### Overload and failure visibility

The first 40-block launch failed on the control connection's
120-second deadline in the 39th block on both
left (`raw/hybrid-bridge-sustained-double-failed-0.txt`) and
right (`raw/hybrid-bridge-sustained-double-failed-1.txt`).
The last reported lags were 156,335 and 142,912. Progress stopped
earlier than the control timeout. Never interpret this as a
completed throughput result. Docker samples (`raw/hybrid-bridge-sustained-double-stats.txt`)
showed 5.44 to 5.88 CPU cores used across all 12 containers. The
six database containers used 2.92 to 3.62 cores in those samples,
with a maximum observed memory usage of 620 MiB per container.
SQL CPU fell close to zero at the last two samples. Sampling can
miss short periods of contention and excludes host-side work.

Report an early subscriber exit before scheduling another block.
Repeat without Docker sampling, retaining both the audit lifetime
and the control timeout. Separately schedule 24 blocks per shop
at 6,144/s each (HYBRID_PACE=6144 and HYBRID_DURATION=steady
on the replicated pair). This offers 64 s of arrivals below
the first short pair's late rate. Require complete SQL, log,
replication and ACK checks and inspect queues and late rate.
This is a lower-load capacity probe, not a pass at 20,000/s.

The left retry (`raw/hybrid-bridge-sustained-observed-failed-0.txt`)
and right retry (`raw/hybrid-bridge-sustained-observed-failed-1.txt`)
both stopped after block 35 (zero based). The ACK error on each
was `data_loss: log audit expired`. The prior verification was
valid for 90 seconds. Accumulated write phases had reached 91.48
and 91.01 seconds with 593,943 and 596,878 copied events. The
error explains why copying stopped on the retry. It cannot
explain the slowdown already visible before expiry. The first
run lacked this diagnostic. Neither run earns a throughput result.
The experiment deliberately runs no fresh audit during writes.
The 90-second limit belongs to this experimental gateway.

### Lower offer for 64 seconds

The left (`raw/hybrid-bridge-steady-double-0.txt`) and
right (`raw/hybrid-bridge-steady-double-1.txt`) each completed the
full 409,600-event verification including 393,216 appends. The
enclosing interval yielded 12,038/s against 12,288/s offered.
The last eight blocks delivered 11,569/s. The lowest of 64 common
seconds returned 8,189. Scheduled queues peaked at 7,433 and
6,482 with worst scheduled p99 of 1,390 and 1,280 ms. Worst RPC
p99 was 87.58 and 105.09 ms. Peak sampled SQL lag reached 502
and 378 and ended at four and 55 before draining.

Neither driver nor service reported cgroup throttling. Across
the first and last eight blocks, average read times rose from
2.21 to 4.30 and 4.53 ms. Commit times rose from 9.03 and
9.10 ms to 12.96 and 13.47 ms. The pair failed to hold even
this lower offer. Both shops slowed together. The trial cannot
separate shared VM IO and scheduling from the cost of replication.
A physical comparison needs the same binary, fixed arrival clock,
per-shop source identities and post-load checks, with an explicit
clock skew bound for comparing machines. The existing Fleet
capacity workload does not supply this comparison.
