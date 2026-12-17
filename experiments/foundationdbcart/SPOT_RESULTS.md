# FoundationDB 7.4.8 on AWS Spot — 2026-12-13

**Decision.** Keep this as a cart experiment. In this run, adding a fourth
machine improved mean throughput by 27% at 128 VUs and 19% at 256 VUs.
At 32 VUs throughput fell by 13%. At 256 VUs p99 rose above 136 ms on four
nodes. No FDB capacity ceiling was established. These results do not justify
a production store change or a general scaling factor.

## Comparable fresh starts

See [archived protocol](SPOT.md) and the local trial for contract differences.
The run used #220 plus the 9532960 trial and the harness in 62f4181.
The nine Ubuntu Server 24.04 Spot instances were in eu-west-3b, each with
4 vCPUs, 8 GiB RAM and a 50 GiB gp3 disk (3,500 IOPS, 218 MiB/s).
One process per FDB host used SSD storage, 4 GiB memory limit, 1 GiB cache
and separate machine IDs. Both double runs used three coordinators.
One AZ is a shared failure domain. The cluster was configured from empty
directories each time, using the same machines in the order 3, 4, 1.
App processes and the projection tables were reset at each fresh start.
The OS, SQL server, disk caches and telemetry receiver were reused.

k6 2.4.0 ran cart.js in cart mode with ten items per cart, command IDs,
one generator, and two API/gateway pairs. Each iteration adds one item
and checks both cart queries. There was a 15 s warm-up at 32 VUs, then
60 s per stage in order 32, 128, 256, 128, 256, with audit gaps.
Rates use successful AddItem checks divided by scheduled seconds, including
in-flight completions during graceful stop. Latencies are k6 HTTP durations
in ms. Each slash separates chronological repeats. Percentiles are per run.

| VUs | 3 AddItem/s | 4 AddItem/s | 4/3 means | 3 p95 | 4 p95 | 3 p99 | 4 p99 |
|---:|---:|---:|---:|---:|---:|---:|---:|
|32|2279.1|1986.2|0.87|14.88|16.55|18.17|20.13|
|128|3565.7 / 3088.2|4275.1 / 4186.6|1.27|55.57 / 60.20|32.75 / 36.59|69.81 / 77.14|41.81 / 55.32|
|256|3360.2 / 3272.9|4018.1 / 3886.9|1.19|85.71 / 86.18|94.34 / 92.69|102.47 / 103.25|141.21 / 136.30|

At 128 VUs the range divided by the mean was 14.4% on three and 2.1%
on four. At 256 it was 2.6% and 3.3%. The two repeats share growing data
and placement history. They cannot estimate between-cluster variance.
The best measured mean on both topologies occurred at 128. Doubling VUs
beyond that point changed throughput by −0.3% and −6.6% respectively.

## Live addition and controls

After 1,059,919 events, rank 8 joined the three-node cluster without
changing coordinators. No exclusion, manual move or synthetic fill was
needed. Automatic redistribution showed 87.5 MB in flight, then healthy
with zero queued and in flight at the first settled sample 71.4 s after
the start request. The cluster reported 30 partitions, 434.7 MB logical,
and storage roles on ranks 5–8 with 246.4, 262.7, 216.7 and 168.0 MB.
The distributor reported 311.5 MB written since reinitialization.
Rank 8 also took master, data distributor, ratekeeper, consistency scan
and commit proxy roles. Role changes confound pure storage scaling.
During the following 60 s at 128 VUs its storage role averaged 8,706
queries/s and 1.20 MB/s of mutations across nine status samples.
The run returned 3815.6 AddItem/s, p95 53.59 and p99 78.11, 1.15 times
the three-node mean. Writes paused during the move. Online availability
and impact during migration remain untested.

The fresh four-node control sent all traffic to one pair at 128 VUs for
60 s after the main series. It returned 3004.9/s, p95 38.97, p99 54.43.
The second gateway's event count stayed fixed. The two-pair mean was
1.41 times higher. This control changes both API and gateway concurrency
and runs later with more data. It cannot isolate either process alone.
FDB reported workload-limited QoS in all 90 in-window status samples
of the two main series. Shared limits include one k6, the increasing
feed key range, one subscriber and one durable SQL writer. A hot cart
still serializes on its head. Next test more API/gateway pairs and load
generators independently, with longer randomized repeats, before sizing FDB.

## Delivery

Including warm-up, gateway commits split 529,991 / 529,928 on three
and 623,021 / 622,823 on four. SQL unique receipts and progress matched
1,059,919 and 1,245,844 respectively. Of those, 963,187 and 1,132,199
were adds with matching quantities. SKU totals matched receipt sums.
Lag p95/p99 was 98.64/117.93 and 53.46/83.87 ms across each full series.
The largest sampled gateway count minus progress was 165 and 373.
These asynchronous samples are lower bounds on peak backlog.
Every stage drained by audit. These checks compare acknowledged counts,
receipt uniqueness and aggregates. They do not independently replay all
FDB outcomes, test failure recovery or prove atomicity across FDB and SQL.

Across 18 k6 invocations (including warm-ups and controls), 8,658,170
checks passed and zero failed. All audits matched, with zero observed
FDB transaction retries and zero expected-version conflicts.

## Single baseline

One node, single replication and one coordinator, with the same 15 s
warm-up and one 30 s pass per level. Durability differs. These rates
are descriptive only. All 316,963 events reached SQL, including 287,970
adds. Lag p95/p99 was 121.23/144.02 ms and peak sampled backlog 227.

| VUs | AddItem/s | p95 ms | p99 ms |
|---:|---:|---:|---:|
|32|2222.4|14.73|18.27|
|128|2924.2|88.83|113.88|
|256|3305.1|124.26|141.34|

## Matched telemetry

The archived otelop 3.1.0 database contains 74,755 gateway spans
(0.5% sampling) and one-second host measurements. Windows start at the
k6 host timestamp immediately before invocation and last the scheduled
duration. The shortest host coverage was 59/60 samples. The gateway
instruments server RPCs, without end-to-end parentage or individual
FDB call spans. CommitDecision includes both creates and adds.

| Nodes | VUs | CommitDecision p95 ms | ReadHistory p95 ms |
|---:|---:|---:|---:|
|3|128|47.85 / 51.30|7.63 / 8.29|
|4|128|13.95 / 13.05|9.54 / 10.33|
|3|256|66.15 / 67.89|11.76 / 12.56|
|4|256|41.42 / 55.39|16.70 / 17.30|

Commit latency improved while history reads slowed. At 256 VUs this
did not translate to lower AddItem tail latency. Non-idle CPU on the
active pair reached 87.8% in the one-pair control. The SQL host was
lightly loaded. There is no evidence of sustained projection saturation.

Each cell below gives mean non-idle CPU % (including I/O wait), disk MB/s
and network MB/s across both repeats per level. Disk sums read and write
on nvme0n1, network sums receive and transmit excluding loopback.
DB rank 8 was idle in the three-node runs.

| Host | 3 at 128 | 4 at 128 | 3 at 256 | 4 at 256 |
|---|---:|---:|---:|---:|
|app-3|58.10 / 0.01 / 14.38|76.00 / 0.04 / 18.50|57.05 / 0.08 / 14.32|73.25 / 0.03 / 17.11|
|app-4|56.95 / 0.01 / 13.58|76.90 / 0.03 / 17.34|55.75 / 0.07 / 13.63|76.40 / 0.03 / 16.04|
|db-5|10.90 / 30.81 / 14.80|10.30 / 29.67 / 9.75|10.60 / 33.48 / 12.80|10.40 / 32.86 / 9.63|
|db-6|9.15 / 23.17 / 12.88|16.60 / 29.27 / 17.56|8.85 / 29.20 / 12.29|12.40 / 31.21 / 16.34|
|db-7|12.05 / 31.70 / 21.54|14.55 / 23.90 / 13.61|11.05 / 33.45 / 20.27|10.20 / 28.90 / 12.02|
|db-8|0.50 / 0.01 / 0.01|9.90 / 22.74 / 17.10|0.60 / 0.08 / 0.01|8.95 / 28.26 / 15.71|
|k6-1|33.45 / 0.02 / 6.02|39.40 / 0.04 / 7.48|37.15 / 0.04 / 6.48|39.95 / 0.01 / 7.45|
|otelop-0|5.60 / 0.82 / 0.10|5.75 / 0.85 / 0.11|5.45 / 0.77 / 0.11|5.60 / 1.08 / 0.11|
|sql-2|4.70 / 6.72 / 0.22|6.25 / 5.70 / 0.30|3.70 / 7.44 / 0.18|5.25 / 6.37 / 0.26|

## Cost and cleanup

The first choice, eu-west-3c, lacked Spot capacity and launched zero
instances. Before launch in eu-west-3b the estimate was $0.269–0.344
for 36–46 minutes. The observed Linux Spot rate was $0.0286 per instance
hour throughout. Nine instances ran from 14:05:54 UTC until the explicit
termination request at 14:27:20. Compute was about $0.092. Including
gp3, provisioned performance and public IPv4 at $0.4486/hour for the
fleet gives roughly $0.16–0.17 allowing for teardown. This excludes
taxes and transfers and is not an invoice.

SkyPilot showed 1h down during the run and no cluster after explicit
teardown. EC2 confirmed nine terminated instances, nine closed one-time
Spot requests, zero matching volumes and no associated Elastic IPs.
All nine network interface IDs returned NotFound on direct lookup.
The ID-filtered list still showed one detached interface. Its individual
delete and describe calls both returned NotFound and a private IP search
found no match. The list result could not be reconciled.
