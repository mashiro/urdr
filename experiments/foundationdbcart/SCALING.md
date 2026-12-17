# FoundationDB cart follow-up on Docker Desktop

**Decision.** Keep the combined lookup and parallel head read in this
experiment. The 256 VU profile measured 5.33 → 4.18 command and query
RPCs per add. In the fixed four-process setup, two-run means rose by
10.0% at 128 VUs and 16.4% at 256. CPU per add fell on both APIs and
gateways. The gains varied between trials. One gateway hit CPU limits,
but neither an extra gateway nor an extra FDB process demonstrated a
reliable horizontal scaling factor on the shared VM. The earlier
32 VU regression did not reproduce consistently. No cloud run was made.

## What is on the critical path?

[The earlier profiles](TUNING.md) measured 1.1 lookups, 3.1 history
reads and 1.1 commits per successful AddItem, including amortized cart
creation. Each VU creates a cart, makes ten adds and runs two queries
after every add. Each iteration alternates between the two API replicas.
The client already caches immutable wire events by stream. A change
made through the other replica can make its tail stale.

| Operation | 4c9f55a, in order | Combined client, in order |
|---|---|---|
| CreateCart or AddItem with ID | LookupDecision → ReadHistory → decide → CommitDecision | LookupDecision with first page on miss → decide → CommitDecision |
| GetCart | ReadHistory → fold → lines | same |
| GetTotals | ReadHistory → fold → count | same |
| Replay | LookupDecision → pinned history for an accepted outcome | same |
| Delivery | Pull → SQL statement → Ack | same |
| Token wait | Passed until the FDB watermark covers the token | same |

For the common single-page add and two queries, this reduces serial
storage RPCs from five to four and FDB transactions from five to four.
Amortizing creates gives 5.3 → 4.2 RPCs. A read future is a logical
operation, not a count of packets. FDB can batch requests, acquire a
read version and retry internally. The client does not expose a stable
physical network round-trip count.

* Lookup checks the stream-scoped command key and the fingerprint.
  Previously the next transaction read the stream head. The experiment
  issues both ordinary reads before waiting in one ReadTransact.
  A hit returns the outcome without fetching history. A miss fetches
  up to 256 events after the cached version if the head is newer.
  The range still depends on the head and uses the same read version.
  Each query still reads the current head, then the range when needed.
* The App consumes this first page only for that command attempt and
  matching stream and cached version. The normal fold checks IDs and
  contiguous versions, pins any subsequent pages, and falls back to
  ReadHistory if the cache changed. Calls with external input loaders
  retain their original order. Replays bypass business decisions.
* CommitDecision already reads the outcome key and stream head concurrently.
  Both reads still establish conflict ranges, including for absent keys.
  It checks the expected version and commits head, versioned history,
  outcome and versionstamped feed atomically. An intervening writer
  causes a new attempt. Replay checks inside the write transaction
  handle concurrent duplicates. One cart can remain a hot key.
* Pull reads the one progress key then scans the global versionstamp
  feed (up to 512 entries). One subscriber serializes SQL receipts,
  totals and progress, then advances the FDB watermark. They are shared
  limits even across gateways. The cart workload does not wait on this
  path. Token waits do. SQL outages stall progress. After a crash the
  same events can be delivered again, with effects deduplicated in SQL.
  Adding FDB processes does not split the subscriber, change hot-cart
  ownership or isolate another failure domain.

The [archived Spot series](SPOT_RESULTS.md) had two API/gateway hosts
with 72.0–77.5% non-idle CPU in the four-node high-load stages.
At 256 VUs, ReadHistory p95 was 16.70 / 17.30 ms and CommitDecision
41.42 / 55.39 ms. Those server spans cannot separate FDB time from
CPU scheduling. The three-to-four host comparison also changed role
placement. A PostgreSQL run with different command IDs or topology
cannot serve as the baseline for this intervention.

## New 32 VU crossover before combining reads

The earlier two p99 regressions **did not recur consistently**.
These are eight new independent starts, in pairs AB, BA, AB, BA,
where A (base) is cf21140 and B (light) is 4c9f55a. Use the
[local setup](TUNING.md) with the same two pairs, four FDB processes
and 15 s warm-up at 32 VUs before each 60 s at 32. Each start creates
a fresh network, storage volumes and processes. All checks passed.
After each stage the projection drained, units equaled adds, receipts
equaled progress and gateway event counts, and every SKU matched.
No first-run exclusion. Time units are ms. Lag in this report uses
only the measured stage, subtracting the warm-up receipt lag multiset
from the final multiset. It ends at SQL insertion, before commit and Ack.

|Metric|A median (range)|B median (range)|B−A 1|B−A 2|B−A 3|B−A 4|Median Δ|
|---|---|---|---:|---:|---:|---:|---:|
|AddItem/s|769.88 (557.68–827.58)|871.65 (747.42–906.97)|189.73|25.88|136.22|120.82|128.52|
|p95|50.27 (45.63–114.63)|45.22 (41.94–56.70)|-57.93|2.17|-9.93|-6.02|-7.98|
|p99|79.30 (69.93–308.64)|75.66 (65.42–108.38)|-200.26|10.74|-14.96|-7.58|-11.27|
|lag95|45.62 (43.23–103.53)|42.07 (37.91–53.33)|-50.20|2.07|-9.15|-5.35|-7.25|
|lag99|74.69 (65.87–294.56)|73.78 (59.80–112.43)|-182.13|13.71|-15.52|-6.06|-10.79|
|LookupDecision|12.07 (7.52–16.53)|6.93 (5.68–9.49)|-7.04|-1.51|-8.79|-1.82|-4.43|
|ReadHistory|11.94 (10.67–16.46)|8.50 (7.71–17.05)|0.59|-2.28|-3.74|-3.81|-3.01|
|CommitDecision|36.89 (21.87–116.31)|23.66 (14.74–36.55)|-79.76|3.28|-9.52|-27.37|-18.45|

The last three metrics are p95 of sampled gateway spans. Positive
throughput differences and negative latency differences favor B.
B handled more adds in four pairs and had lower p99 in three.
With just four pairs and overlapping ranges, this does not establish
parity. Dropping the entire first pair as a sensitivity check leaves
B−A p99 changes of +10.74, −14.96 and −7.58 ms. Commit p95 and
projection p99 moved in the same direction as AddItem p99 in all four
pairs. The first baseline had a particularly slow commit tail. This
correlation cannot assign causality to disk, FDB scheduling or the VM.

|run|adds|rate|p95|p99|events|lag95|lag99|
|---|---|---|---|---|---|---|---|
|1-base|33461|557.68|114.63|308.64|36820|103.53|294.56|
|2-light|44845|747.42|56.70|108.38|49343|53.33|112.43|
|3-light|51208|853.47|47.80|80.67|56346|45.30|82.81|
|4-base|49655|827.58|45.63|69.93|54637|43.23|69.10|
|5-base|45217|753.62|52.58|85.60|49752|47.99|80.27|
|6-light|53390|889.83|42.65|70.64|58745|38.84|64.75|
|7-light|54418|906.97|41.94|65.42|59876|37.91|59.80|
|8-base|47169|786.15|47.96|73.00|51900|43.26|65.87|

Gateway p95 and number of spans in the same windows (0.1% sampling).

|run|LookupDecision|ReadHistory|CommitDecision|LookupDecisionN|ReadHistoryN|CommitDecisionN|
|---|---|---|---|---|---|---|
|1-base|16.53|16.46|116.31|40|86|32|
|2-light|9.49|17.05|36.55|36|136|41|
|3-light|6.01|8.39|25.15|53|201|69|
|4-base|7.52|10.67|21.87|79|162|61|
|5-base|14.47|12.36|31.68|47|137|47|
|6-light|5.68|8.62|22.16|68|187|60|
|7-light|7.85|7.71|14.74|59|154|61|
|8-base|9.67|11.52|42.11|41|132|59|

CPU from Linux cgroup v2 cpu.stat deltas around each k6 invocation.
The API hit its quota in 1/4,852 periods on A and 0/4,854 on B,
gateway in 6/4,935 (255 ms throttled) and 0/4,905, SQL in 10/2,394
(441 ms) and 5/2,414 (9 ms). FDB, subscriber and k6 recorded no
throttling. The shared VM can stall without any container hitting
its CPU cap. Median gateway CPU per completed add was 1.54 / 1.33 ms.
The table gives mean CPU % per container, 100% for one core.

|run|apipct|storagepct|dbpct|subscriberpct|pgpct|k6pct|
|---|---|---|---|---|---|---|
|1-base|23.90|44.50|25.53|2.53|7.03|37.62|
|2-light|32.30|55.29|31.26|3.30|7.58|50.60|
|3-light|32.96|56.40|31.61|3.71|7.92|52.00|
|4-base|33.37|60.68|32.24|3.57|7.64|51.86|
|5-base|31.96|57.89|28.76|3.37|7.20|49.63|
|6-light|33.50|57.18|33.80|3.73|7.89|52.03|
|7-light|33.73|57.57|33.16|3.78|8.03|52.47|
|8-base|32.75|58.55|29.99|3.43|7.57|50.05|

## Does the combined read actually remove work?

Two separate instrumented fresh starts used 256 VUs for 24 s with
15 s CPU sampling starting at second four. Counts are deltas between
local profile requests. In-flight operations cross boundaries. CPU
seconds are summed across replicas and divided by API adds. Block
profiles include startup through collection and overlapping goroutines.

| Per API add | 4c9f55a | Combined |
|---|---:|---:|
| API adds in window (denominator) |16820|15960|
| LookupDecision |1.106|1.095|
| ReadHistory |3.114|1.989|
| CommitDecision |1.109|1.099|
| History ranges / rows |2.003 / 2.107|1.990 / 2.088|
| Three RPCs, total HTTP body bytes in + out |826|785|
| API CPU ms / Go kB allocated / allocations |0.85 / 61.5 / 827|0.81 / 55.7 / 748|
| Gateway CPU ms / Go kB allocated / allocations |1.11 / 34.0 / 512|1.03 / 28.8 / 446|
| Subscriber CPU ms / Go kB allocated / allocations |0.017 / 3.47 / 30|0.017 / 3.43 / 29|

The missing history RPC is visible in the counts. Its response moved
to the lookup (0 → 170 bytes per add). Headers and FDB network bytes
are not included. Range work barely changed. Go CPU samples attributed
47.8% / 51.0% of gateway CPU to runtime.cgocall, without a native
breakdown. FDB futures accounted for 95.4% / 95.7% of gateway block
time. The API client accumulated 2,046 / 1,399 blocked seconds in
ReadHistory, 596 / 925 in LookupDecision and 1,273 / 1,397 in
CommitDecision. Commit reads averaged 16.35 / 19.18 ms and remaining
commit through versionstamp 27.00 / 32.91 ms. The SQL batch averaged
8.82 / 10.95 ms. The short profile had fewer completed adds with the
change. It identifies costs, not a capacity gain.

## Scope of the intervention

The build copies cluster_client.go and the protocol into the trial build
directory, applies command.patch, regenerates only the message bindings
with Buf, and uses Go's overlay for this binary and its tests. No service
method, production module, application handler, routing, feed or stored
format changed. The trial requires both sides built together for the
optimization. Missing first pages fall back to a separate read.
A gateway restart discards no authoritative state. Capacity additions
still require FDB redistribution, and changing API or gateway placement
does not move existing data or improve availability across cells.

The new real-DB test returns Unavailable after a successful durable
commit. On 4c9f55a the test observed five lookups, five history reads
and three commits for three commands and two replays. The combined
version needs five, two and three respectively, with both separate
history calls pinned to recorded versions. Both replays preserve
the token and skip decision execution. An intervening winner forces
one conflict and a fresh decision that includes the winner's event.

## Matched scaling controls

All tests ran serially under LOAD_LOCK on the same shared Docker Desktop
VM (8 virtual CPUs, 7.75 GiB, unrelated containers present). k6 2.4.0
used the unmodified tests/load/cart.js with two API addresses, cart mode,
ten adds, command IDs and both query checks. k6 had a two CPU ceiling.
Each API, gateway and subscriber had one CPU, GOMAXPROCS=1 and 384 MiB.
PostgreSQL 19 had one CPU and 512 MiB with fsync and synchronous_commit
on. FDB 7.4.8 had two CPUs and 1 GiB per container, 128 MiB cache,
double SSD and three coordinators. The same virtual network topology
and machine IDs were recreated. Role placement was automatic. Database
processes and their volumes share the VM, host and disk. This design
does not add real compute or disk bandwidth as process count increases.

Each row group starts empty with a 15 s warm-up at 32 VUs. Compare
128 VUs **first** for gateway or FDB scaling. The control stages stop
there. The fixed-topology series continue at 256 then 32 VUs, in this
order, for both builds. Every measured stage lasts 60 s plus graceful
completion and audit. Counts use all successful adds divided by 60.
Time-based closed loops produce different warm-up and intervening
event counts. This matches workload and stage history, not byte-for-byte
placement or database size. Later 32 VU results are not fresh-start
measurements. All four FDB processes run in the gateway controls.
Both APIs use one gateway URL each. In the one-active case both use
gateway 0 and gateway 1 remains idle, which keeps process reservations
unchanged. The subscriber always uses gateway 0.

Order and labels below:

1. light1 (4c9f55a) then joined1 (combined lookup), four FDB processes
   and two active gateways.
2. gw1, db1, db2, gw2 with combined lookup. The gw runs use four FDB
   processes and one active gateway. The db runs use three FDB processes
   with two active gateways. Both keep two APIs.
3. joined2 then light2, reversing the fixed-topology comparison.

The lag columns are stage p95 / p99. The final three columns are
gateway server p95 (0.1% sampling, k6 invocation windows, ms).
Lookup now includes history on a miss. The percentiles of separate
operations do not add up to an end-to-end percentile.

|name|vu|Successful adds|Add/s|p95|p99|lag|LookupDecision|ReadHistory|CommitDecision|
|---|---|---|---|---|---|---|---|---|---|
|db1|128|84540|1409.0|110.92|161.31|100.8 / 152.0|26.88|27.44|61.55|
|db2|128|84945|1415.8|103.63|162.75|97.6 / 148.1|30.06|20.25|56.25|
|gw1|128|54501|908.4|181.68|275.40|200.9 / 343.8|45.16|37.8|91.07|
|gw2|128|84656|1410.9|88.70|133.23|100.2 / 145.2|32.37|25.15|50.07|
|joined1|128|65170|1086.2|149.85|266.72|154.1 / 287.5|58.16|30.42|65.26|
|joined1|256|58109|968.5|327.86|469.98|306.4 / 456.6|77.42|49.96|173.78|
|joined1|32|47230|787.2|55.14|108.27|57.0 / 112.3|12.54|19.04|23.56|
|joined2|128|81713|1361.9|106.74|157.47|100.3 / 158.8|32.45|28.07|65.61|
|joined2|256|89411|1490.2|182.51|253.78|161.3 / 250.1|44.17|50.91|84.45|
|joined2|32|63700|1061.7|34.93|54.33|36.5 / 61.5|13.48|10.45|18.72|
|light1|128|66797|1113.3|128.99|215.92|106.5 / 169.1|24.26|28.46|64.69|
|light1|256|58192|969.9|333.05|506.10|228.9 / 348.6|44.12|64.17|116.02|
|light1|32|39258|654.3|74.03|128.37|63.0 / 113.7|9.51|11.57|25.32|
|light2|128|66767|1112.8|141.15|215.89|112.1 / 188.1|16.41|33.77|60.61|
|light2|256|68498|1141.6|250.20|335.57|176.3 / 258.1|52.29|52.08|94.1|
|light2|32|50098|835.0|49.31|78.64|42.5 / 71.9|8.71|10.79|27.61|

CPU ms per successful add, summed over containers in each role using
cgroup deltas around the stage and its audit. Th is percent of quota
periods throttled. The final column is cumulative gateway event counts
after each stage, including warm-up. Gateway CPU excludes the idle one
in gw1 and gw2.

|name|vu|api|storage|db|subscriber|pg|apiTh|storageTh|dbTh|Gateway events|
|---|---|---|---|---|---|---|---|---|---|---|
|db1|128|0.60|0.88|0.81|0.02|0.06|0.00|0.16|0.00|[53769, 53772]|
|db2|128|0.61|0.89|0.81|0.02|0.06|0.00|0.00|0.00|[54063, 54065]|
|gw1|128|0.77|0.86|0.99|0.02|0.08|0.00|19.35|0.00|[72356, 0]|
|gw2|128|0.58|0.65|0.73|0.02|0.05|0.00|36.73|0.00|[112796, 0]|
|joined1|128|0.73|1.06|1.08|0.02|0.08|0.00|0.16|0.00|[41361, 41376]|
|joined1|256|0.88|1.15|1.12|0.02|0.09|0.00|0.16|0.00|[73384, 73376]|
|joined1|32|0.78|1.33|1.67|0.04|0.12|0.00|0.08|0.00|[99361, 99370]|
|joined2|128|0.64|0.94|0.94|0.02|0.07|0.00|0.00|0.00|[52724, 52723]|
|joined2|256|0.67|0.90|0.87|0.02|0.07|0.00|0.89|0.00|[101916, 101994]|
|joined2|32|0.65|1.11|1.34|0.04|0.09|0.00|0.00|0.00|[136950, 137046]|
|light1|128|0.80|1.16|1.10|0.02|0.08|0.08|0.00|0.00|[43129, 43164]|
|light1|256|0.93|1.22|1.13|0.02|0.09|0.00|0.64|0.00|[75227, 75181]|
|light1|32|0.92|1.57|1.84|0.05|0.13|0.08|0.00|0.00|[96832, 96779]|
|light2|128|0.79|1.16|1.08|0.02|0.08|0.00|0.08|0.00|[44058, 44087]|
|light2|256|0.86|1.16|1.08|0.02|0.08|0.00|0.80|0.00|[81809, 81798]|
|light2|32|0.84|1.43|1.66|0.05|0.11|0.08|0.00|0.00|[109366, 109364]|

All stages including warm-up passed all k6 checks. No FDB callback
retries or optimistic conflicts were counted during load. The SQL audit
after every stage verified equal gateway events, progress and receipt
counts, units equal to adds, zero mismatched SKU totals and zero
settled backlog. Non-atomic live samples cannot measure peak backlog.

### Interpretation

* Fixed four-process database, two gateways. Averaging both passes,
  128 VUs went from 1,113.0 to 1,224.0 adds/s (+10.0%), 256 from
  1,055.8 to 1,229.3 (+16.4%) and the final 32 from 744.6 to 924.4
  (+24.1%). The 128 VU p99 changed by +50.80 and −58.42 ms.
  The 256 VU p99 fell by 36.12 and 81.79 ms. The first high-load
  comparison was slightly slower on throughput. API and gateway CPU per
  add both fell at all six matched stages. The RPC saving is more
  repeatable than a throughput multiplier.
* Gateway scaling at 128 VUs. One active gateway averaged 1,159.6/s
  versus two at 1,224.0/s (+5.6%). The individual comparisons disagree.
  Concentrating both APIs on one gateway led to throttling in 19.35%
  and 36.73% of periods, versus 0.16% and 0.00% with two. This is a
  measured concentration of CPU pressure even though other bottlenecks
  and run-to-run variability obscure the capacity gain.
* Database scaling at 128 VUs. Three processes averaged 1,412.4/s,
  four averaged 1,224.0/s (−13.3%). Aggregate FDB CPU per add rose
  from 0.81 ms to 0.94–1.08 ms. This is not an independent-host
  scale-out result. It cannot determine whether a fourth host would
  help, nor whether FDB itself is saturated. The fourth process brings
  no extra cores, NIC or storage device to this VM.
* The next discriminating control needs fixed dedicated API hosts, an
  isolated generator, subscriber and SQL resources, and the same
  three FDB machines plus an independent fourth of the same class.
  Alternate one versus two active gateways with the database fixed,
  then three versus four database hosts with both gateways active.
  Repeat clean starts, record role placement and movement, and keep
  sampling and stage order fixed. Capture per-process CPU and CFS
  throttling, native FDB client waits, GRV and commit proxy queues, log
  disk latency and bytes on each NIC. Test online movement separately.
  None of these new measurements used cloud resources.

## Verification and reproduction

The combined trial passed the three-process contract suite and
14,454 token-wait checks with 7,579 receipts. With a database process
down, 174 writes succeeded. Killing the App and gateway and rewinding
the FDB watermark while retaining SQL reproduced all 586 acknowledged
outcomes with 587 receipts including create and 586 units, including
the changed-payload rejection check. The root `mise run check` passed.

Follow [TUNING.md](TUNING.md) for the development environment, existing
otelop receiver, pinned artifacts and lock. Use isolated copies of
cf21140, 4c9f55a and the combined trial. Build each with its own
`bash build.sh` from experiments/foundationdbcart. Copy the first
two .local/cart binaries into this directory's .local/base and
.local/light. Keep the third as .local/joined. Run one process at a
time, for example:

```sh
python3 lock.py bash build.sh
cp .local/cart .local/joined
for binary in base light light base base light light base; do
  python3 lock.py python3 tune.py "$binary" 32:15 32:60
done

series() {
  name=$1
  shift
  python3 lock.py python3 scale.py "$@" >".local/$name.log"
  python3 tune_summary.py ".local/$name.log"
}
series light1 light 4 2 128 256 32
series joined1 joined 4 2 128 256 32
series gw1 joined 4 1 128
series db1 joined 3 2 128
series db2 joined 3 2 128
series gw2 joined 4 1 128
series joined2 joined 4 2 128 256 32
series light2 light 4 2 128 256 32

python3 lock.py python3 probe.py joined256 256
python3 profile_summary.py .local/joined256
python3 lock.py python3 run.py 3 test
python3 lock.py python3 await.py
python3 lock.py python3 fault.py
(cd ../.. && python3 experiments/foundationdbcart/lock.py mise run check)
```

For the earlier probe use 4c9f55a's probe.py with 256 instead of 128
in the stage invocation. The crossover used the same tune.py stages
with extra cpu.stat snapshots directly around the invocation and the
same lag multiset subtraction as scale.py. The k6 shell also read
its own cpu.stat before exiting, preserving the k6 exit status.
The scale.py series include the post-stage audit in the CPU deltas
and do not sample generator cgroups. Use the matching live otelop
windows before expiration. No commands above provision cloud machines.

## Rejected alternative — retain the just-committed event

A separate candidate built on e91b298 (the combined lookup above).
It is excluded from the selected build. To reproduce this variant
apply the accompanying local evidence bundle's warm/cache.patch
with git apply at e91b298, then run bash build.sh.
The App previously cached the command's input history but did not
retain the newly accepted tail. It immediately fetched the same bytes
on GetCart. This variant appends the exact wire bytes from the request
to the bounded App cache only when the gateway acknowledged a fresh,
successful, single-event decision at expected version plus one.
Replayed outcomes, rejections and lost responses never seed the cache
from the proposed decision. The existing append logic checks contiguity
and ignores older versions. Latest reads still contact the gateway.
No change to FDB keys, bytes persisted, SQL delivery or durability.

A new assertion failed on e91b298 because the query after committing
version 3 requested events after version 2. Here it checks the head
starting at 3. After another API writes version 6, a query on the
first API starting at 5 must see version 6 and all six units.
Both assertions passed with the change.

In another fresh 256 VU profile (22,823 adds in the sample) lookup,
history and commit counts per add were 1.097, 1.998 and 1.101.
History ranges fell from 1.990 to 0.898 per add and rows returned
from 2.088 to 0.999. This is expected with alternating replicas:
the next API still fetches the other writer's tail on a command.
The two latest-read RPCs returned a combined four body bytes per add
on average, down from 157. Total HTTP body bytes across the three RPCs
fell from 785 to 621. CPU ms / allocated kB / allocations per add were
0.66 / 54.2 / 733 in the APIs, 0.84 / 27.3 / 411 in the gateways and
0.015 / 3.44 / 30 in the subscriber. FDB future waits still represented
95.1% of gateway blocked time. CommitDecision accounted for 1,002 s,
ReadHistory 596 s and LookupDecision 480 s. The two parallel commit
reads took 14.49 ms and remaining commit through stamp 22.90 ms on
average. The SQL statement averaged 7.47 ms.

Use the same reproduction commands with this build copied to
.local/warmcart. After the earlier series, run warm1, warm2 on 4/2
at 128, 256, 32 VUs, then warmgw1, warmdb1, warmdb2, warmgw2 at
128 VUs using the same controls as above. Each invocation starts
fresh. These later runs were consecutive, not interleaved with the
earlier binaries. Drift makes rates less attributable than the
per-request counts. Tables use the same units as above.

|name|vu|n|rate|p95|p99|lag|LookupDecision|ReadHistory|CommitDecision|
|---|---|---|---|---|---|---|---|---|---|
|warm1|128|68466|1141.1|137.67|217.44|133.3 / 216.5|45.29|29.23|77.73|
|warm1|256|63590|1059.8|304.20|440.42|248.9 / 344.9|69.13|47.12|134.9|
|warm1|32|47933|798.9|54.12|97.87|56.7 / 102.1|14.09|11.27|33.61|
|warm2|128|74961|1249.3|110.14|162.10|112.0 / 166.9|29.88|23.55|59.07|
|warm2|256|80942|1349.0|203.08|291.17|177.3 / 266.1|64.12|47.4|105.5|
|warm2|32|55638|927.3|42.55|67.76|44.6 / 72.5|13.4|12.49|30.64|
|warmdb1|128|101008|1683.5|87.22|126.56|84.2 / 128.5|27.74|15.95|67.46|
|warmdb2|128|84217|1403.6|97.93|138.90|101.1 / 149.6|24.59|20.05|51.22|
|warmgw1|128|94890|1581.5|82.98|112.15|93.6 / 130.7|27.87|19.79|37.03|
|warmgw2|128|82382|1373.0|97.10|138.22|113.6 / 164.2|25.42|21.69|49.66|

|name|vu|api|storage|db|subscriber|pg|apiTh|storageTh|dbTh|g|
|---|---|---|---|---|---|---|---|---|---|---|
|warm1|128|0.73|1.02|1.02|0.02|0.08|0.00|0.08|0.00|[45901, 45916]|
|warm1|256|0.85|1.08|1.03|0.02|0.09|0.08|0.48|0.00|[80921, 80965]|
|warm1|32|0.80|1.30|1.62|0.04|0.11|0.00|0.00|0.00|[107290, 107335]|
|warm2|128|0.70|0.98|1.00|0.02|0.07|0.00|0.00|0.00|[49242, 49274]|
|warm2|256|0.73|0.94|0.94|0.02|0.07|0.08|0.40|0.00|[93772, 93894]|
|warm2|32|0.74|1.22|1.56|0.04|0.10|0.00|0.00|0.00|[124384, 124499]|
|warmdb1|128|0.56|0.80|0.74|0.02|0.06|0.00|0.00|0.00|[65980, 65964]|
|warmdb2|128|0.67|0.94|0.86|0.02|0.07|0.08|0.08|0.00|[54595, 54661]|
|warmgw1|128|0.55|0.59|0.67|0.02|0.05|0.00|43.69|0.00|[124341, 0]|
|warmgw2|128|0.63|0.67|0.77|0.02|0.06|0.00|37.54|0.00|[109058, 0]|

There were no k6 failures or settled projection mismatches. Despite
the clear reduction in range reads, the 4/2 candidate averaged
1,195.2 / 1,204.4 / 863.1 adds/s at 128 / 256 / 32 VUs. Relative
to combined lookup alone these are −2.4%, −2.0% and −6.6%.
Tail changes were mixed and smaller than run-to-run variation.
There is insufficient evidence of additional end-to-end benefit
to take on another cache update path in this trial. The one-gateway
runs again hit CPU limits (43.69% / 37.54% of periods) while achieving
higher rates than the two-gateway runs. This is another reason to
avoid interpreting noisy local differences as horizontal scaling.

The candidate passed its first contract run, but a second run exited
nonzero. The previous wrapper captured and discarded assertion output
on failure. A retry of that same test binary on a fresh cluster passed.
The cause is unknown. The candidate passed token waits (14,222 checks)
and replay after restart (592 adds, 593 receipts). The final runner
streams test output even on failure. After excluding the candidate,
the selected build matched the measured combined binary byte for byte,
passed three more fresh contract runs and passed mise run check.
