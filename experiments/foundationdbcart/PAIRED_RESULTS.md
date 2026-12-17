# FoundationDB cart on independent Spot hosts, 2026-12-13 UTC

**Keep the combined read in the experiment. Investigate commit latency
next.** With two Apps, two gateways and four FDB hosts, the tuned build
served 14.7% more successful adds at 128 VUs and 5.6% more at 256.
AddItem p95 fell in both repeats at both loads. The tuning includes the
compression threshold and transaction changes as well as the combined
lookup. This comparison cannot attribute the whole gain to one change.

[Archived protocol](SPOT.md). Only the uninterrupted us-east-2b series
enters the tables. All four configurations ran on the same eleven
Ubuntu 24.04 c7i.xlarge Spot machines with 4 vCPUs, 8 GiB and 50 GiB
gp3 each (3,500 IOPS and 218 MiB/s). Each FDB 7.4.8 process used double
SSD, 4 GiB memory and 1 GiB cache with three coordinators per cluster.
Apps, gateways, k6, otelop and the durable SQL projection were separate.
PostgreSQL 19 had fsync and synchronous_commit on throughout the starts.

## Mean successful AddItem/s

|Run in order|Revision|FDB|Gateways|32 VUs|128 VUs|256 VUs|
|---|---|---:|---:|---:|---:|---:|
|r0|cf21140|4|2|2473.4|4362.2|4640.6|
|r1|f7bcf80|4|2|2733.5|5002.5|4902.1|
|r2|f7bcf80|4|1|2587.2|3730.4|3978.9|
|r3|f7bcf80|3|2|2956.1|3538.0|3989.5|

* **Gateway count.** With both Apps active, r1 exceeded r2 by 34.1%
  at 128 and 23.2% at 256. At 256 the single gateway averaged 52–57%
  non-idle CPU but history p95 reached 15 ms versus 9–10 with two.
  Dividing work helped even without evidence of full host CPU saturation.
* **FDB count.** With both gateways active, r1 exceeded r3 by 41.4%
  and 22.9%. Three hosts were faster at 32 by 8.1% relative to four.
  Three also had faster history reads at 256 but mean commit RPCs took
  40–42 ms versus 27–28 on four. Placement changed too, including log and
  proxy counts. The three-host repeats at 128 differed by over 1,000/s.
  This is weak evidence for a transferable scaling factor.
* **Read path.** Per add, including cart creation, r0 and r1 both issued
  1.1003 lookups and 1.1003 commits. History fell from 3.1003 to 2.0000,
  taking the total from 5.301 to 4.201. Both queries still ran. This
  verifies that the tuned App consumed the page returned by the gateway.
  The measurements count logical RPCs, not FDB packets.
* **Write path.** At 256 on r1, CommitDecision p95 was 58.91/61.78 ms,
  compared with 10.53/10.56 for LookupDecision and 9.08/9.60 for
  ReadHistory. Raising load from 128 to 256 gave 2% less throughput.
  First separate transaction reads, commit wait and gateway scheduling
  inside CommitDecision, then correlate commit wait with log host disk
  latency and proxy queues. The present spans cannot identify which
  dominates. Preserve synchronous persistence and outcome deduplication.
  At one gateway also investigate read scheduling before adding a cache.
* **Shared limits.** The one k6 host reached 52.9% mean non-idle CPU,
  SQL 7.5% and otelop 7.6%. No persistent backlog or host-wide CPU limit
  was evident. A single generator, one feed, one SQL writer and hot stream
  heads remain shared limits. Closed-loop VUs, mean utilization and FDB
  workload-limited QoS do not establish maximum capacity or exclude short
  stalls, individual hot cores or storage queueing.

Each arm started fresh with a 40 s warm-up. Stage numbers 1–5 follow
128, 256, 32, 256, 128 VUs for 60 s each. Symmetric placement balances
average stage order, but repeats share growing history. Faster arms store
more events. Configuration order, OS caches, placement and time effects
remain confounded. Only one low-load pass per arm and one AZ were tested.
There is no evidence here for availability across AZs or online expansion.

## Individual stages

All 16,680,522 checks passed, including warm-ups. The 5,380,241 adds
produced matching quantities, with 5,920,040 unique receipts including
creates. All 24 drains matched progress and gateway event counts. Every
SKU matched, with no observed FDB transaction callback retries or version
conflicts. Receipt counts below are cumulative within each arm. Add/s is
the successful count divided by 60 including graceful completions.
AddItem HTTP and SQL lag percentiles are ms. Lag starts before FDB commit
and ends at SQL insertion, includes clock skew and excludes SQL commit
and Ack. Peak sampled backlog subtracts later SQL progress from earlier
gateway counters and can miss peaks. These audits do not independently
replay FDB history or guarantee atomic delivery across systems.

|Run-VUs-stage|Add/s|p95|p99|Checks|Retries|Conflicts|Lag p95/p99|Peak sampled|Receipts|
|---|---|---|---|---|---|---|---|---|---|
|r0-128-1|4025.4|63.41|98.01|748791|0|0|71.3/125.8|56|468377|
|r0-256-2|4551.8|75.70|86.73|846743|0|0|91.0/108.0|222|768910|
|r0-32-3|2473.3|14.54|18.82|460059|0|0|18.3/22.9|7|932167|
|r0-256-4|4729.5|77.88|102.33|879800|0|0|82.2/98.2|101|1244427|
|r0-128-5|4698.9|34.81|56.44|874065|0|0|38.6/67.0|90|1554618|
|r1-128-1|4654.1|55.11|89.23|865719|0|0|68.7/115.9|91|475186|
|r1-256-2|4849.6|66.84|77.09|902139|0|0|85.0/96.3|251|795379|
|r1-32-3|2733.5|12.27|16.95|508444|0|0|18.8/24.7|3|975805|
|r1-256-4|4954.6|70.02|81.26|921693|0|0|88.5/101.9|142|1302946|
|r1-128-5|5350.8|30.50|56.41|995311|0|0|36.9/69.3|92|1656157|
|r2-128-1|3702.3|76.09|96.73|688692|0|0|82.8/129.1|127|405183|
|r2-256-2|4195.5|71.49|80.35|780481|0|0|87.7/101.1|233|682200|
|r2-32-3|2587.2|12.87|17.88|481232|0|0|19.6/24.3|17|852970|
|r2-256-4|3762.2|78.97|88.29|699898|0|0|98.4/110.1|242|1101402|
|r2-128-5|3758.5|53.68|65.49|699139|0|0|68.9/86.0|113|1349521|
|r3-128-1|4053.3|59.31|89.70|753999|0|0|82.4/119.9|100|438214|
|r3-256-2|4064.6|72.79|79.71|756153|0|0|102.8/119.1|225|706611|
|r3-32-3|2956.1|12.12|17.88|549841|0|0|17.7/24.4|22|901726|
|r3-256-4|3914.4|93.14|124.44|728200|0|0|127.4/154.0|104|1160192|
|r3-128-5|3022.6|59.40|85.12|562268|0|0|87.2/99.0|89|1359744|

## Request distribution and RPC time

App and gateway counts are per active rank in ascending order. Operation
cells give exact calls / mean server handler ms, differenced around the
stage. Pull and Ack include idle polls and drain time. The command counts
exclude those operations. Both Apps handled nearly half of adds each.

|Run-VUs-stage|App adds|Gateway commits|Lookup|History|Commit|Pull|Ack|
|---|---|---|---|---|---|---|---|
|r0-128-1|120758/120767|132870/132871|265741/2.62|748791/2.87|265741/14.58|2847/3.86|2770/13.34|
|r0-256-2|136544/136561|150248/150285|300533/4.25|846743/4.62|300533/24.97|2126/5.35|2074/18.34|
|r0-32-3|74201/74200|81627/81630|163257/1.20|460059/1.33|163257/5.17|6303/1.75|6261/5.05|
|r0-256-4|141828/141942|156073/156187|312260/4.49|879800/4.74|312260/19.83|2502/5.18|2437/14.10|
|r0-128-5|140993/140944|155116/155075|310191/2.93|874065/3.11|310191/9.36|3664/3.94|3582/8.28|
|r1-128-1|139611/139635|153589/153638|307227/3.02|558492/2.42|307227/13.94|2902/3.66|2828/13.10|
|r1-256-2|145487/145486|160113/160080|320193/4.45|581946/3.62|320193/28.44|1878/4.72|1830/22.31|
|r1-32-3|82006/82003|90212/90214|180426/1.45|328018/1.22|180426/5.47|5851/1.83|5811/5.48|
|r1-256-4|148637/148639|163580/163561|327141/4.75|594552/3.86|327141/26.72|1954/4.99|1876/20.66|
|r1-128-5|160524/160526|176600/176611|353211/3.36|642100/2.71|353211/9.84|3651/3.77|3574/8.80|
|r2-128-1|111065/111072|244418|244418/4.42|444274/3.86|244418/16.84|2341/5.76|2268/15.82|
|r2-256-2|125860/125872|277017|277017/8.47|503464/7.57|277017/26.57|1531/10.27|1489/23.10|
|r2-32-3|77618/77613|170770|170770/1.70|310462/1.52|170770/5.30|5761/2.28|5725/5.32|
|r2-256-4|112868/112865|248432|248432/8.09|451466/7.22|248432/33.79|1362/9.67|1320/29.18|
|r2-128-5|112752/112758|248119|248119/4.95|451020/4.38|248119/14.70|2539/6.22|2498/13.35|
|r3-128-1|121605/121595|133800/133799|267599/2.97|486400/2.29|267599/17.44|2628/3.46|2579/15.21|
|r3-256-2|121928/121950|134185/134212|268397/3.79|487756/2.98|268397/40.39|1425/4.47|1374/33.07|
|r3-32-3|88681/88682|97553/97562|195115/1.41|354726/1.15|195115/4.75|6564/1.72|6524/4.66|
|r3-256-4|117414/117453|129217/129249|258466/4.14|469734/3.27|258466/41.55|1395/4.74|1350/33.17|
|r3-128-5|90674/90684|99761/99791|199552/2.85|362716/2.22|199552/27.84|1775/3.60|1729/25.87|

## Placement and QoS

Every measured start had healthy data, zero queued and in-flight bytes
and over 1 MB stored per storage role. During load 56 of 180 samples
showed queued or in-flight data. The last r3 post-stage sample still had
22 MB in flight. No steady-state claim follows. All in-window samples
reported workload-limited QoS. Limited counts other reasons. Proxy and log
columns list host ranks, followed by mean storage queries/s in rank order
from 5. All active storage roles served reads.

|Run-VUs-stage|Samples|Moving|Limited|Commit proxy|Log|Storage queries/s|
|---|---|---|---|---|---|---|
|r0-128-1|9|2|0|6,7|5,7|12648/3371/13539/2305|
|r0-256-2|9|5|0|6,7|5,7|12155/7105/11676/6025|
|r0-32-3|9|0|0|6,7|5,7|5272/5506/4594/4857|
|r0-256-4|9|3|0|6,7|5,7|10374/10367/9315/10700|
|r0-128-5|9|3|0|6,7|5,7|9138/10698/8857/9901|
|r1-128-1|9|2|0|6,7|6,8|13419/6972/13112/4496|
|r1-256-2|9|3|0|6,7|6,8|12937/7299/12737/6784|
|r1-32-3|9|3|0|6,7|6,8|6166/5357/5713/5269|
|r1-256-4|9|5|0|6,7|6,8|10278/9352/9820/10274|
|r1-128-5|9|2|0|6,7|6,8|12222/9596/12182/12410|
|r2-128-1|9|3|0|5,7|5,6|6895/8169/7737/7392|
|r2-256-2|9|3|0|5,7|5,6|9998/9916/4520/9501|
|r2-32-3|9|1|0|5,7|5,6|5923/6362/3669/5528|
|r2-256-4|9|3|0|5,7|5,6|7695/8537/5482/8831|
|r2-128-5|9|4|0|5,7|5,6|7416/8827/5518/8695|
|r3-128-1|9|2|0|6|5,6,7|13278/11909/10247|
|r3-256-2|9|4|0|6|5,6,7|13154/9925/8979|
|r3-32-3|9|1|0|6|5,6,7|7786/7755/8040|
|r3-256-4|9|4|0|6|5,6,7|10599/10351/11847|
|r3-128-5|9|3|0|6|5,6,7|8795/7057/9061|

## Gateway OTel spans

Sample count / p95 ms at 0.5% tracing. Windows use the k6 host timestamp
immediately before invocation through the next 60 seconds, also used for
host metrics and FDB status. Some Pull and Ack samples are too small to
interpret. These are gateway server spans without end-to-end parentage.

|Run-VUs-stage|LookupDecision|ReadHistory|CommitDecision|Pull|Ack|
|---|---|---|---|---|---|
|r0-128-1|1330/7.74|3732/7.12|1341/51.35|18/5.59|11/44.03|
|r0-256-2|1499/11.86|4235/11.53|1470/61.36|15/10.1|15/52.08|
|r0-32-3|772/2.41|2274/2.31|821/9.16|30/2.23|33/10.09|
|r0-256-4|1494/13.05|4409/12.14|1531/58.08|15/6.57|12/40.96|
|r0-128-5|1561/8.94|4425/8.21|1488/21.19|26/8.53|20/22.53|
|r1-128-1|1616/7.03|2741/5.73|1566/47.02|17/7.2|19/15.73|
|r1-256-2|1669/10.53|2959/9.08|1563/58.91|5/5.6|7/47.94|
|r1-32-3|928/3.01|1596/2.42|875/8.96|40/2.88|35/8.46|
|r1-256-4|1573/10.56|2978/9.6|1646/61.78|12/6.72|4/11.56|
|r1-128-5|1727/7.46|3238/6.49|1748/18.1|17/7.03|16/17.5|
|r2-128-1|1232/9.05|2219/8.69|1256/67.76|8/9.15|10/12.87|
|r2-256-2|1434/16.11|2501/14.96|1419/61.25|9/19.62|6/23.47|
|r2-32-3|859/3.04|1534/2.77|871/8.82|30/6.06|35/7.31|
|r2-256-4|1225/15.9|2280/15.56|1194/67.41|3/18.04|4/53.89|
|r2-128-5|1195/10.12|2243/9.87|1209/47.89|12/7.7|10/19.12|
|r3-128-1|1341/6.88|2412/5.25|1346/54.27|17/5.0|15/43.4|
|r3-256-2|1401/8.85|2348/7.59|1352/65.23|7/5.87|6/68.23|
|r3-32-3|972/3.0|1705/2.43|977/8.84|38/2.84|38/9.45|
|r3-256-4|1270/9.66|2342/8.59|1295/83.74|10/9.31|13/49.19|
|r3-128-5|1010/6.44|1822/5.13|975/54.47|5/5.36|8/78.99|

## Host telemetry

Mean non-idle CPU % including I/O wait / disk MB/s / network MB/s across
active hosts in each layer. Disk sums reads and writes on nvme0n1 and
network sums traffic in both directions excluding loopback. The shortest
series had 59 one-second samples.

|Run-VUs-stage|app|gateway|db|sql|k6|otelop|
|---|---|---|---|---|---|---|
|r0-128-1|31.0/0.0/12.1|43.4/0.0/22.0|17.9/25.7/15.5|5.8/7.8/0.3|42.5/0.0/7.2|7.2/0.9/0.1|
|r0-256-2|37.8/0.0/14.0|47.6/0.0/24.5|11.2/32.2/16.8|5.2/9.4/0.3|50.3/0.0/8.6|7.2/1.0/0.1|
|r0-32-3|22.6/0.1/7.4|35.2/0.1/14.8|11.2/15.3/11.5|6.8/7.8/0.3|27.7/0.0/4.3|6.9/1.0/0.1|
|r0-256-4|42.6/0.0/14.6|49.6/0.0/25.6|12.4/31.4/17.1|5.9/11.1/0.3|52.9/0.0/8.8|7.5/1.1/0.1|
|r0-128-5|38.9/0.1/14.1|51.4/0.1/25.6|12.8/29.6/17.8|7.5/10.6/0.3|48.9/0.0/8.3|7.3/0.9/0.1|
|r1-128-1|30.1/0.0/11.9|38.5/0.0/23.3|18.2/29.7/16.4|5.8/5.7/0.3|48.2/0.0/8.2|7.1/0.9/0.1|
|r1-256-2|33.6/0.0/12.7|38.5/0.0/23.9|10.9/31.6/15.4|5.1/6.6/0.3|51.4/0.0/9.2|7.2/0.9/0.1|
|r1-32-3|20.1/0.0/6.9|29.0/0.1/14.6|11.2/18.0/11.6|7.0/4.2/0.3|28.6/0.0/4.8|7.0/1.3/0.1|
|r1-256-4|35.4/0.0/13.0|39.8/0.0/24.4|12.0/32.5/16.4|6.0/8.6/0.3|52.3/0.0/9.3|7.2/0.9/0.1|
|r1-128-5|36.5/0.1/13.6|44.1/0.1/26.7|13.7/31.8/17.7|7.0/8.9/0.3|52.3/0.0/9.4|7.6/1.1/0.1|
|r2-128-1|25.1/0.0/9.4|52.4/0.0/35.9|15.5/25.0/13.0|5.0/4.4/0.2|38.6/0.0/6.6|7.2/0.9/0.1|
|r2-256-2|29.6/0.4/10.9|57.3/0.0/40.1|9.9/30.1/13.4|5.0/5.6/0.2|46.5/0.0/8.0|7.0/1.0/0.1|
|r2-32-3|19.4/0.0/6.5|46.3/0.0/26.6|9.4/16.4/10.4|6.4/4.8/0.3|27.9/0.0/4.5|6.9/1.4/0.1|
|r2-256-4|26.5/0.0/9.8|52.2/0.0/36.0|8.8/30.2/12.6|4.3/6.0/0.2|43.9/0.0/7.2|6.9/1.0/0.1|
|r2-128-5|26.5/0.1/9.5|53.7/0.1/36.2|9.6/27.4/13.6|5.1/6.0/0.2|40.4/0.0/6.7|7.1/1.5/0.1|
|r3-128-1|26.6/0.0/10.3|33.1/0.0/20.0|13.6/31.5/17.5|5.6/4.5/0.2|41.7/0.0/7.3|7.3/1.2/0.1|
|r3-256-2|28.4/0.0/10.7|32.9/0.0/20.0|12.0/35.0/18.4|4.3/6.1/0.2|46.2/0.0/7.9|7.3/1.4/0.1|
|r3-32-3|21.0/0.0/7.5|29.8/0.0/15.6|13.1/23.2/15.2|7.1/4.6/0.3|31.4/0.0/5.2|7.0/1.6/0.1|
|r3-256-4|27.9/0.1/10.4|31.9/0.1/19.4|13.3/32.9/16.1|4.7/5.8/0.2|43.4/0.0/7.6|6.5/1.1/0.1|
|r3-128-5|21.1/0.0/7.9|25.7/0.0/15.1|11.8/28.6/13.6|4.7/5.8/0.2|32.0/0.0/5.6|6.1/1.1/0.1|

## Interruptions, cost and cleanup

The first three provisioned fleets lost Spot instances. Their rates are
excluded. In the second fleet one interrupted audit found 292,479 SQL
receipts versus 292,452 gateway events and 28 callback retries. SQL
quantities and SKU totals matched. The gateway increments its counter only
after obtaining a fresh versionstamp. A replay after an uncertain commit
can return a recorded outcome without incrementing it. The cause of this
27-event difference was not isolated. Treat the counter as an observation,
not a durable ledger. This run cannot establish recovery correctness.

|AZ|Type|Hosts|First launch to down request|Fleet USD/h|Approx. USD|
|---|---|---:|---:|---:|---:|
|eu-west-3b|c7i.xlarge|11|13m57s|0.5449|0.127|
|eu-west-3a|c7i.xlarge|11|18m59s|0.5779|0.183|
|eu-west-3c|c7i.xlarge|0|No capacity|—|0|
|eu-west-3c|c6i.xlarge|11|11m57s|0.5526|0.110|
|us-east-2b|c7i.xlarge|11|29m27s|0.9460|0.464|

Spot, gp3 including provisioned performance and public IPv4 total about
$0.884 through teardown requests, roughly $0.91 allowing for termination.
This assumes the full fleet throughout each interval, excludes tax and
transfers and is not a bill. The final fleet had 60-minute autodown and
was explicitly deleted immediately after capture. SkyPilot listed no
clusters. EC2 showed all 44 instances terminated and all 44 requests
closed. No matching volumes, interfaces or Elastic IPs remained. The new
Ohio security group was explicitly deleted and verified absent. Existing
Paris groups and the dedicated instance profile were left intact.
