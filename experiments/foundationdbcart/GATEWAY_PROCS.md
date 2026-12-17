# Gateway parallelism at 200 cart additions per second

**Two Go slots reduced mean read cost on the shared gateway in
both orders. The split gateways did not repeat the benefit.** Keep
the defaults unchanged. With equal per-process slots, split reads
were still slower in both passes. This trial does not establish that
Go scheduling caused the previous split penalty.

|Change in mean read ms/add|Forward|Reverse|
|---|---:|---:|
|Shared, one → two slots|2.047 → 1.334 (−34.85%)|3.543 → 2.419 (−31.73%)|
|Split, one → two slots|2.174 → 1.490 (−31.45%)|4.402 → 4.479 (+1.75%)|
|Shared → split at one slot|+6.18%|+24.26%|
|Shared → split at two slots|+11.71%|+85.19%|
|Shared two → split one (old comparison)|+62.98%|+82.01%|

The shared result met the 5% test. Reject the split prediction and
the prediction that changing slots removes most of the premium.
In reverse, G0 got slower and G1 improved slightly with two slots.
The split Commit mean fell from 2.075 to 1.855 ms forward but rose
from 4.328 to 5.002 ms in reverse. Shared Commit means fell in both
orders, yet shared Commit p99 rose from 13.879 to 17.484 ms in
reverse. A mean improvement does not guarantee a tail improvement.

## Hypotheses and rejection rules recorded before the run

At 0f1bbab, the [prior trial](GATEWAY_ARRIVALS.md) compared shared
S2 (2 CPU, GOMAXPROCS=2) with split D1 (1 CPU and one Go execution
slot per gateway). D1 read cost per add was 18.9% and 51.5% higher
despite using only 0.148–0.216 cores per gateway without throttling.
[LookupDecision and ReadHistory](_trial/service.go) await FDB futures
and resume Go work for decoding, history processing and responses.
The cached Go binding at 3ce230b69616 uses a callback and a mutex to
wake waiters. One Go slot permits overlapping waits but runnable
handlers must share that slot with each other and with subscriber
RPCs on G0. Short bursts might queue even with low average CPU.
Native FDB threads can run concurrently. A second Go slot might also
increase scheduling overhead.

Predict at least 5% lower pooled Lookup plus History elapsed time per
successful add with two slots versus one, in each topology in both
orders. Reject separately per topology on either miss. If slots
explain most of the earlier split penalty, expect the D2 premium over
S2 to be less than half the positive D1 premium over S2 in each order.
Reject on either miss or absent original premium. Inspect individual
gateways, tails and Commit separately. This tests the response to
parallelism without directly timing Go scheduler queues.

Run S2 S1 D1 D2 then D2 D1 S1 S2. Keep the same three FDB processes
(double SSD) and PostgreSQL throughout. Restart both APIs, gateways
and one subscriber between arms after draining and auditing. Use
distinct generator and replay IDs, a 6 s warm-up and 20 s measured
window each at 200/s. Hold the previous non-gateway settings fixed.
Require exact delivery, zero drops, p99 start lag at most 20 ms,
checks, retry and cumulative audit success. Compare only pairs within
5 ms p99 start lag and one percentage point create fraction.

## Reproduction

Run from this directory at the experiment commit. Use a local Docker
Unix socket, installed Go and Buf, the existing Go module cache
including the unpacked binding, Python 3.10+ and the same local arm64
images as [the baseline](GATEWAY_ARRIVALS.md). The gateway build uses
a read-only path to that cached binding and disabled Go proxies.
The build runs with networking disabled. The trial uses one disposable
internal bridge without published ports or image pulls.

```sh
set -eu
python3 -B -m unittest gateway_procs_test gateway_arrivals_test arrivals_test durable_audit_test
build=$(BUF_DISABLE_TELEMETRY=true bash local-build.sh --gateway)
out=${build#Windows build directory: }
test -x "$out/cart"
python3 -Bu gateway_procs.py "$out" forward > "$out/procs.log"
python3 -Bu gateway_procs.py "$out" reverse > "$out/reverse.log"
python3 -B procs_report.py "$out/procs.log" "$out/reverse.log"
```

These commands reproduce the two retained passes on separate clusters.
For the originally planned continuous cluster, use `full` in place of
`forward`, skip `reverse` and pass only the first log to the report.
The runner removes its containers, network and volumes. Retain the log
before removing the unique build directory. To replay the saved data
offline, run `python3 -B procs_report.py raw/gateway-procs.log raw/gateway-procs-reverse.log`.
The five effects printed per half are S2/S1, D2/D1, D1/S1, D2/S2 and
D1/S2 as percentage changes. The three booleans test the two slot
hypotheses followed by the premium hypothesis.

### Controls

S serves both APIs from G0 with a two-core quota and 768 MiB. D serves
API 0 from G0 and API 1 from G1 with one core and 384 MiB each. The
suffix is GOMAXPROCS **per gateway**. Each arm records the configured
environment value and cgroup cpu.max. G0 also serves one subscriber.
The same instrumented binary measures all arms. The default combined
lookup path runs without optimistic Add or speculative history.
Each API retains two Go slots, two CPU and 384 MiB. The subscriber keeps
two slots, two CPU and 512 MiB. The three FDB 7.4.8 processes each
have two CPU and 1 GiB. PostgreSQL 19 has one CPU and 768 MiB with
fsync and synchronous_commit checked on. k6 2.4.0 has two CPU and
512 MiB with 64 preallocated VUs. The 17 quota units share eight VM
cores with unrelated work. No node has dedicated cores.

Each VU alternates APIs across serial iterations, with a fresh cart at
first use and every ten additions. Each command carries an ID. After
each synchronous addition, GetCart checks the line sum and GetTotals
checks the item count. The SQL projection runs asynchronously.
The 25 ms executor extension absorbs jitter and excess ticks send
nothing. Effective throughput includes that extension. The workload
is identical to the baseline except for generator IDs and the schedule.

RPC times are ServeHTTP wall times, excluding the App-to-gateway
transport. Pool individual samples before computing nearest-rank p95
and p99. Read ms/add is summed LookupDecision and ReadHistory time
divided by the corresponding successful additions (half the History
count). This includes the cost of CreateCart lookups and excludes
CommitDecision and background delivery. Gateway CPU is cgroup usage
seconds per elapsed second around k6. Combined CPU sums simultaneous
gateway estimates. The samples include small container sampling costs.

### Recovery rule recorded after the stopped window

The first pass completed. In the reverse pass D2 passed and D1
missed delivery. k6 failed and cleanup removed the cluster. Exclude
the interrupted reverse pass in its entirety. After VM pressure
subsides, restart only the reverse pass at the same rate and VU cap
with a new cluster. Compare within each pass, retaining both logs
and reporting the lost placement match across passes. No escalation.

The original log (`raw/gateway-procs.log`) retains the failed pass
through cleanup, omitting the local Python traceback. Its first D2
reverse window passed (1.602 ms/add). Then D1 reached the 64 VU cap,
delivered 3,995/4,000 cycles in 20.043 s with 11 executor drops
including slack, p99 start lag 64 ms, AddItem p99 218.38 ms and
12,433 successful checks. k6 exit 99 stopped the runner before
gateway snapshots, replay or audit for that arm. VM CPU some and
memory full avg10 were 24.33% and 1.48% after cleanup, falling to
8.17% and 0.44% before recovery. These samples cannot identify the
cause of the missed starts. The passing D2 and failed D1 are both
excluded from the effect estimates.

## Retained results

Rows 1–4 are the forward pass and 5–8 the restarted reverse
pass (`raw/gateway-procs-reverse.log`). Each measured window completed
all 4,000 scheduled additions. Creates add one Lookup and one Commit
each, so each arm handled 4,448 calls of each kind and 8,000 History
calls. Lag is k6 start delay in ms. Gateway event counters include
warm-up and replay. The final column counts events on disk from the
start of that pass.

|Arm|API adds 0/1|Creates|Adds/s|Drops|Lag p95/p99/max|Events G0/G1|Durable|
|---|---:|---:|---:|---:|---:|---:|---:|
|1S2|2000/2000|448|199.74|0|1.00/2.00/5.00|5779|5779|
|2S1|2000/2000|448|199.73|0|2.00/2.00/9.00|5779|11558|
|3D1|2000/2000|448|199.74|0|1.00/1.00/35.00|2890/2889|17337|
|4D2|2000/2000|448|199.75|0|1.00/2.00/8.00|2890/2889|23116|
|5D2|2001/1999|448|199.74|0|1.00/5.00/15.00|2892/2887|5779|
|6D1|1999/2001|448|199.73|0|2.00/3.00/18.00|2890/2889|11558|
|7S1|2000/2000|448|199.73|0|2.00/2.00/51.00|5779|17337|
|8S2|2000/2000|448|199.74|0|1.00/2.00/9.00|5779|23116|

### Gateway operations

Mean/p95/p99 in ms per RPC. The shared G0 row is also its total.
In split arms all denotes both gateways pooled by call. CPU is in
cores. Throttled time is in microseconds.

|Arm|Gateway|LookupDecision|CommitDecision|ReadHistory|Read ms/add|CPU|Throttled|
|---|---:|---:|---:|---:|---:|---:|---:|
|1S2|G0|0.477/1.024/1.855|1.929/3.545/6.375|0.402/0.799/1.436|1.334|0.226|0|
|2S1|G0|0.752/1.421/2.568|2.037/3.787/6.484|0.606/1.076/1.893|2.047|0.230|0|
|3D1|G0|0.811/1.638/2.942|2.090/4.082/9.614|0.645/1.219/2.630|2.191|0.154|0|
|3D1|G1|0.806/1.532/3.180|2.060/3.988/8.377|0.630/1.179/2.563|2.157|0.111|0|
|3D1|all|0.808/1.612/3.107|2.075/4.037/8.793|0.638/1.193/2.606|2.174|0.265|0|
|4D2|G0|0.543/1.204/2.814|1.858/3.950/8.679|0.443/0.943/2.172|1.490|0.151|0|
|4D2|G1|0.547/1.216/2.593|1.852/3.976/7.288|0.441/0.915/2.023|1.490|0.113|0|
|4D2|all|0.545/1.214/2.684|1.855/3.968/7.824|0.442/0.933/2.033|1.490|0.264|0|
|5D2|G0|1.769/5.718/14.162|4.957/16.195/33.256|1.283/4.161/9.404|4.533|0.274|0|
|5D2|G1|1.638/4.893/10.905|5.047/16.235/40.159|1.302/3.874/7.876|4.425|0.196|0|
|5D2|all|1.703/5.256/11.948|5.002/16.235/37.540|1.292/3.976/8.609|4.479|0.470|0|
|6D1|G0|1.655/4.767/10.576|4.295/12.330/20.926|1.254/3.756/7.048|4.348|0.241|0|
|6D1|G1|1.710/4.889/12.554|4.361/12.293/25.516|1.277/3.748/7.193|4.455|0.179|0|
|6D1|all|1.682/4.790/10.951|4.328/12.330/21.577|1.266/3.748/7.094|4.402|0.420|0|
|7S1|G0|1.355/3.592/7.213|3.108/8.098/13.879|1.018/2.852/5.206|3.543|0.318|0|
|8S2|G0|0.890/2.953/7.362|2.710/8.067/17.484|0.715/2.219/5.945|2.419|0.291|0|

### Resource limits and interference

PSI is the fraction of wall time in percent with some CPU stall,
full IO stall and full memory stall across the VM. Available is
the minimum sampled VM MemAvailable in MiB. Peaks are cgroup
memory.peak in MiB through measurement. CPU sums all trial services.
Max throttle is the highest percentage of throttled quota periods
across all services. Per-service usage, throttled period percentage,
throttled microseconds, end and peak MiB are in each log's summary
(k6 end memory unavailable).

|Arm|PSI CPU/IO/RAM|Available|Peak G0/G1|Trial CPU|Max throttle %|
|---|---:|---:|---:|---:|---:|
|1S2|3.52/1.85/0.26|2951|64|0.888|0|
|2S1|3.40/1.64/0.22|2926|46|0.912|0|
|3D1|4.20/1.55/0.39|2872|45/36|0.965|0|
|4D2|3.97/1.62/0.33|2833|48/33|0.952|0|
|5D2|12.33/3.20/0.60|2916|47/34|1.597|0|
|6D1|9.89/2.97/0.63|2893|47/33|1.498|0|
|7S1|6.86/2.22/0.42|2891|45|1.268|0|
|8S2|6.21/2.32/0.50|2860|59|1.153|0|

No retained measurement showed cgroup throttling. In the reverse
pass, VM CPU pressure fell from 12.33% to 6.21% as the trial's CPU
use fell from 1.597 to 1.153 cores. The same split two-slot setting
took 1.490 ms/add forward, 1.602 in the discarded first reverse
window and 4.479 in the replacement reverse window. This variation
and the failed delivery window limit causal conclusions. Neither low
average CPU nor zero throttling rules out scheduling delays. There
are only two retained observations per cell and no direct measurement
of runnable delay. Do not extrapolate to independent hosts.

The guard checked available VM memory, memory full avg10 and host
disk space roughly every two seconds during load with stop thresholds
of 512 MiB, 10% and 12 GiB respectively. Host space checks logged at
least 24 GiB free. The two clusters used the same address-to-role
mapping in status snapshots, including the same commit and GRV proxy
locations. Each first pre-warm snapshot listed two log roles per
process, then one per process at later snapshots. Snapshot agreement
does not prove uninterrupted role or key placement. FDB and SQL
processes remained live within each retained pass. The data and
processes were fresh on restart of the reverse pass.

## Correctness and scope

The eight retained windows completed 32,000 additions and 64,000
latest-state queries with zero failed checks. After each window API 0
created a separate cart and added an item. API 1 added another item,
then retried the first addition with its original ID. The response
and token matched the original and both APIs read exactly two units.

Each arm started with zero gateway counters. Its 5,779 events include
1,328 from warm-up, 4,448 from measurement and three from the replay
probe. Only the last three increased the counters after measurement,
split two on G0 and one on G1 when dedicated. The partitioned audit
ran outside load after every arm. It compared the cumulative feed,
history, heads, outcomes and drained cursor with SQL receipts, totals
and progress. Both retained passes ended at 23,116 durable events,
2,308 streams and 20,808 units each with zero rejections. This checks
replay and eventual agreement after drain. It does not establish
atomic SQL delivery or crash recovery.

Validation used the offline Python tests and local trial binary
including the partition, receipt and gateway compression tests.
The repository-wide check can install dependencies and start services
on ordinary Compose networks, outside the offline constraints.
