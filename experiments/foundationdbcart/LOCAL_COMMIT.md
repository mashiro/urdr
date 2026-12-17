# Local commit experiment on f729ad9

**Keep the current settings. Audit durable positions instead of relying
on the Gateway event counter.** The direct path still spent 64–66% of
transaction time outside callbacks at 256 clients. A fresh real cluster
reproduced a ten-event counter gap with all SQL quantities intact.

## Before measurement

[Paired results](PAIRED_RESULTS.md) put r1 commit RPC p95 near 60 ms at
256 VUs with little gain over 128. The reported 0.96 correlation with disk
write time could also reflect common load or queueing. It cannot identify
a cause.

In _trial/service.go a fresh add issues ordinary outcome and head reads
together. A concurrent winner on either can force FDB to retry. A stale
expected head aborts at the service. One transaction writes head, stamped
history, stamped feed key and stamped outcome. No application group commit.
The binding waits on Commit().Get() inside Transact and may retry through
OnError. Only then does the service fetch the stamp and count the event.
Pull scans up to 512 after one shared cursor. SQL inserts unique receipts,
adds only fresh quantities and advances progress in one statement before
Ack conditionally advances the FDB cursor. Acks count callbacks.

1. If most time lies outside callbacks inside Transact even directly,
   gateway transport alone cannot explain the tail. Reject dominance if
   this residual averages less than half of transaction time at high load.
   It includes scheduling, setup and retries, not just commit or disk.
2. Expect a knee where doubling concurrency buys under 10% rate and
   increases p95. If growth continues, leave saturation unresolved.
3. One App with 256 VUs can exceed the 160 idle HTTP connection budget.
   Test 320 with no other tuning. Require repeatable throughput gain and
   lower p95 without worse p99 or audit failures to retain.
4. Losing an RPC after counting should leave totals intact. Losing the
   binding result after durability but before counting may leave one more
   durable record than counted. Reject if replay duplicates or counts it.

## Reproduce offline

Use a fresh checkout with the changes in this experiment. Use a local
Docker Desktop socket on arm64, 8 CPUs and 8 GB shared. Have Go 1.27.5,
buf, Python 3, patch, all Go modules including the binding pinned by
local-build.sh, and local images urdr-fdb748, postgres:19.0 and
grafana/k6:2.4.0 already available. The build uses the existing overlay
and a private .local directory. Do not run the networked build scripts.
Run from the repository root, one experiment at a time.

```sh
cd experiments/foundationdbcart
export MISE_OFFLINE=1
bash local-build.sh
for mode in test fault burst app sweep; do
  python3 -u local_commit.py "$mode" >".local/$mode.log" 2>&1 || break
done
```

Each invocation uses a fresh internal network, three FDB 7.4.8 processes
(double SSD, three coordinators, 2 CPU cap and 1 GiB per container, 960
MiB server memory and 128 MiB cache), disposable Docker volumes, no
published ports and no image pulls. The memory warning matters. This is
well below FDB's recommended 4 GB per process. Logical zones share one VM
and disk. The runner checks host space and removes its resources on exit.
The Go build cache and binaries stay under .local for reuse. Keep at least
12 GiB free. Local tests target the overlay, which ordinary module tests
skip. The repository-wide check can install npm dependencies and start
unrelated services and was excluded from this offline experiment.

## Measurement boundaries

Enable LOCAL_PHASES=1 only on the trial gateway. POST /window swaps the
active accumulator. Snapshot after drain since in-flight requests keep
their original window. Each operation records integer microseconds in
fixed atomic histograms. Report nearest-rank bin ceilings (16 bins per
doubling, exact below 32 microseconds) and means of individual samples.
Retry units are extra callback invocations per operation. These are not
counts of transport retries or an FDB conflict classification.

* Read is summed wall time inside MustGet for issued futures. The two
  reads overlap. Issuing requests, decoding, checking, serializing and
  scheduling mutations also contribute to callback time. Deferred timers
  include attempts unwound by FDB panics.
* Total wraps the transaction helper. Residual is total less **all**
  callback intervals for that call. It contains commit future wait,
  binding overhead, retry delay and scheduling. Percentiles are computed
  separately, never subtracted. Stamp measures only the later Get on a
  fresh accepted decision. It excludes token formatting and RPC work.
* Ack uses the same transaction timers with one progress read and no
  stamp fetch. SQL receipt lag is wall time from event construction in
  the transaction to SQL insertion, before SQL commit and Ack.
* No per-request logs or external exporters. The local benchmark uses
  ready futures, parallel writers and the same timers and counters. It
  estimates instrumentation cost in isolation, not whole-service slowdown.

## Design

The sweep compares a direct service call with the generated Connect
client through the real HTTP gateway on loopback in the same Go process
(3 CPU cap). Both execute the identical transaction on real FDB with
ordinary reads, a durable outcome and synchronous commit. Both build
32-character stream IDs with separate fixed-width stage/arm prefixes,
ten writes per stream, 30-character command IDs, 80-byte AddItem
protobufs and 16-byte CartEvents. No history RPC, decision logic,
projection or Ack competes here. The loopback arm includes codec, HTTP,
dispatch and shared CPU contention. It does not estimate a network hop
between machines. Client timing excludes request construction. Rate
includes construction and final drain. Each pair alternates arm order.
After two 3 s warm-ups, each arm runs 8 s per level up then down.
These are short probes. Time drift and cumulative history remain.

The full run uses one fresh API process per stage, one gateway and one
subscriber (2 CPU caps each), one PostgreSQL 19 writer (1 CPU cap, fsync
and synchronous_commit on), k6 (2 CPU cap), and the same FDB deployment
shape. The caps oversubscribe the VM. tests/load/cart.js uses command
IDs, cart creation, ten adds per cart and both queries after every add.
A 10 s warm-up precedes eight 30 s stages. The idle budget changes both
the global and per-host idle limits together for the one gateway.
Rates use k6 counts per configured second including graceful completions.
Pending samples subtract SQL progress from a later gateway counter about
every three seconds. The gap includes writes during the two Docker calls.
Use it as a rough indicator, not a precise queue depth. SQL lag
percentiles in the audit are cumulative. All stages share growing state.

## Full App results

App log (`raw/local-app.log`). Stage 0 is warm-up. Latency pairs are
p95/p99 in ms. Read, residual and total refer to CommitDecision.
Share is mean residual / mean total. Pending is the largest sampled gap.

|Stage|VUs|Idle|Adds/s|AddItem|Read|Residual|Total|Share|Ack|Ack calls|Pending|
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
|0|32|160|2122.7|15.61/26.96|3.1/5.9|8.2/15.4|10.8/20.5|75%|10.8/17.4|1000|155|
|1|32|160|2071.3|17.58/31.09|3.7/8.7|9.2/18.4|12.8/23.6|70%|11.8/22.5|3059|174|
|2|128|160|2362.6|54.53/80.18|13.8/24.6|23.6/38.9|34.8/53.2|60%|28.7/47.1|1028|360|
|3|256|160|1999.0|130.13/196.99|32.8/51.2|47.1/77.8|73.7/118.8|58%|65.5/118.8|490|551|
|4|256|320|1268.5|221.50/372.70|57.3/106.5|73.7/139.3|118.8/204.8|58%|102.4/188.4|335|420|
|5|256|320|1756.8|147.99/202.95|38.9/65.5|61.4/86.0|90.1/139.3|59%|81.9/127.0|450|382|
|6|256|160|1611.5|157.39/224.57|41.0/61.4|59.4/98.3|94.2/147.5|58%|81.9/147.5|392|508|
|7|128|160|1330.2|115.47/213.73|27.6/53.2|45.1/86.0|69.6/127.0|62%|63.5/127.0|586|315|
|8|32|160|1063.9|36.61/62.98|7.9/14.8|18.4/30.7|24.6/45.1|67%|23.6/43.0|1651|188|

All 1,318,535 checks passed including warm-up. No observed service
conflicts or callback retries. Every audit drained. After killing and
restarting the subscriber at rest, progress, receipts and the event
counter still agreed at 468,255. SQL counted 425,140 adds and units with
zero mismatched SKUs. Cumulative receipt lag p95/p99 was 142/232 ms.
At 256 with idle 160 the mean batch inferred from events per Ack rose to
135 and 136 from 22 and 21 at 32. This amortizes cursor commits but
the single consumer and SQL writer remain shared.

Keep 160. At 256 the 320 arm averaged 1,513 adds/s versus 1,805 for
160 (−16%). One pair improved and the other deteriorated. The same
baseline at 32 lost nearly half its rate between stages 1 and 8.
Time, cumulative data, changing load on the shared VM and caches can
mask an effect. The first 128 to 256 transition lost 15% while the
return pass gives a 21% gain comparing 256 to 128. The App has no
stable measured knee. Neither a causal regression from the idle budget
nor a transferable capacity follows.

At 256 the read waits accounted for over 99% of mean callback time.
Callback means in stage order were 14.85, 22.48, 16.43 and 18.08 ms.
Stamp p95 was at most 4 µs. Stamp p99 reached 7.17 ms in stage 4
despite a mean of 154 µs. The late fetch can stall, but it does not
explain the typical transaction time. The timer benchmark (`raw/local-test.log`)
measured 178 ns/op and zero allocations per operation on three Go CPUs.

## Counter evidence

* TestCombined (`raw/local-test.log`) loses a reply **after** the service
  counts a fresh decision. The App recovers the same token via lookup.
  The counter is one. The test also forces a stale head and observes
  one explicit conflict followed by a successful decision.
* Fault test (`raw/local-fault.log`) runs the first callback again inside
  the transaction runner after a real successful FDB commit, before
  returning to the service. This models an unknown result without
  injecting an actual FDB error. The retry reads the recorded outcome.
  There is one extra callback, no stamp fetch and zero events counted.
  SQL applies the event, then the test refuses Ack. Killing the subscriber
  and allowing Ack on restart causes redelivery. Resubmitting the same
  AddItem returns the same token. SQL still has one receipt, one unit,
  one item in totals and progress of one. The recorded outcome, feed,
  history, SQL position and response token agree. SQL progress already
  held stamp `00000000064b7e730000` while the FDB cursor was empty.
  After restart the cursor reached that stamp. The test reads the
  gateway command key because the App scopes the client ID.
* In the initial probe (`raw/local-initial.log`) the harness incorrectly
  rejected replay responses even when they returned the expected version
  and a token. It stopped 15 workers, so exclude its throughput. There
  were 16,595 calls, 16,580 stamp fetches and 32 extra callbacks.
  The revised sweep counts valid responses, checks every replay against
  pinned history after the timed interval and requires successes to equal
  counter increments plus replays. The first HTTP warm-up saw 26,973
  successes, 26,962 counted events, 11 replayed decisions and 32 extra
  callbacks without intentional faults or application-level resends.
* Independent cold burst (`raw/local-burst.log`) runs just the first
  3 s HTTP arm on a new FDB cluster. No fault injection. There were
  23,939 successful requests, 15 extra callbacks, 10 replays and 23,929
  events counted. After the original gateway exited, a new gateway and
  subscriber drained the persisted feed into a fresh SQL database.
  Receipts, quantity sum, SKU total and progress all reached 23,939.
  The comparison uses the original counter saved before exit. Timing
  around cluster creation varies, so a repeat can have zero replays.

These observations establish a mechanism for undercounting. They do
not identify the binding error behind any natural retry or prove what
caused the historical 27-event difference. A retried transaction may
also eventually write a fresh outcome. Do not add retries to events
or count every replay. Audit durable identities and quantities instead.

## Matched CommitDecision results

Raw sweep (`raw/local-sweep.log`). Fields after "sweep" are pair number,
HTTP flag, concurrency, elapsed seconds, successes/s, failures, cumulative
service conflicts and retries, event counter delta, replay responses and
per-arm histograms. Retry aggregates cover all service transactions
including history checks between arms. Pair 0 is warm-up, excluded here.
Latency pairs are p95/p99 ms. Share uses means as in the App table.

|Pair|Clients|Path|Success/s|Client|Read|Residual|Total|Share|Stamp p99 µs|
|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|
|1|8|direct|2934.0|4.6/13.3|0.8/1.8|3.8/12.3|4.6/13.3|83%|4|
|1|8|HTTP|2945.5|5.1/11.3|1.1/2.0|3.7/9.7|4.9/10.8|80%|4|
|2|32|HTTP|6975.2|8.7/22.5|2.8/4.9|5.4/18.4|7.9/21.5|68%|9|
|2|32|direct|5063.0|16.4/43.0|4.0/7.7|11.3/38.9|16.4/43.0|71%|9|
|3|64|direct|5416.5|34.8/61.4|7.7/23.6|26.6/53.2|34.8/61.4|71%|13|
|3|64|HTTP|6843.2|25.6/43.0|5.9/19.5|16.4/34.8|23.6/41.0|69%|639|
|4|128|HTTP|6416.0|45.1/81.9|13.3/29.7|34.8/69.6|43.0/81.9|68%|1983|
|4|128|direct|7483.7|43.0/94.2|14.3/29.7|32.8/59.4|43.0/94.2|68%|37|
|5|256|direct|6972.3|81.9/127.0|31.7/61.4|59.4/86.0|81.9/127.0|64%|543|
|5|256|HTTP|6987.3|77.8/127.0|31.7/49.2|57.3/90.1|77.8/122.9|64%|895|
|6|512|HTTP|7903.6|122.9/172.0|49.2/65.5|81.9/114.7|118.8/155.6|62%|7167|
|6|512|direct|6810.9|172.0/213.0|69.6/110.6|114.7/155.6|172.0/213.0|63%|11|
|7|512|direct|7930.6|118.8/163.8|61.4/73.7|90.1/118.8|118.8/163.8|61%|231|
|7|512|HTTP|6430.6|147.5/172.0|59.4/90.1|102.4/131.1|139.3/163.8|64%|14|
|8|256|HTTP|7163.1|81.9/110.6|29.7/45.1|63.5/81.9|77.8/110.6|65%|991|
|8|256|direct|7710.0|81.9/106.5|31.7/51.2|59.4/86.0|81.9/106.5|66%|23|
|9|128|direct|7261.1|51.2/98.3|15.4/43.0|34.8/69.6|51.2/98.3|67%|6|
|9|128|HTTP|5868.6|57.3/90.1|18.4/34.8|43.0/69.6|55.3/86.0|69%|83|
|10|64|HTTP|3552.8|47.1/196.6|13.8/53.2|27.6/172.0|45.1/196.6|69%|8|
|10|64|direct|6693.7|23.6/43.0|6.9/28.7|17.4/28.7|23.6/43.0|64%|4|
|11|32|direct|5693.6|16.4/34.8|2.9/6.4|13.3/29.7|16.4/34.8|73%|6|
|11|32|HTTP|4927.7|19.5/31.7|4.9/14.3|12.8/25.6|19.5/30.7|70%|7|
|12|8|HTTP|2858.0|7.2/18.4|1.4/3.3|4.6/16.4|6.9/18.4|75%|6|
|12|8|direct|3368.2|5.4/13.3|1.2/2.4|3.8/10.2|5.4/13.3|73%|4|

All 1,140,830 measured calls outside warm-up succeeded with no new
callback retries, replays or service conflicts. Mean direct rates at
128/256/512 were 7,372/7,341/7,371 per second, with p95 rising from
43–51 to 119–172 ms. HTTP rates were 6,142/7,075/7,167. A sustained
plateau by the doubling criterion appears around 128 direct and 256
HTTP using two-pass means. Individual pairs are noisy. HTTP at 64
ranged from 3,553 to 6,843/s and the faster arm at 512 reversed.
These observations cannot precisely locate a knee or isolate the
incremental transport cost.

At 256, residual time averaged 64–66% of transaction time on either
path. Direct residual p95 was 59 ms twice. Removing transport alone
leaves a substantial tail. The App also experiences slower reads and
Ack under load. Neither these measurements nor correlations from the
prior machines distinguish log flush, proxy queues, shared CPU, Go
scheduling or other FDB work. Do not infer EBS latency or throughput
from Docker volumes. A useful next measurement would timestamp binding
commit submission and future readiness separately and align them with
log and proxy queue samples. Keep durable writes and command outcomes.
Disjoint streams here avoid hot heads. New gateways cannot remove
same-head contention, partition the single feed or move existing data.
No cell failure, physical redundancy or online expansion was tested.
