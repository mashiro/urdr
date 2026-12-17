# Where a successful cart addition spends time

Offline analysis at a5f5eae. **Instrument the command commit and the
two HTTP boundaries separately.** In the tuned four-host, two-gateway
series, doubling concurrency cost 26.64 ms per success. CommitDecision
accounted for 17.42 ms. Adding a second gateway at 256 VUs helped mainly
through reads. The local return to 32 VUs has a large unexplained component
even after charging the entire measured write transaction.

## Execution path and falsifiable hypotheses

[cart.js](../../tests/load/cart.js) runs constant VUs without think time.
Each synchronous JSON POST is decoded and checked before continuing.
One VU creates a cart on first use and after ten additions, waits for its
ID, calls AddItem with a command ID, then GetCart and GetTotals in order.
It checks line quantities and item count against its own successful adds.
Both reads depend on the write. Neither consumes the other's response.
Failures can short-circuit the iteration. Only fully checked stages enter
this analysis. The generator rotates Apps by VU and iteration, so all
calls in one iteration use the same App. The next iteration can switch.

* [App](_trial/app.go) derives a stable create ID from the command ID.
  The two API processes each use a fixed gateway, shared
  in r2. There is no further App forwarding. The gateway uses the FDB
  client. Local runs have one API and one gateway.
* [Remote command](../../cluster_client.go) plus the tuned
  [build overlay](command.patch) waits for LookupDecision. On a miss the
  [service](_trial/service.go) overlaps outcome and head reads, then
  fetches needed history at that read version. The App reuses the first
  page only for a matching stream and cached version, folds and decides.
  CommitDecision rechecks fingerprint/outcome and expected head with
  ordinary conflict reads, atomically writes head, history, feed and
  outcome, waits for transaction completion and obtains the versionstamp.
  A retry can recover a recorded result and fold at its pinned version.
  Baseline r0 also reads history separately on each fresh command.
* [GetCart](../../query.go) and GetTotals each call StateAt(id, 0).
  Each remote fold checks the current head even with cached events.
  The second read can find no new events but must see intervening writes.
  A cart fits one page. Command lookup, commit and both query history
  RPCs are serial on this path. Parallel FDB futures inside one RPC do
  not add separate intervals.
* No GetSkuTotals, after token or Passed wait occurs. runRemote starts
  one loop per reactor despite WithWorkers(32). One subscriber uses the
  first gateway to Pull up to 512 records after one cursor, applies a
  [SQL statement](_trial/main.go) deduplicating receipts by position,
  updating totals from fresh rows and advancing progress, then Acks in
  FDB. Redelivery after SQL commit must remain safe. Shared gateway and
  FDB contention can still affect foreground calls.

Tests of explanations for these existing runs, with dominance defined as
more than half the signed cycle change in the predicted direction:

1. Commit dominates the tuned 128 to 256 increase and the three to four
   host savings at high load. Reject separately for any comparison below
   or at half, or with reversed cycle direction.
2. Splitting gateways mostly helps LookupDecision plus ReadHistory.
   Reject if their combined savings fail the same test. A generator or
   transport explanation needs corresponding movement outside RPCs.
3. Local return slowdown mostly reflects write transaction time. Reject
   if callback plus transaction residual explains at most half. A history
   size explanation alone predicts recovery on the fresh control.
4. A mandatory SQL wait predicts a foreground dependency on the cursor.
   Check the code and observed calls. Draining later proves eventual
   agreement in this run, never zero interference.

## Accounting

For scheduled seconds S, constant VUs V and audited successful adds N,
effective cycle C = 1000 × V × S / N ms. Pool equal-VU repeats by summing
seconds, successes and counter differences before division. This matches
the reciprocal of pooled throughput. Graceful stop allows five seconds
for in-flight work. Startup, drain and incomplete VU occupancy can bias
C relative to actual mean iteration duration.

[Counter wrappers](_probe/spot.go) measure elapsed ServeHTTP time.
Subtract before from after on each process and sum. Mean per call is
elapsed / calls. Cycle cost is elapsed / N. Two equivalent views are

    C = Create + Add + Cart + Totals + outside App
      = Lookup + Commit + History + App remainder + outside App

App remainder subtracts the three foreground gateway costs from App
time. It includes App logic, encoding, transport and scheduling between
timers. Outside App includes k6 work, JSON checks, connection and wire
time, queues outside handlers and window error. Timer boundaries can
overlap response delivery. Neither residual isolates network latency.
Pull, Ack, SQL lag and nested DB waits are never added to either view.
Percentiles cannot be added to recover means.

### Saved paired series

[Build](paired-build.sh) r0 uses cf21140, r1–r3 use f7bcf80. Each fresh
arm had 40 s warm-up excluded, then 60 s each at 128, 256, 32, 256, 128.
All 24 windows passed checks and drained to matching receipts, units,
progress and events. One generator and two Apps throughout. r0/r1 have
four FDB hosts and two gateways, r2 four and one, r3 three and two.

Mean ms per call below. N is also the count **each** for Add, Cart and
Totals. K counts Create. Lookup and Commit each ran N + K times.
History ran 2N times plus N + K only in r0. For example r1 at 256 made
647,334 calls each to Lookup and Commit and 1,176,498 to History.
This is 4.201 gateway calls and 3.100 public calls per add, including
partial carts. These counts describe logical requests, not packets.

|Arm/VU|N|K|Create|Add|Cart|Totals|Lookup|Commit|History|C|
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
|r0/32|148401|14856|8.00|8.33|1.68|1.27|1.20|5.17|1.33|12.94|
|r0/128|523462|52470|17.86|18.74|3.63|2.71|2.79|11.77|3.00|29.34|
|r0/256|556875|55918|33.38|34.47|5.76|4.40|4.37|22.35|4.68|55.16|
|r1/32|164009|16417|7.04|7.32|1.59|1.22|1.45|5.47|1.22|11.71|
|r1/128|600296|60142|14.64|15.66|3.27|2.44|3.20|11.75|2.57|25.59|
|r1/256|588249|59085|33.65|33.33|4.70|3.72|4.60|27.57|3.74|52.22|
|r2/32|155231|15539|6.98|7.40|1.94|1.47|1.70|5.30|1.52|12.37|
|r2/128|447647|44890|20.11|21.10|5.01|3.78|4.69|15.76|4.12|34.31|
|r2/256|477465|47984|37.26|39.30|8.59|7.00|8.29|29.98|7.41|64.34|
|r3/32|177363|17752|6.24|6.58|1.53|1.15|1.41|4.75|1.15|10.83|
|r3/128|424558|42593|24.90|25.55|2.96|2.14|2.92|21.88|2.26|36.18|
|r3/256|478745|48118|45.26|46.10|3.97|3.09|3.96|40.96|3.13|64.17|

Each cell below gives **change in ms per add (percent of ΔC)**.
Shares use unrounded differences. Negative shares offset the change.
Values above 100% are possible. These are accounting identities, not
causal estimates.

|Change|ΔC|Lookup|Commit|History|App remainder|Outside App|
|---|---:|---:|---:|---:|---:|---:|
|r1 128→256|26.64|1.54 (6)|17.42 (65)|2.33 (9)|0.99 (4)|4.35 (16)|
|r2 128→256|30.03|3.97 (13)|15.66 (52)|6.56 (22)|0.55 (2)|3.29 (11)|
|r3 128→256|27.99|1.15 (4)|21.00 (75)|1.72 (6)|0.69 (2)|3.43 (12)|
|GW 1→2, 32|−0.66|−0.28 (42)|0.19 (−29)|−0.59 (89)|0.00 (−1)|0.01 (−2)|
|GW 1→2, 128|−8.73|−1.63 (19)|−4.42 (51)|−3.10 (36)|0.10 (−1)|0.33 (−4)|
|GW 1→2, 256|−12.12|−4.06 (34)|−2.65 (22)|−7.33 (60)|0.54 (−4)|1.39 (−11)|
|FDB 3→4, 32|0.88|0.05 (5)|0.79 (90)|0.14 (16)|−0.03 (−3)|−0.07 (−8)|
|FDB 3→4, 128|−10.59|0.31 (−3)|−11.15 (105)|0.62 (−6)|−0.08 (1)|−0.29 (3)|
|FDB 3→4, 256|−11.94|0.70 (−6)|−14.73 (123)|1.23 (−10)|0.23 (−2)|0.63 (−5)|

* r1 throughput went from 5,002.5 to 4,902.1 adds/s. In the public
  view Create, Add, Cart and Totals grew by 1.91, 17.66, 1.43 and
  1.28 ms. Commit dominates all tuned load increases. Baseline r0
  shows only 45% commit share. At 256 r0→r1 saved 7.02 ms in History
  but Commit grew 5.75 ms, leaving 2.94 ms net savings after all terms.
  The overlay, compression and transaction changes traveled together.
* r2→r1 Lookup plus History saved 54% and 94% of net improvement at
  128 and 256. At 256 the two public reads saved 7.17 ms together
  (59%). The combined command lookup sits inside command time.
  Gateway Commit actually grew from 29.24 to 31.30 ms/add on the first
  256 pass and fell from 37.19 to 29.41 on the second.
* r3→r1 supports commit dominance at high load. The single 32 pass
  reverses direction. The r3 128 cycles were 31.58 and 42.35 ms.
  Placement, time, shared growing histories and differing dataset sizes
  prevent a per-host scaling claim. No paired arm measured 32 before
  high load.
* r1 outside App rose from 2.75 to 7.09 ms. The saved generator
  non-idle CPU ranges overlap (48.2–52.3% and 51.4–52.3%). Aggregate
  non-loopback traffic from [metrics](paired.sql) divided by add rate
  was about 1.76–1.77 and 1.88–1.89 decimal kB/add. This includes
  unrelated traffic. CPU averages cannot exclude hot cores or stalls.
  The largest sampled r1 events minus SQL progress was 251 at 256.
  Snapshots are sequential and sparse. A drained single feed may still
  queue, especially if Ack or SQL slows.

## Local App series

[Local](local_commit.py) and [history/fresh](future_app.py) use the
original binding with the tuned overlay, a separate SQL subscriber and
a restarted API each stage. Exclude 10 s warm-ups. Difference cumulative
SQL counts for 30 s stages and check against k6 checks and transaction
counts. W is creates plus N, so each query ran N times and creates ran
W − N times. Internal RPC counts here are inferred from the normal path
only. [Phase timers](_trial/phase.go) cover W CommitDecision transactions.
B and R are mean callback and remaining Transact ms **per write**.
B includes blocked future reads. R includes commit, scheduling, setup
and retry overhead. Times are truncated to microseconds. The final
three columns partition C after scaling by W/N.

|Stage/VU|N|W|B|R|C|Callback/add|R/add|Other/add|
|---|---:|---:|---:|---:|---:|---:|---:|---:|
|history 1/32|60643|66723|1.56|4.43|15.83|1.71|4.88|9.24|
|history 2/128|68671|75599|6.11|11.05|55.92|6.73|12.17|37.03|
|history 3/256|45942|50631|18.27|31.01|167.17|20.13|34.18|112.86|
|history 4/32|31521|34688|3.16|6.91|30.46|3.48|7.61|19.37|
|history 5/32 after 30 s pause|44392|48847|2.22|5.24|21.63|2.44|5.76|13.42|
|fresh 1/32|34995|38511|2.76|6.97|27.43|3.04|7.67|16.72|
|local 1/32|62140|68369|1.68|3.88|15.45|1.85|4.27|9.33|
|local 2/128|70878|78031|6.23|9.48|54.18|6.86|10.44|36.88|
|local 3/256|59970|66104|14.85|20.40|128.06|16.37|22.49|89.21|
|local 8/32|31916|35122|3.43|6.90|30.08|3.78|7.59|18.71|

* First 128→256 cost +111.25 ms in history and +73.89 in local.
  Callback, R and other shares were 12/20/68% and 13/16/71%.
  Local stages 3/6 with 160 idle connections versus 4/5 with 320
  gave **+27.43 ms** pooled at 256. These are idle retention settings,
  not concurrency limits. Order and host drift preclude attribution.
* Returning to 32 cost +14.63 ms in each series. History split
  +1.77/+2.73/+10.12 ms (12/19/69%). Local split +1.93/+3.33/+9.38
  (13/23/64%). Reject transaction dominance. After the pause +5.80 ms
  remained versus history 1, 72% outside Transact. Fresh was still
  +11.60 ms (64% outside). History alone fails the recovery prediction.
* History Add/Cart/Totals HTTP medians moved from 7.36/2.61/1.95 to
  13.52/5.47/4.09 ms. The raw summaries omit their means. Other includes
  both reads, lookup, post-transaction stamp, serialization, transport,
  generator and scheduling. No exact local per-operation split is
  identifiable. [Future probes](FUTURE.md) and direct sweeps omit the
  full App chain. Their readiness timings cannot be transferred into
  either App budget. Host contention remains unresolved.

## Experiments worth running later

At r1/256, the following optimistic bounds hold only at fixed remaining
cost and unchanged queueing. Rate gain for saving x is x / (C − x).
Do not stack overlapping estimates.

1. For clients that require both reads after Add but no order between
   them, issue both existing queries concurrently after success.
   Keep each independent latest-head check. The handler overlap alone
   saves at most E[min(Cart, Totals)] ≤ min(means) = 3.72 ms (7.7%
   rate gain). At 128 the bound is 2.44 ms (10.6%). Extra connection
   and queue pressure can erase it. Keep the serial benchmark as control.
   Clients relying on ordered observations must stay serial.
2. For this pure Add decision returning only version and token, test a specialized internal append
   that can decide without a prior fold. Only use it if the same response,
   version, token, validation and replay can be produced. Preserve the
   ordinary atomic outcome/fingerprint and head checks, existing conflict
   semantics and fallback for state-dependent commands. Even removing
   **all** lookup handler time including creates saves at most 5.06 ms
   (10.7%) before interaction effects. Add-only savings are smaller and
   unavailable separately. Keep the public API and durable commit wait.
3. Profile connection reuse, allocation and codecs first. Eliminating
   the entire App remainder would save 2.24 ms (4.5%). Eliminating all
   outside App time would save 7.09 ms (15.7%). These unrealistic ceilings
   include necessary work. Neither estimates pure transport savings.

Randomize paired control/treatment order across independent starts with
matched placement, history, quotas, durability, IDs and warm-up. Repeat
32→128→256→32 with pause and fresh controls. Hold total VUs fixed when
splitting generators with disjoint IDs. Compare matched offered rates too.
Collect per-VU iteration and request means, blocked/connect/send/wait/
receive times, connection reuse, paired App client and gateway server
spans, FDB transaction phases, per-core CPU, run queues and throttling.
Measure nested intervals on the same requests. Vary subscriber delay
independently, track cursor gap and lag through drain and restart.
Require reproducible throughput gains with lower targeted time, no p95
or p99 regression and zero failed checks. Race writers and readers across
Apps, retry identical and conflicting IDs after lost replies, verify
latest visible state, replayed token and one durable outcome, then crash
between SQL commit and Ack and verify unique receipts and exact totals.
No tuning or new DB run was performed here.

## Offline reproduction

From this directory with Python 3.10+ and the standard library only:

```sh
python3 -B -m unittest app_budget_test
python3 -B app_budget.py
python3 -B app_budget.py "$HOME/.local/share/urdr/load-tests/tuned-qd3NVx63"
```

The second command uses only tracked raw/local-app.log,
raw/future-history.log and raw/future-fresh.log. The third also requires
the original private series.jsonl and metrics.csv. It prints individual
stages, pooled counts and means, both delta views and local comparisons.
No network, monitoring service or database is needed. Inputs stay in place.
