# Fixed arrival rates for optimistic AddItem

## Evidence and rules before the run

Use [c3626e6](OPTIMISTIC_ADD.md) unchanged. In its fixed-VU log, the
first 128 pair moved mean AddItem App time from 41.28 to 26.99 ms.
GetCart and GetTotals App means fell too (17.77 to 15.12 and 13.39
to 11.42), even as query HTTP p99 increased. At 256, first-pair
GetCart time inside the App grew by 0.63 ms and time outside by
4.32 ms. The reverse comparison grew by 7.98 and 5.29 ms, even though
the candidate completed fewer adds. Load alone may be insufficient
to explain the tails. Means cannot attribute individual slow requests.

Use the existing serial cart.js default function. Each VU retains its
own cart and added count across iterations, creates before its first
add and after ten adds, and issues GetCart then GetTotals after each
success. One iteration schedules one add cycle. The generator prefix,
VU, local iteration, operation and timestamp distinguish command IDs.
Use one fresh k6 process and generator index per stage. VUs cannot
share a cart. With an open model the next free VU can vary, changing
the number of partial carts. Keep preallocation equal to the cap to
avoid starting more VUs during load. Keep the same single API, cache,
subscriber, checks and synchronous durability as before.

1. Schedule 400 and 1,100 cycles/s for 20 seconds each, with 64 and
   160 preallocated VUs respectively. The first is below even the
   slowest prior 32 VU control (724/s), the second below both prior
   128 controls (1,399 and 1,655/s). Warm for 10 s at 400/s in A.
   Use A B B A per rate on the same cluster, restarting only the API
   and generator. No acceleration after a drop or failed drain.
2. Require no drops, errors or interruptions, exact target starts
   and completions, start lag p99 at most 20 ms and pairwise p99 lag
   difference at most 5 ms. Invalidate a comparison on unequal RPC
   patterns beyond skipped lookups, below 85% eligible adds, over
   one percentage point difference in create fraction, or any failed
   check or SQL audit. Stop on pressure as in the prior trial.
3. Test each query separately. Predict that at matched rates neither
   query will have over 5% higher HTTP p99 in both adjacent comparisons
   at the same rate. Reject for that query and rate on repeated excess.
   An inconsistent result cannot establish equivalence or causality.
   Keep the default. Even a candidate for further evaluation requires
   at least 5% lower AddItem p95 and p99 in every pair with neither
   query tail worse, at full delivery.

### Scheduler correction before the measured round

The first warm-up tripped both exact counts. k6 ran 4,001 rather
than 4,000 starts and completions in 10 s (no drops, first start 3 ms,
p99 lag 2 ms). That stopped the runner before its SQL audit or any
measured pair. Keep the exact target. Allow 25 ms of executor time
past the nominal interval for timer jitter and return immediately
on ticks with iterationInTest at or beyond the target. Report all
executor iterations separately. Those ticks issue no HTTP calls.
Do not discard late target slots, failures or dropped iterations.
The k6 drop threshold covers even the extra ticks. The original
HTTP summary still divides by the nominal duration. Use explicit
cycle counters instead of the padded iteration duration statistic.

## Reproduction

Use the same installed tools, cached modules, local Docker Unix socket
and three existing images as [the prior run](OPTIMISTIC_ADD.md).
Do not run other experiments concurrently. From experiments/foundationdbcart
substitute the freshly printed directory. The build is offline with Go
proxy and checksum services disabled and uses the existing local FDB
module. Docker runs with pulls disabled and either no network (build)
or its own internal network. The [runner](arrivals.py) reuses the
read-pages guard and removes the cluster after the round. Stop at less
than 12 GiB host free disk, less than 512 MiB available VM memory or
full memory PSI avg10 at least 10%. Sampling can miss transient peaks.

```sh
set -euC
export MISE_OFFLINE=1 BUF_DISABLE_VERSION_CHECK=1
bash local-build.sh --optimistic
out=.local/windows-REPLACE
python3 -uB arrivals.py low "$out" >"$out/low.log"
python3 -B arrivals.py report "$out/low.log"
python3 -uB arrivals.py high "$out" >"$out/high.log"
python3 -B arrivals.py report "$out/high.log"
```

Offline analysis only, using the log (`raw/arrivals.log`) and prior
fixed-VU data. Prior columns follow CreateCart, AddItem, GetCart,
GetTotals, each as inside/outside means.

```sh
python3 -B -m unittest arrivals_test optimistic_test read_pages_test app_windows_test app_budget_test
python3 -B arrivals.py prior raw/optimistic.log
python3 -B arrivals.py report raw/arrivals.log
python3 -B arrivals.py report raw/arrivals-high.log
```

The [k6 wrapper](arrivals.js) keeps the existing scenario name for
the operation metrics. The original table labels its rows by the VU
cap. Used counts distinct VUs entering a target slot. It measures
neither simultaneous in-flight requests nor saturation. The first
start is relative to scenario start, excluding Docker setup. Lag
uses the nonnegative difference in ms between JS entry on the k6
wall clock and iterationInTest × 1,000 / rate. This estimates schedule
slip at millisecond clock resolution for one generator with zero
drops. A drop would invalidate this numbering as a timing reference.
Effective rate divides completions by the k6 reported elapsed time
including end padding and any drain. This is an open-loop arrival
schedule for cycles. Later requests in each cycle still wait for the
preceding response and can bunch together differently between arms.

### Overload stop and replacement plan before resuming

The first 1,100/s control exhausted 160 VUs. It completed 13,763 of
22,000 target cycles (62.56%, 688.15/s nominal). k6 dropped 8,265
executor ticks including padding, with a target shortfall of 8,237.
The apparent 7,484 ms lag p99 includes missing ticks. All 42,729
checks on served requests passed. AddItem, GetCart and GetTotals
p95/p99 were 239.64/374.18, 119.10/214.57 and 91.19/143.04 ms.
The last sample showed zero pending. The k6 thresholds stopped the
runner before its SQL audit and final pressure snapshot. It removed
the first cluster. There is no usable comparison at 1,100/s, and no
claim of durable equality for that stage.

Preserve the completed 400/s comparison. Replace only the incomplete
higher-rate block with 600/s (below observed served rate), 96 VUs,
20 s stages on a fresh cluster with the same 400/s warm-up. Keep
the same four-arm order, gates and stop conditions. Avoid rerunning
1,100/s. Compare only within a rate. Cross-rate differences are
confounded by cluster recreation. Save SQL and PSI even on a failed
k6 threshold in the replacement block, then stop.

## Matched comparisons

L and H refer to the first (`raw/arrivals.log`) and
replacement (`raw/arrivals-high.log`) clusters, each with its own
warm-up at index 0. The boundary warm-up (`raw/arrivals-boundary.log`)
and overloaded control remain in the evidence. Reproduction runs
only the two bounded blocks, omitting those failed setups. Both
clusters used the prior three-process double SSD configuration with
one API, gateway and subscriber, PostgreSQL 19, k6 2.4.0 and the
same quotas. Storage grew within a block. Reversal cannot remove
arbitrary time effects or differences in background activity.

N equals target, actual starts, completions and successful adds for
each audited row. Dropped iterations were zero throughout these rows.
Ticks include padding. Used VUs equaled their cap. K is creates and
Lkp is the gateway lookup count. Each row had N + K commits and 2N
history calls. GetCart needed N ranges and GetTotals none. Eligible
is the share with equal cached heads in A or skipped AddItem lookups
in B. Cold adds each needed one lookup. First and lag figures are ms.

|Stage|Offered/s|N|Ticks|VUs|K|Lkp|Create %|Eligible %|First|Lag95|Lag99|Max lag|Effective/s|
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
|L0A|400|4000|4011|64|448|4448|11.20|88.80|0.00|1.00|1.50|9.50|398.94|
|L1A|400|8000|8010|64|832|8832|10.40|89.60|1.00|1.00|2.00|100.00|399.48|
|L2B|400|8000|8011|64|832|1664|10.40|89.60|1.00|1.50|2.00|6.00|399.48|
|L3B|400|8000|8011|64|832|1664|10.40|89.60|1.00|1.50|2.50|31.00|399.47|
|L4A|400|8000|8011|64|832|8832|10.40|89.60|1.00|1.50|2.50|21.00|399.49|
|H0A|400|4000|4011|64|448|4448|11.20|88.80|1.00|2.00|3.00|8.50|398.92|
|H1A|600|12000|12016|96|1248|13248|10.40|89.60|1.00|1.00|3.00|16.67|599.24|
|H2B|600|12000|12015|96|1248|2496|10.40|89.60|2.00|1.67|3.33|21.00|599.22|
|H3B|600|12000|12016|96|1248|2496|10.40|89.60|2.00|1.33|3.67|15.67|599.22|
|H4A|600|12000|12016|96|1248|13248|10.40|89.60|2.00|0.00|1.00|9.67|599.30|

HTTP duration in ms from the original k6 per-operation thresholds.

|Stage|Create95|Create99|Add95|Add99|Cart95|Cart99|Totals95|Totals99|
|---|---:|---:|---:|---:|---:|---:|---:|---:|
|L0A|19.42|31.99|8.64|18.86|2.23|4.52|1.77|3.42|
|L1A|10.30|15.78|9.76|19.23|2.63|6.11|2.02|4.09|
|L2B|8.01|15.65|5.87|11.93|2.02|4.46|1.59|3.36|
|L3B|9.91|39.47|5.45|11.89|1.80|3.94|1.46|3.06|
|L4A|25.46|34.16|14.55|28.35|4.52|9.24|3.35|6.23|
|H0A|31.24|37.67|17.88|34.37|4.88|12.42|3.66|8.73|
|H1A|23.08|31.36|18.17|29.52|6.26|11.37|4.76|8.53|
|H2B|24.56|36.86|15.62|25.93|6.86|11.38|4.74|8.45|
|H3B|43.65|67.55|22.18|37.95|9.24|17.93|6.44|12.42|
|H4A|38.64|54.30|26.57|47.82|8.94|17.10|6.94|13.29|

Mean ms per operation. In is elapsed App handler time from the API
probe. Out is k6 mean HTTP duration less that handler mean, including
transport and scheduling outside the handler but excluding k6 blocked
time. No tail subtraction. CPU some, IO full and memory full are
VM PSI percentages over each stage including setup and drain. Quota
is the highest throttled-period percentage among measured containers.

|Stage|Create in|Out|Add in|Out|Cart in|Out|Totals in|Out|CPU %|IO %|Mem %|Quota %|
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
|L0A|5.57|0.31|3.64|0.15|0.78|0.11|0.59|0.12|6.17|3.32|0.27|0.00|
|L1A|3.53|0.18|3.45|0.16|0.86|0.12|0.65|0.12|6.82|2.88|0.31|0.00|
|L2B|2.97|0.17|2.21|0.13|0.71|0.10|0.56|0.10|5.45|2.00|0.29|0.00|
|L3B|3.81|0.21|2.22|0.12|0.68|0.10|0.54|0.10|5.10|1.96|0.22|0.00|
|L4A|7.17|0.40|4.53|0.22|1.27|0.18|0.92|0.18|9.16|2.62|0.32|0.00|
|H0A|8.80|0.42|5.89|0.25|1.39|0.20|1.02|0.21|9.69|4.03|0.33|0.00|
|H1A|8.58|0.57|6.47|0.37|1.84|0.31|1.36|0.30|14.59|4.35|0.30|0.00|
|H2B|8.80|0.62|5.00|0.38|1.92|0.33|1.38|0.31|14.15|3.14|0.24|0.96|
|H3B|13.01|0.84|6.83|0.63|2.69|0.53|1.91|0.46|17.01|3.31|0.35|0.00|
|H4A|12.46|1.02|8.99|0.54|2.74|0.45|2.00|0.43|17.37|3.28|0.26|0.00|

## Decision

**Keep combined lookup by default.** Neither query crossed the
predeclared repeated 5% p99 regression threshold at either matched
rate. The stronger criterion for pursuing the candidate failed.
GetCart p95 rose in both 600/s comparisons. The table shows B relative
to A in percent, based on the displayed k6 precision.

|Pair|Add95|Add99|Cart95|Cart99|Totals95|Totals99|
|---|---:|---:|---:|---:|---:|---:|
|L2 vs L1|−39.86|−37.96|−23.19|−27.00|−21.29|−17.85|
|L3 vs L4|−62.54|−58.06|−60.18|−57.36|−56.42|−50.88|
|H2 vs H1|−14.03|−12.16|+9.58|+0.09|−0.42|−0.94|
|H3 vs H4|−16.52|−20.64|+3.36|+4.85|−7.20|−6.55|

All eight measured stages had 10.40% creates per add. Both B pairs
saved 89.60% of AddItem lookups, taking command and query RPCs per
add from 4.208 to 3.312. At 600/s the AddItem App mean fell by
1.47 and 2.16 ms. Mean GetCart App time moved by +0.08 and −0.05
ms, with outside time up 0.02 and 0.08 ms. Similar offered traffic
therefore did not reproduce the large fixed-VU query p99 increases
here. H3 still had 0.83 ms higher GetCart p99. At 400/s, control
CPU pressure exceeded both B stages and L1 had an isolated 100 ms
start lag. Even unchanged CreateCart varied widely. This small
sample cannot prove that additional arrivals caused the earlier
regression, or rule out an effect near saturation. There is no valid
high-throughput comparison near the previous 128/256 VU regime.

Including the two successful warm-ups, the two clusters separately
drained 39,776 and 57,440 events to the same receipt and progress
counts. All 273,216 checks passed in those ten stages, all 88,000
adds matched SQL units, and every audited stage had zero SKU
mismatches. SQL used fsync and synchronous_commit throughout.
Asynchronous subscription still requires a drain. No pressure stop
fired. The offline suites passed 32 tests. No changes to the command,
query, gateway or default policy. Repository-wide checks involving
other services and dependency installation were outside this run.
