# Which cart reads need an event range?

## Decision rules before measurement

The [previous windows](APP_WINDOWS.md) put LookupDecision plus
ReadHistory at 39–46% of the 128 to 256 cycle increase, without
identifying the callers that need a range. This trial keeps the same
cart.js serial workload and one API. [remoteFold](../../cluster_client.go)
reuses immutable events in a [64 MiB cache](../../statecache.go), folds
the [lookup page](command.patch) on a matching miss, and caches newly
read history. A fresh command does not seed the just-written event.
Replay folds at its recorded version. Both queries ask for latest state.

[Previous profiling](TUNING.md) retained ReadTransact and overlapping
outcome and head futures. Trusting cached heads or skipping lookup
would weaken consistency. [Caching the acknowledged tail](SCALING.md)
reduced range reads but lost 2.4% and 2.0% throughput at 128 and 256
in a different layout. Do not repeat it or prefetch every range.

1. Predict that AddItem lookup usually has after equal to head except
   on the first add after CreateCart. Expect at least 85% equality for
   AddItem, at least 99% for CreateCart and GetTotals, and below 1%
   for GetCart. Reject each prediction if its bound fails. Label the
   original public operation at the API, never infer it from a row count.
2. Only consider overlapping the first range for latest GetCart with
   a positive after version if at least 95% of eligible pages need a
   range and its exposed wait accounts for at least 3% of scheduled
   time per add at both 128 and 256 VUs. Otherwise stop unless another
   measured interval provides an actionable target. Never speculate on
   lookup, GetTotals, pinned replay or continuation pages.
3. If eligible, compare serial (A) and overlap (B) in A B B A order
   with a fresh three-process database per arm and identical probes.
   Warm at 32 VUs for 10 seconds, then measure 128 and 256 for 30
   seconds each. Require at least 10% lower GetCart head-plus-range
   phase time and 3% higher successful adds/s, without higher AddItem
   or GetCart p95 or p99, at both loads in both adjacent pairs. Reject
   on any failed check, changed call pattern or failed SQL audit.
   Keep the default unchanged without repeatable evidence.
4. Watch shared VM pressure, quotas and free disk. Stop the trial if
   full memory pressure reaches 10% over 10 seconds, available memory
   falls below 512 MiB or host free disk falls below 12 GiB. Report
   incomplete comparisons. No concurrent experiment or pressure injection.

## Reproduction

Use the local Docker socket, installed Go and Buf tools, cached modules,
Python 3.10+ and existing images from [App windows](APP_WINDOWS.md).
No image pulls or external services. From experiments/foundationdbcart,
substitute the new build directory printed by the build.

```sh
set -euC
export MISE_OFFLINE=1 BUF_DISABLE_VERSION_CHECK=1
bash local-build.sh --reads
out=.local/windows-REPLACE
python3 -uB read_run.py test "$out"
python3 -uB read_run.py A "$out" >"$out/A1.log"
python3 -B read_pages.py "$out/A1.log"
```

Check the qualifying result before continuing. Stop on pressure or an
audit failure. Each invocation creates a private internal network, starts
three fresh FDB 7.4.8 processes in double SSD mode and removes its own
containers, network and volumes. The existing sampler now checks VM
memory and host disk before each load and roughly every three seconds
during it. A sample can miss a transient spike. Each FDB process has
two CPUs, 1 GiB memory and a 128 MiB cache. All containers share one
VM and disk with unrelated services. Hold the same quotas throughout.

```sh
python3 -uB read_run.py B "$out" >"$out/B1.log"
python3 -uB read_run.py B "$out" >"$out/B2.log"
python3 -uB read_run.py A "$out" >"$out/A2.log"
python3 -B read_pages.py "$out/A1.log" "$out/B1.log" "$out/B2.log" "$out/A2.log"
```

## Timing and safeguards

The [private overlay](read_pages.py) adds the [probe](_probe/reads.go)
only to this build. The App labels the originating public operation on
internal HTTP requests. The gateway counts head equality, needed and
issued ranges and returned rows by caller. This is a workload-specific
experiment. No production routing decision depends on a label. Both
arms carry identical instrumentation. The only switch is READ_OVERLAP
on the gateway. The existing client cache, public protocol, command
decisions, outcome and fingerprint checks, atomic writes, synchronous
SQL durability, subscriber and cart order remain unchanged.

In A, historyPage waits for the head, validates through and after,
and requests a range only on a gap. In B, eligible GetCart pages issue
GetRange before waiting for the head. In the cached Go binding
3ce230b69616, getRange calls doGetRange immediately. GetSliceOrPanic
later consumes the result. The head and range use one ReadTransaction
and one read version. There is no second goroutine or second transaction.
The speculative range is bounded by the stream keys for after+1
inclusive and after+257 exclusive, with a 256-record limit and overflow
guard. The head still determines ThroughVersion. Invalid requests retain
the same errors, empty pages discard speculation, and keys past the
head cannot enter the returned page. A retry starts with fresh futures.
An arbitrary GetCart without a preceding write can waste a range even
if every cart in this workload needs one.

[Tests](_probe/reads_test.go) compare the full responses of A and B
including positions, exercise empty, invalid, pinned, 256 and 257
record cases, append between pages and commit another write between
reading the head and fetching a range on the same read version.
The existing decision and combined tests cover competing writers, a
lost reply, pinned replay, changed payload rejection and ack progress.
The test cluster ran ten passing Go tests. The two standalone sweep
and fault modes were skipped as designed.

Times are elapsed ms. Outcome and head are exposed waits on futures.
Lookup submits both before waiting for outcome, so head shows only its
remaining wait. Fetch is conditional on a range being consumed. In A
it includes issuing the request. In B it includes consuming and bounding
the pending result. The combined page interval starts before any early
submission and ends after range consumption or head equality, before
record decoding. This includes submission and probe bookkeeping.
Never add these nested times to gateway, App or k6 durations. All include
scheduling. They do not isolate FDB server or wire latency. CPU figures
use cgroup quota periods and memory pressure uses VM-wide Linux PSI.

## Local results

**Keep serial historyPage.** The second pair shortened the targeted
page interval by 24–32% yet produced no throughput improvement. The
first pair went in the opposite direction. The only candidate is in
the opt-in private build. No production source, default read policy or
public API changed.

Runs from e2f2d9d plus this experiment were A1 (`raw/pages-A1.log`),
B1 (`raw/pages-B1.log`), B2 (`raw/pages-B2.log`), A2 (`raw/pages-A2.log`).
The logs omit host free-space lines. Recalculate from this directory
without Docker or a new load.

```sh
python3 -B -m unittest read_pages_test app_windows_test app_budget_test
python3 -B read_pages.py raw/pages-A1.log raw/pages-B1.log raw/pages-B2.log raw/pages-A2.log
```

### Where read time grew

In A1 and A2 the 128→256 increase in LookupDecision plus ReadHistory
was **25.98 and 25.66 ms per add**, respectively, accounting for 36.9%
and 36.0% of total cycle growth. The table divides the gateway read
increase only. Multiply each conditional mean by its count, divide by
successful adds, then difference the two stages. The remainder includes
RPC handling, key construction, decoding and rounding. Outcome waits
can overlap head work. The separate lookup head entry only counts time
still exposed after the outcome check.

|Contribution|A1 ms/add|A1 %|A2 ms/add|A2 %|
|---|---:|---:|---:|---:|
|GetCart and GetTotals head waits|12.89|49.6|13.25|51.6|
|Create and Add outcome waits|8.05|31.0|8.31|32.4|
|Remaining lookup head waits|0.69|2.7|0.38|1.5|
|GetCart range|3.91|15.1|3.33|13.0|
|AddItem lookup range|0.38|1.5|0.37|1.4|
|Other|0.05|0.2|0.02|0.1|

The largest repeated increment came from the two head checks. Removing
either would weaken latest visibility. A1's GetCart range alone took
5.31% and 5.46% of cycles, passing the predeclared gate. A2 yielded
4.95% and 4.81%. The full conditional wait is an optimistic savings
ceiling at fixed remaining cost. Earlier submission can also change
head wait, FDB scheduling and other operations.

### Page classification

Across the eight measured stages there were 440,913 successful adds
and 44,839 creates. Each row below has N calls each to AddItem,
GetCart and GetTotals and K calls to CreateCart. The measured counts
were exact in every stage.

* CreateCart had K equal heads and no ranges. AddItem had N − K equal
  heads and K ranges, each returning one record. This matches the first
  add after create needing the creation event.
* GetCart had zero equal heads, N eligible calls and N one-record
  ranges. GetTotals had N equal heads and zero ranges. All 187,846
  early submissions in B were consumed. No lookup or GetTotals
  speculated. These results support all four frequency predictions.
* Overall 881,826 of 1,367,578 pages (64.5%) needed no range. Blanket
  speculation would waste work. The measured hit rate is specific to
  one API, exclusive carts and these ordered calls.

Times are means in ms. C and A denote CreateCart and AddItem lookup,
O the outcome wait, H the remaining head wait, R the conditional
range wait. Cart page includes early submission when applicable.
GetTotals required only its head. Equal counts and percentages in the
table are for AddItem. A1 and A2 read outcomes and heads in parallel
just as B1 and B2 do.

|Arm/VUs|N|K|Add equal|Equal %|C O|C H|A O|A H|A R|Cart H|Cart R|Cart page|Totals H|
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
|A1/128|83083|8368|74715|89.93|4.98|0.05|5.01|0.04|2.48|4.74|2.45|7.19|4.77|
|A1/256|65856|6705|59151|89.82|12.86|0.94|12.26|0.64|6.22|11.16|6.37|17.53|11.23|
|B1/128|37039|3750|33289|89.88|11.47|0.02|12.27|0.02|4.79|12.21|0.26|12.48|11.65|
|B1/256|46914|4854|42060|89.65|19.22|0.09|19.90|0.11|7.93|19.31|0.61|19.93|18.72|
|B2/128|51262|5185|46077|89.89|8.20|0.02|7.88|0.02|3.75|7.71|0.34|8.06|7.61|
|B2/256|52631|5380|47251|89.78|15.13|0.24|15.83|0.30|7.42|15.45|0.99|16.47|14.47|
|A2/128|51473|5215|46258|89.87|8.50|0.01|8.44|0.01|3.84|8.19|3.69|11.88|8.04|
|A2/256|52655|5382|47273|89.78|15.88|0.34|15.99|0.36|7.43|14.77|7.02|21.79|14.72|

### End-to-end measurements

C is scheduled VU ms divided by successful adds. The two p95/p99 pairs
are k6 HTTP ms. History and Commit are mean gateway handler ms per
call. Each stage had N + K calls each to LookupDecision and
CommitDecision and 2N to ReadHistory. The gateway and page intervals
are nested. CPU and memory are VM-wide PSI percentages (some CPU,
full memory). Quota is the largest cgroup throttled-period percentage
over the generator, API, gateway, three FDB processes, subscriber and
PostgreSQL. No resource stop fired. No FDB process or generator
reported a throttled period. The VM figures include setup, audit and
other services and cannot establish the cause of per-request stalls.

|Arm/VUs|Adds/s|C|Add p95|Add p99|Cart p95|Cart p99|History|Commit|CPU %|Memory %|Quota %|
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
|A1/128|2769.43|46.22|44.71|62.17|21.40|31.37|6.01|13.75|27.07|0.38|0|
|A1/256|2195.20|116.62|115.72|159.88|59.64|93.40|14.43|30.03|28.78|0.70|0.32|
|B1/128|1234.63|103.67|105.20|180.13|47.69|84.34|12.14|28.15|32.37|1.16|0|
|B1/256|1563.80|163.70|154.49|202.80|72.90|108.06|19.39|42.68|31.38|0.96|0.33|
|B2/128|1708.73|74.91|80.31|116.10|32.39|51.25|7.89|21.66|29.10|0.85|0|
|B2/256|1754.37|145.92|138.17|187.30|63.82|96.92|15.53|40.44|29.65|0.67|0.64|
|A2/128|1715.77|74.60|70.16|119.07|37.76|65.77|10.01|19.67|28.40|0.92|0|
|A2/256|1755.17|145.86|135.77|194.77|72.33|107.34|18.31|38.04|28.96|0.59|0.65|

B relative to A in percent, paired by adjacent fresh starts. Page
refers to the combined GetCart phase. Positive latency changes are worse.

|Pair/VUs|Adds/s|Page|Add p95|Add p99|Cart p95|Cart p99|Pass|
|---|---:|---:|---:|---:|---:|---:|---:|
|1/128|-55.42|73.57|135.29|189.74|122.85|168.86|False|
|1/256|-28.76|13.66|33.50|26.85|22.23|15.70|False|
|2/128|-0.41|-32.17|14.47|-2.49|-14.22|-22.08|False|
|2/256|-0.05|-24.41|1.77|-3.84|-11.77|-9.71|False|

At 256 in pair 2, GetCart fetch fell from 7.02 to 0.99 ms and the
combined page fell from 21.79 to 16.47 ms. Both query RPCs together
saved 5.56 ms per add, while transaction time rose 2.61 ms and time
inside k6 HTTP but outside App handlers rose 1.53 ms. The net cycle
grew 0.07 ms before rounding. In pair 1 even GetTotals, untouched by
the policy, had a much higher head wait in B. The two baselines
themselves differed by more than 1,000 adds/s at 128. Two ordered
pairs on a shared VM cannot separate time effects, placement or
resource competition from the effect of speculation. No stable
benefit met the threshold.

### Durability and checks

All 12 stages including warm-ups passed 1,544,530 checks. All drains
matched cumulative gateway events, SQL receipt counts and progress.
Total units equaled 497,973 successful adds and every per-SKU audit had
zero mismatches. Both PostgreSQL durability settings were on. The
single subscriber remained asynchronous. Counts below include warm-ups.

|Arm|Adds|Receipts|Passed checks|Gateway retries|
|---|---:|---:|---:|---:|
|A1|170292|187514|528098|0|
|B1|93632|103224|290488|0|
|B2|117310|129230|363850|0|
|A2|116739|128616|362094|0|
