# Measuring the local cart cycle

## Predictions before measurement

Repeat the original 32, 128, 256, 32, pause, 32 sequence with one
subscriber and synchronous durability. Compare 128→256, first 32→return
and first 32→post-pause separately. Use the [previous accounting](APP_BUDGET.md)
and signed changes in ms per successful add. Reject any prediction of a
slowdown if the effective cycle does not increase. Treat changes under
5% as inconclusive for attribution.

1. The return penalty extends beyond CommitDecision. Predict that the
   whole gateway commit handler accounts for less than half the penalty.
   Reject if its increase reaches half. Split transaction time out of that
   handler to see whether its surrounding work grew.
2. Slower gateway reads explain most of the remaining return penalty.
   Reject if LookupDecision plus ReadHistory accounts for at most half
   of the positive difference left after CommitDecision. If nothing
   remains, this explanation is unnecessary.
3. At 256, generator blocking and time outside HTTP calls together
   account for less than half the increase from 128. Reject at half or
   more. Compare connection time within blocked time. Check whether a
   longer client wait coincides with longer App handlers.
4. If quota throttling is sustained on return, at least one of k6, App
   or gateway will have more than 10% of periods throttled and a higher
   fraction than at first 32. Reject if none does with complete samples.
   Missing counters leave this unresolved. Even a positive signal needs
   a controlled quota change to establish causality.
5. A short-lived backlog predicts recovery to within 5% of initial cycle
   after the 30 s pause and a verified drain. Reject if still slower than
   that. The fresh control tests persistence across cluster recreation.
6. Compare full instrumentation to the original phase-only build on fresh
   clusters in full, original, original, full order. Flag likely observer
   cost if the full build loses over 5% throughput or adds over 5% AddItem
   p95 at the same stage in both neighboring pairs. Otherwise report
   uncertainty. Two pairs cannot prove negligible overhead.
7. Only try a single tuning change if the targeted interval or quota
   signal recurs across both instrumented starts. Require both higher
   successful throughput and lower targeted time without worse AddItem
   p95 or p99 across repeated comparisons, with all checks and audits
   intact. Keep the control otherwise.

## Procedure and boundaries

Run one experiment at a time from experiments/foundationdbcart. The
[offline build prerequisites](LOCAL_COMMIT.md) apply. Use the local
Docker socket, cached Go modules and installed tools only. Each build
prints a new private directory below .local. Keep at least 12 GiB free.
Each run creates a fresh internal network with no host ports and removes
its own containers, network and volumes. No image pulls. The trial uses
three local FDB processes with double SSD, one gateway, one subscriber,
PostgreSQL 19 with synchronous commit and fsync, and one API. Check for
two lines reading "on" in each log. API and k6 restart at each stage.
All share the same VM and disk. Preserve the existing CPU and memory
limits, command IDs, 160 idle connections and unmodified binding.

Lightweight checks require Python 3.10+ and Node for a stubbed summary
test. They issue no requests.

```sh
python3 -B -m unittest app_windows_test app_budget_test
bash -n local-build.sh
python3 -B app_windows.py raw/future-history.log
python3 -B app_windows.py raw/future-fresh.log future-fresh
python3 -B app_windows.py raw/local-app.log local-app
```

For a new experiment, replace the two build paths below with the
directories printed by the respective builds. Keep builds and loads
separate. Do not run measurements concurrently.

```sh
set -euC
export MISE_OFFLINE=1 BUF_DISABLE_VERSION_CHECK=1
bash local-build.sh --windows
full=.local/windows-REPLACE_FULL
python3 -uB windows_run.py history "$full" >"$full/full1.log"
bash local-build.sh --control
base=.local/windows-REPLACE_CONTROL
for run in base1 base2; do
  python3 -uB windows_run.py history "$base" --control >"$full/$run.log"
done
python3 -uB windows_run.py history "$full" >"$full/full2.log"
for run in full1 base1 base2 full2; do
  python3 -B app_windows.py "$full/$run.log" >"$full/$run.jsonl"
done
```

For a standalone fresh control, use fresh instead of history and pass
future-fresh as the second analyzer argument. Use a new output path.
The 10 s warm-up is checked but excluded, then each stage runs for
30 seconds with the original five-second graceful stop. A 30 s pause
separates stages 4 and 5. The unchanged cart function serially waits
for CreateCart as needed, AddItem, GetCart and GetTotals. The two
queries check current stream state. Neither waits for SQL. Each audit
waits for SQL progress, checks cumulative event and receipt counts,
quantity and per-SKU totals. Progress can lag during load.

The full build reuses the [paired handler timer](_probe/spot.go) through
a private Go overlay. The [k6 wrapper](app_windows.js) imports the real
cart scenario and adds tagged trends and a summary line without per-call
logging. Only stage boundaries add Docker exec calls. The original
three-second samples remain. The analyzer subtracts each process's
initial cumulative handler counts and wall times from its final values. API
snapshots never cross restarts. The subscriber's Pull and Ack intervals
are background work and never enter the foreground sum. The SQL drain
is outside the load interval. Cgroup v2 cpu.stat snapshots include
startup or shutdown work, sampling commands and up to one poll interval
of idle time for persistent roles. k6 uses its own shell wrapper.
Missing CPU counters produce null. Throttled periods are a fraction of
observed quota periods, not a fraction of requests delayed.

The first full run showed an exceptional stall at 256 and on return.
While it was running, a manual VM pressure check during the return
showed 26.15% memory full and 8.50% I/O full (10 s rolling averages).
During the pause those values were 22.05% and 6.82% on a subsequent
check. Early in stage 5 they were 2.20% and 1.45%. These are isolated
observations. Starting with the first control, the runner also reads
Linux /proc/pressure totals via the first FDB container before API
startup and after API removal on **both** builds. Percentages divide
the microsecond differences by elapsed VM uptime in microseconds.
These intervals include setup and audit. They describe shared VM
stalls, including unrelated activity, and cannot be charged directly
to any request. This change adds two out-of-load exec calls and makes
the first pair imperfect. Host memory and CPU spot checks also ran
during the trials. No other containers were stopped.

The analyzer emits one JSON object per measured stage, then signed
differences and percent shares. A negative share offsets the movement.
The raw HTTP pairs are [count, mean ms]. The tails are [p95, p99] in ms
for each public operation. HTTP and AddItem rates use scheduled seconds
and include completions during graceful stop. These are achieved rates,
not offered open-loop demand. The transaction_ms fields report means
per command. Read is inside callback, callback plus residual is total
up to microsecond truncation, and stamp follows total. Handler times
include nested calls. Only
the following parts sum to the effective cycle, in ms per successful
AddItem. Each interval is charged by elapsed sum divided by successes.

|Part|Interval|
|---|---|
|transaction|CommitDecision Transact for creates and adds, including callbacks and retries|
|commit_other|Gateway CommitDecision handler minus transaction, including stamp retrieval|
|lookup, history|Gateway LookupDecision and ReadHistory handler times|
|app_other|All App handlers minus all three foreground gateway handlers|
|http_other|k6 HTTP duration minus all App handlers|
|blocked|k6 time before sending, including connection establishment|
|iteration_other|k6 iteration minus HTTP duration and blocked|
|window|Scheduled VU time minus timed iteration time|

HTTP duration already includes sending, waiting and receiving. Connecting
and TLS are diagnostics within blocked. Client waiting spans both server
layers. Never add HTTP phase totals, CPU time, lag or handler means to
the partition. App and HTTP remainders mix encoding, scheduling, queues
and transport. Iteration remainder includes JS, parsing and checks.
Timer boundaries can overlap response delivery. Graceful completions can
make window negative. No pure wire time, FDB server phase, per-request
correlation or gateway-client connection breakdown is identifiable.
Legacy logs retain only callback, transaction residual and other, plus
their original percentiles. Partially instrumented stages fail checks.

## Measured results

**Keep the current settings.** The return slowdown appeared once in four
starts. In that run multiple layers stalled together, with unusually high
shared VM memory pressure. Neither a slow SQL drain on the request path
nor CPU quota throttling explains the pattern. Two instrumented starts
gave opposite results on return, so no repeatable bottleneck justified a
single-variable tuning run. Do not transfer these absolute times to
independent hosts.

The four starts used the same local eight-vCPU VM with about 7.75 GiB
of RAM, existing unrelated services, and a shared disk. Three FDB 7.4.8
processes each had two CPUs, 1 GiB container memory, 960 MiB server limit
and 128 MiB cache. Gateway, API and subscriber each had two CPUs and
512 MiB. k6 had two CPUs and PostgreSQL one. Code was based on c6daa01.
The control build ran between the first instrumented run and the first
control. No build overlapped load. Each start recreated the database.
The additional short fresh-only schedule was unnecessary for comparing
initial 32 VU stages across these four starts.

Raw logs in order are full1 (`raw/windows-full1.log`),
base1 (`raw/windows-base1.log`), base2 (`raw/windows-base2.log`) and
full2 (`raw/windows-full2.log`). Host disk-space lines were omitted.
Reproduce the summaries with the following command.

```sh
for file in raw/windows-*.log; do python3 -B app_windows.py "$file"; done
```

### Successes, rates and latency

Stages 1–5 are 32, 128, 256, 32 return and 32 after pause. N counts
successful AddItem calls. C, AddItem HTTP p95 and p99 are in ms.
Memory and I/O show VM-wide full pressure percentages. A dash denotes
an unavailable stage measurement.

|Run/stage|N|Adds/s|HTTP/s|C|p95|p99|Memory|I/O|
|---|---:|---:|---:|---:|---:|---:|---:|---:|
|full1/1|57860|1928.70|5979.50|16.59|20.87|37.03|—|—|
|full1/2|69682|2322.70|7202.80|55.11|51.40|73.68|—|—|
|full1/3|10769|359.00|1119.40|713.16|1167.66|5542.85|—|—|
|full1/4|7505|250.20|776.10|127.91|147.47|223.35|—|—|
|full1/5|42069|1402.30|4347.60|22.82|29.76|60.18|—|—|
|base1/1|39112|1303.70|4042.00|24.54|29.89|45.22|0.71|4.08|
|base1/2|48339|1611.30|4996.90|79.44|76.47|109.69|0.89|2.76|
|base1/3|50172|1672.40|5188.20|153.07|144.89|184.47|0.62|2.63|
|base1/4|37868|1262.30|3913.50|25.35|28.51|46.00|0.51|3.85|
|base1/5|51802|1726.70|5353.40|18.53|22.94|37.78|0.45|3.52|
|base2/1|34676|1155.90|3583.70|27.68|29.87|49.01|0.63|4.11|
|base2/2|50407|1680.20|5211.00|76.18|72.55|99.43|0.57|2.98|
|base2/3|43664|1455.50|4515.70|175.89|167.73|249.45|0.63|3.03|
|base2/4|40548|1351.60|4190.50|23.68|27.90|43.19|0.60|3.67|
|base2/5|46653|1555.10|4821.30|20.58|25.06|48.05|0.61|3.48|
|full2/1|36522|1217.40|3774.50|26.29|28.66|44.88|1.11|4.17|
|full2/2|47953|1598.40|4957.30|80.08|81.42|121.55|0.96|3.55|
|full2/3|52669|1755.60|5446.30|145.82|127.17|167.89|0.63|3.12|
|full2/4|39329|1311.00|4064.50|24.41|27.25|42.49|0.61|3.45|
|full2/5|50794|1693.10|5249.20|18.90|23.15|42.38|0.51|3.62|

All 24 stages including warm-ups passed 2,840,804 checks with 916,051
successful adds and 1,008,702 receipts including creates. Each audit
matched SQL receipts, received progress and gateway events. SQL item
counts and units matched successful adds with zero mismatched SKUs.
The split cumulative snapshots yielded exactly the expected foreground
RPC counts. The table includes warm-ups. Retries are cumulative gateway
counters. Sampled gaps subtract an earlier SQL progress read from a
later gateway count and can include events arriving between reads.
The feed can lag even though every audit eventually matched.

|Run|Adds|Receipts|Passed checks|Retries|Max sampled gap|
|---|---:|---:|---:|---:|---:|
|full1|209062|230304|648428|10|439|
|base1|241437|265812|748686|0|365|
|base2|227053|249995|704101|0|444|
|full2|238499|262591|739589|0|448|

### Foreground means

First four columns after stage are k6 HTTP ms **per call**.
Waiting and connecting are ms **per successful add** over all calls,
including CreateCart. Values printed as 0.00 may be smaller than
0.005 ms. No TLS was used.

|Run/stage|Create|Add|Cart|Totals|Wait/add|Connect/add|
|---|---:|---:|---:|---:|---:|---:|
|full1/1|9.90|9.46|3.42|2.54|16.32|0.00|
|full1/2|30.08|28.79|13.15|9.96|54.80|0.00|
|full1/3|525.56|344.74|185.34|135.14|724.18|0.10|
|full1/4|78.37|71.91|26.95|20.96|127.44|0.02|
|full1/5|12.78|12.55|4.95|3.80|22.46|0.00|
|full2/1|14.74|14.60|5.61|4.31|25.85|0.00|
|full2/2|45.26|41.38|18.92|14.86|79.50|0.01|
|full2/3|73.49|73.72|35.74|28.40|145.05|0.03|
|full2/4|13.92|13.26|5.37|4.11|24.00|0.00|
|full2/5|10.48|10.40|4.07|3.17|18.60|0.00|

Handler means are ms per call. Create count is K. Add, Cart and Totals
each ran N times, Lookup and Commit each N + K, History 2N times.
FDB read wait and residual are nested per-command means. The latter
includes commit waiting and any scheduling or retries outside callbacks.
Quota is the maximum percent of periods throttled across the eight
observed containers. In full1 at 256, API was 0.99%, one FDB process
0.56% and SQL 1.01%. k6 and storage gateway showed zero throughout.

|Run/stage|K|Create|Add|Cart|Totals|Lookup|Commit|History|FDB reads|Residual|Quota %|
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
|full1/1|5804|9.30|8.89|2.86|2.00|1.72|6.23|1.95|1.59|4.60|0|
|full1/2|7037|27.31|26.09|10.51|7.49|6.34|16.05|7.06|5.85|10.14|0.33|
|full1/3|1275|486.32|314.98|147.21|104.46|106.56|184.45|102.43|69.98|113.78|1.01|
|full1/4|768|68.32|67.01|22.17|16.23|12.38|45.86|14.90|11.33|34.27|0.33|
|full1/5|4221|11.93|11.74|4.14|3.02|2.56|7.77|2.87|2.32|5.40|0|
|full2/1|3668|13.75|13.67|4.71|3.43|2.89|9.15|3.26|2.64|6.44|0|
|full2/2|4859|41.07|37.03|14.89|10.90|9.47|22.56|10.21|8.79|13.67|0|
|full2/3|5381|65.47|64.60|27.48|20.51|17.28|37.10|18.81|16.04|20.94|0.65|
|full2/4|3947|13.06|12.39|4.54|3.29|2.86|8.07|3.15|2.62|5.39|0|
|full2/5|5095|9.81|9.74|3.46|2.55|2.18|6.43|2.44|2.02|4.37|0|

### Exclusive cycle partition

Each row sums to C within rounding. Tx is Transact and Commit rest
completes the gateway commit handler. App, HTTP and iteration columns
are the respective remainders defined above.

|Run/stage|Tx|Commit rest|Lookup|History|App|HTTP|Blocked|Iteration|Window|
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
|full1/1|6.83|0.02|1.90|3.89|2.04|1.72|0.00|0.18|0.00|
|full1/2|17.63|0.04|6.98|14.13|8.05|8.10|0.02|0.23|-0.07|
|full1/3|205.76|0.52|119.17|204.86|93.90|103.22|0.67|6.54|-21.50|
|full1/4|50.36|0.19|13.64|29.80|18.41|15.44|0.09|0.18|-0.19|
|full1/5|8.51|0.04|2.82|5.73|2.99|2.48|0.01|0.24|0.00|
|full2/1|10.02|0.04|3.18|6.52|3.42|2.80|0.01|0.29|0.00|
|full2/2|24.77|0.08|10.43|20.41|11.29|12.76|0.04|0.34|-0.04|
|full2/3|40.78|0.10|19.05|37.61|21.74|26.09|0.20|0.38|-0.14|
|full2/4|8.84|0.04|3.14|6.31|3.20|2.61|0.01|0.26|0.00|
|full2/5|7.05|0.03|2.40|4.87|2.38|1.97|0.01|0.20|0.00|

### Testing the predictions

* **Return.** In full1 the cycle rose by 111.32 ms. The whole commit
  handler explains 39.3%. Lookup plus History grew by 37.65 ms,
  about 56% of the 67.63 ms left after commit. App and HTTP remainders
  grew by 16.37 and 13.72 ms. This supports the first two predictions
  for that run only. In full2 the cycle fell by 1.88 ms. Neither control
  reproduces a return penalty above 5%. Neither full run reached the
  predicted quota threshold. No attribution to a single FDB phase follows.
* **128→256.** Full1 and full2 cycles grew by 658.05 and 65.74 ms.
  Commit shares were 28.7% and 24.4%, Lookup plus History 46.0% and
  39.3%, and combined App and HTTP remainders 27.5% and 36.2%.
  Blocked plus iteration remainder explained just 1.1% and 0.3%.
  This supports prediction 3 but cannot rule out generator scheduling
  during HTTP. The full1 window adjustment was −21.50 ms/add at 256.
  Its iteration mean reached 734.66 ms while scheduled C was 713.16.
  All operations still passed. Ten retries alone cannot localize the
  stall. Memory pressure coincided with the exceptional return, but no
  complete pressure series exists for full1 and pressure may itself
  reflect load.
* **Pause.** Full1 remained 37.5% slower in cycle time than its initial
  32 stage, despite draining. Reject recovery there. All other starts
  finished faster than their initial stage. The pause and changing VM
  conditions were not independently randomized.
* **Probe cost.** Percent changes below use full relative to base in
  each adjacent pair. No stage exceeded the adverse 5% threshold for
  either throughput or p95 in both pairs. At 256 the throughput effect
  changed from −78.5% to +20.6%. The comparison is too noisy to claim
  negligible overhead. The first stall remains in the results.

|Pair|Stage|Adds/s %|Add p95 %|Add p99 %|
|---|---:|---:|---:|---:|
|1|1|47.93|-30.18|-18.11|
|1|2|44.15|-32.78|-32.83|
|1|3|-78.54|705.89|2904.74|
|1|4|-80.18|417.26|385.54|
|1|5|-18.79|29.73|59.29|
|2|1|5.32|-4.05|-8.43|
|2|2|-4.87|12.23|22.25|
|2|3|20.62|-24.18|-32.70|
|2|4|-3.01|-2.33|-1.62|
|2|5|8.88|-7.62|-11.80|

The client connection interval was at most about 0.10 ms/add.
Increasing idle connections cannot be justified by this k6 measurement,
which does not cover the App's own HTTP client. Read RPC time recurred
at high load but each query needs the current head. Skipping a read,
parallelizing the workload, relaxing durability or dropping command
IDs would change the comparison. No quota change targets the observed
stall. A useful next control is to repeat on a dedicated VM with
pressure recording from the start, keeping the same quotas and
application behavior.
