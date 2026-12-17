# Optimistic AddItem in the local cart trial

## Design and gates fixed before implementation

Base 5150427. [Read pages](READ_PAGES.md) attributed 31–32% of read
growth to exposed outcome waits including creates. GetTotals always
found a current prefix in the serial workload. Neither fact licenses a
latest read from cache. Unlike [tail insertion](SCALING.md) or range
overlap, try removing a transaction. Leave both queries, CreateCart,
the cache contents and the gateway unchanged.

Only the private build can opt in the exact command instance bound to
cart.add. That function always emits one ItemAdded from the request.
Apply is local, deterministic and folds into a fresh cart. The generated
response uses version and token. On attempt zero with a fingerprint,
no loader or expected version and a complete nonempty immutable cached
prefix, fold that prefix and run the same decision. On uncertainty use
ordinary lookup. Send the usual CommitDecision with that prefix length.
The gateway must resolve existing outcomes and fingerprints before
comparing the head in its synchronous transaction. Replay must fold at
the recorded version. A stale proposal costs a commit and backoff.
Unavailable responses and conflicts consume the existing retry budget
and resume with lookup. Respect cancellation. Never enable for another
binding, a side effect or an unknown command.

Require real FDB tests of cold and stale caches, competing Apps, replay
and changed payload, lost response, latest state, restart and token.
First measure a control and a pilot. Proceed if at least 85% of adds
save a lookup, no extra commit or history RPC occurs on exclusive carts
and the control AddItem outcome wait weighted by eligible fraction
exceeds 3% of scheduled cycle cost. Report this fixed-cost ceiling.
Use the original serial cart.js with IDs, one API, one subscriber and
synchronous SQL. Require all checks and cumulative receipt, unit,
progress and SKU audits. Keep the same three-process double SSD cluster
and alternate A B B A at each of 32, 128 and 256 VUs, fresh API and
distinct generator per stage. Measure 20 seconds per stage after pilot.
Require at least 3% more successful adds/s at both high loads in both
adjacent pairs, no higher AddItem or query p95/p99 and no more than 3%
throughput loss at 32. Otherwise reject. Keep defaults unchanged.
Use the read-pages resource stops (12 GiB disk, 512 MiB available VM
memory, full memory PSI avg10 below 10%). No external dependencies.

## Reproduce offline

Use the repository root's installed Go 1.27.5 and Buf 1.76.0, cached
modules including FDB bindings 3ce230b69616, patch, Python 3.10+ and
a local Docker Desktop Unix socket. Run from experiments/foundationdbcart.
Check that urdr-fdb748, postgres:19.0 and grafana/k6:2.4.0 already exist.
The build uses no Docker network. Runtime uses a private internal
network without published ports. All runs disable image pulls.
Use a fresh output directory printed by the first command.

```sh
set -euC
export MISE_OFFLINE=1 BUF_DISABLE_VERSION_CHECK=1
bash local-build.sh --optimistic
out=.local/windows-REPLACE
python3 -uB read_run.py test "$out"
python3 -uB optimistic.py "$out" >"$out/trial.log"
python3 -B optimistic_report.py "$out/trial.log"
```

For the saved series only, run these without Docker.

```sh
python3 -B -m unittest optimistic_test read_pages_test app_windows_test app_budget_test
python3 -B optimistic_report.py raw/optimistic.log
```

[Build overlay](optimistic.py) applies [the patch](optimistic.patch)
after the combined lookup and read probes. Only B sets OPTIMISTIC_ADD=1
on the API. The local context carries a pointer to the specific AddItem
binding. It cannot be set by a wire header. The command type, stream,
fingerprint presence, options, snapshot-free prefix, successful fold
and one item_added event are checked. The prefix came from remoteFold,
which validates stream and contiguous record versions before caching.
Eviction after selection leaves the immutable prefix usable. A later
writer makes the expected version stale. Both paths use the same
request encoding, commit, retry and remoteResult code. A replay may
run the pure local calculation unnecessarily. Its speculative state
is discarded and the result reconstructed at the outcome version.
A fingerprint mismatch is terminal as in ordinary lookup.

The [tests](_probe/optimistic_test.go) use two independent Apps over
HTTP against real FDB. With the unmodified client the second add made
two cumulative lookups instead of one. The candidate required one.
The stale add cost two commits and one lookup, one more commit than
the ordinary successful path, plus the existing 30 ms retry delay.
The lost-reply case made one commit, one lookup and one pinned history
read. The restart case creates a new App against the same database.
Two simultaneous requests for one ID return the same token. Two
distinct writers advance the head twice. A changed payload fails even
when the cached version is stale. The gateway tests separately check
feed identity and acknowledgement. The load uses an asynchronous SQL
subscriber with fsync and synchronous_commit on. A command reply
does not imply that SQL has caught up.

## Measurements

One shared Docker Desktop VM, three FDB 7.4.8 processes with two CPUs,
1 GiB memory and 128 MiB cache each. The API, gateway and subscriber
each have two CPUs and 512 MiB, PostgreSQL one CPU and 768 MiB, k6 two
CPUs. Each stage runs the original CreateCart, ten serial AddItem →
GetCart → GetTotals cycles per complete cart. A stage can end partway
through a cart. Distinct generator prefixes avoid reuse. No query
skips its latest check and no early range option is enabled.
The same FDB, SQL, gateway and subscriber stay up throughout, so
database growth, compaction and shared VM activity can affect later
stages. Each API starts cold. Within-load reversal mitigates linear
time drift but cannot isolate arbitrary changes.

Raw series (`raw/optimistic.log`). The 10 s 128 VU pilot saved
28,648 of 31,889 AddItem lookups (89.84%). It met the gate with an
estimated 9.06% cycle saving from outcome waits alone, using the
control mean times candidate hit fraction divided by the control
scheduled cycle. This assumes similar waits on eligible and cold
adds. Future waits overlap head work. It is neither a measured speedup
nor a ceiling on changes to unrelated scheduling or queueing.

N is successful adds, K creates and L observed LookupDecision calls.
Every row had N + K CommitDecision calls and 2N ReadHistory calls.
RPC is their sum with L divided by N, excluding delivery and probes.
These are gateway handler counts, independent of FDB internal network
traffic. Each control has N − K equal AddItem heads. Every B has K
cold AddItem lookups, all fetching a range, and K create lookups.
Saved lookups are N − K. There were no excess commits or history RPCs.
GetCart always fetched a range and GetTotals always checked an equal
head. The three HTTP p95/p99 pairs are in ms. Wait is the estimated
control percentage of scheduled time in removable outcome waits
using its own equal-head fraction (zero remaining eligible lookups
for B). CPU is VM some PSI, IO and memory are full PSI, quota is
maximum throttled cgroup period percentage. These include adjacent
setup and drain work. Resource sampling cannot exclude transient
pressure between checks.

|Stage|VUs|N|K|L|Adds/s|Add95|Add99|Cart95|Cart99|Totals95|Totals99|RPC|Wait %|CPU %|IO %|Mem %|Quota %|
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
|0A|128|30038|3071|33109|3003.80|40.65|57.79|19.44|27.79|15.38|23.40|4.20|9.05|22.62|3.33|0.42|0.00|
|1B|128|31889|3241|6482|3188.90|34.03|57.04|21.75|31.15|17.64|26.37|3.30|0.00|22.14|3.37|0.30|0.00|
|2A|32|37542|3768|41310|1877.10|19.62|33.21|7.22|12.22|5.92|10.24|4.20|9.50|21.61|4.30|0.48|0.00|
|3B|32|33116|3324|6648|1655.80|21.33|36.27|10.32|17.09|8.15|14.70|3.30|0.00|22.86|3.51|0.60|0.49|
|4B|32|18005|1816|3632|900.25|38.31|62.87|19.92|37.71|17.09|28.63|3.30|0.00|28.23|3.74|1.24|0.45|
|5A|32|14489|1466|15955|724.45|53.11|85.37|22.76|43.58|17.31|37.12|4.20|10.04|26.91|3.64|0.76|0.97|
|6A|128|27970|2841|30811|1398.50|91.13|130.38|47.36|70.61|40.15|62.87|4.20|10.12|27.53|2.98|0.75|0.00|
|7B|128|35302|3590|7180|1765.10|76.48|114.67|44.26|79.90|37.23|69.47|3.31|0.00|28.25|2.87|1.62|0.98|
|8B|128|35325|3598|7196|1766.25|68.14|96.07|42.36|70.35|34.61|58.17|3.31|0.00|27.04|2.79|0.72|0.00|
|9A|128|33101|3349|36450|1655.05|70.99|98.29|35.60|49.90|30.04|44.76|4.20|10.15|26.93|2.66|0.68|0.00|
|10A|256|29744|3074|32818|1487.20|163.33|266.37|86.61|129.44|73.51|104.07|4.21|10.69|27.09|3.10|0.68|0.00|
|11B|256|30390|3108|6216|1519.50|139.54|190.30|97.23|138.56|83.81|125.90|3.31|0.00|30.02|3.60|1.68|0.00|
|12B|256|28046|2884|5768|1402.30|148.44|230.17|107.92|153.98|88.84|138.31|3.31|0.00|33.22|3.23|1.37|0.93|
|13A|256|31796|3327|35123|1589.80|139.58|243.91|74.29|112.16|60.70|100.61|4.21|10.39|29.51|3.27|0.71|0.00|

## Decision

**Reject enabling optimistic AddItem by default.** Excluding the pilot,
B saved 161,864 lookups in 180,184 adds (89.83%), with 18,320 cold
misses. The control estimate ranged from 9.50% to 10.69% of cycle
time. Despite that reduction, none of the four high-load pairs met
the predeclared joint throughput and tail requirements.

|VUs|B vs A, first pair|B vs A, reversed pair|Observed limits|
|---|---:|---:|---|
|32|−11.79%|+24.27%|First pair lost throughput and raised every tail|
|128|+26.21%|+6.72%|Both query p99s grew in both pairs|
|256|+2.17%|−11.79%|Both missed throughput and raised all four query tails|

At 128, both candidate stages achieved about 1,766 adds/s. AddItem
p99 improved in both comparisons, but GetCart p99 rose from 49.90 to
70.35 ms in the reversed pair. At 256, CPU and full memory pressure
were higher in both B stages than adjacent controls. Peak quota
throttling across stages remained below 1% of periods. No resource
stop fired. The two 32 VU controls alone fell from 1,877 to 724 adds/s.
This variation and the different stage ages limit causal attribution.
Exclusive carts favor this policy. A hot shared stream can repeatedly
waste a commit per command and consume an attempt, especially after
adding replicas with independent caches. Gateway, disk and database
remain shared. No routing, movement or recovery protocol changed.
An unavailable cell still needs the authoritative transaction or
recorded result before success. This trial establishes no multi-cell
capacity or failure isolation.

All 14 stages including the pilot passed 1,292,716 checks. The final
459,210 events matched receipts and progress, 416,753 adds matched
units and every drain had zero mismatched SKUs. Gateway counters ended
at zero conflicts and retries for this workload. The contract run
passed 12 Go tests, including cancellation, loader ordering, expected
version and a one-attempt stale command. The standalone fault and
sweep modes were skipped. The four offline Python suites passed 27
tests. The repository-wide mise check includes dependency installation
and other services outside the offline experiment and was omitted.
