# Three-owner ascent, 15 December 2026 UTC

All six rates ran once on a single database at 6eae227. The first
overload symptoms appeared at 896/s. **Placement failed the block
criterion** because data moved during the ascent. The indexed durable
audit passed. The driver completed in 365.35 s and the controller
returned failure after capture. Do not infer a fixed-placement capacity,
a two-to-three multiplier or an isolated storage ceiling.

See PRECOMMIT.md for the plan. One seed of 65,536 carts across 64 shards
preceded unique AddItem calls from k6 through the App, proxy and Gateway
to FDB double ssd-2, the PostgreSQL projection and ACKs. Each row
reports 40 s following a separate 10 s warm-up. On-time counts only
successes completed within the window. OK also includes later successes
for that cohort. Unsent combines busy and late slots. Drain is in seconds.

|Target/s|On-time|On-time/s|OK|p95 ms|p99 ms|Unsent|Errors|Peak ACK lag|Drain|Warm unsent/errors|
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
|512|20476|511.900|20480|15.843|24.984|0|0|372|1.045|0/0|
|640|25595|639.875|25600|17.625|25.812|0|0|489|0.639|0/0|
|768|30714|767.850|30720|20.406|28.968|0|0|472|0.847|0/0|
|896|35776|894.400|35838|128.589|251.062|2|0|12933|11.921|0/0|
|1024|40505|1012.625|40698|348.851|1104.882|191|71|27007|17.855|1/0|
|1280|43424|1085.600|43793|1713.125|2657.125|4955|2452|39639|24.838|26/83|

The first three rates passed the window criteria alone. At 896/s the
four ten-second mean lags grew from 1,289 to 11,217 and two slots went
unsent. At 1,024/s errors appeared and p99 exceeded 1 s. At 1,280/s
only 84.8% of offered slots succeeded in time. Each stage drained.
Including warm-ups, 256,000 offered = 5,175 unsent + 248,219 successful +
2,606 errors. All 313,755 confirmed writes including seed survived.
69 further writes persisted despite uncertain responses and 2,537
were absent. The end audit cannot assign those 69 to individual rates.
SQL had 313,824 receipts and 627,648 units. Committed and ACKed counts
both equalled 313,824 before and after the audit. Lost and invalid were zero.

## Placement and resources

One transaction and one storage process ran on each of three nodes.
Rank 1 also ran the writer, proxy, Gateway, subscriber, SQL and driver.
Rank 2 ran k6 and otelop. Each node ran a Collector. The last three
preflight samples had 16 partitions, a stable move counter and zero
queued or in-flight bytes. Seed and final head, history and outcome
samples covered all three owners in replica pairs. Read and mutation
counters increased on every owner at every rate. Partitions reached 57.
The table shows in-flight decimal MB at 10/30/49 s, CPU busy percent
by rank and CPU pressure (some) on rank 1 from Linux proc counters
observed inside Ubuntu 24.04 containers. Process CPU is in cores.

|Target/s|Moving MB|Busy 0/1/2 %|PSI 1 %|Gateway|k6|Traces / spans in window|
|---:|---|---|---:|---:|---:|---:|
|512|0/0/0|14.4/61.6/17.3|22.6|0.805|0.223|248 / 2584|
|640|0/0/6|15.2/72.3/19.6|35.1|0.905|0.255|303 / 3346|
|768|2/2/0|16.4/79.5/21.4|45.6|0.973|0.292|369 / 4244|
|896|2/2/0|15.6/82.3/21.3|54.2|0.981|0.301|387 / 4573|
|1024|0/0/2|15.6/86.4/22.7|61.2|1.067|0.340|399 / 4618|
|1280|2/0/8|16.6/92.8/24.1|70.6|1.242|0.406|451 / 4937|

Rank 1 CPU contention coincided with rising lag. Shared roles, moving
data and unsent slots prevent isolating the first limiting process.
All 18 FDB samples named workload as the limiting reason.
See intervals.jsonl for role CPU, RSS and coverage. Container-visible
processes, filesystem and network can differ from the underlying VM.

## Lifecycle and recovery

One automatic Spot submission at 03:57:43.557 UTC. Dry run selected
eu-west-3c at USD 0.0212 per node-hour. SkyPilot placed three c7i.xlarge
in eu-west-3b at USD 0.0288 each per hour with 50 GB medium disks.
Capture began around T+722 s. Targeted removal started at T+872 s.
The local reply timed out, the server recorded success and the group
was absent and TERMINATED by T+904 s. The global active list was empty.
SkyPilot recorded 896 s and USD 0.021504 compute. With the USD 0.02
per node-hour allowance this is USD 0.036437, rolling day USD 0.314503
including previous USD 0.278065. These estimates exclude unmetered
transfer and taxes. No replacement or second submission occurred.

For offline replay from experiments/foundationdbcart at 6eae227 use:

```sh
out=$PWD/raw/ascent
dest=$HOME/.local/share/urdr/load-tests/urdr-width-1797307027
(cd "$out" && shasum -a 256 -c MANIFEST.sha256)
(cd "$dest/evidence" && shasum -a 256 -c "$out/private.sha256")
(cd "$dest" && test ! -e otelop.duckdb.wal && shasum -a 256 -c "$out/original.sha256")
duckdb -readonly -no-agent -init /dev/null "$dest/otelop.duckdb" < "$out/check.sql" | diff - "$out/observed.txt"
python3 -B capacity_report.py "$dest/evidence" --intervals
python3 -B -c 'import pathlib,capacity,capacity_cli as cli; p=pathlib.Path("raw/ascent"); print(cli.audit((p/"earlythree.log").read_text(),capacity.ascent)); cli.check_placement(p,"earlythree")'
```

The final command prints 896 then rejects moving placement. The native
17,838,080-byte database was recovered without a WAL, opened read-only
and showed 2,794 sampled traces and 33,521 spans across four services.
Each window contained k6, all three host metric streams and service
metrics. Exported cumulative series can reset or miss final samples.
Use driver cohorts for exact counts. Original private files and DB
stay outside Git. This directory retains pseudonymized endpoints,
reduced status fields, compressed monitor samples, audit, timing,
CLI request metadata and reproduction checksums. The single sky.logs
request in server history belongs to attached artifact transfer.
Job progress used queue exclusively. See red.log and offline.log for
the earlier timeout regression and isolated tests before submission.
