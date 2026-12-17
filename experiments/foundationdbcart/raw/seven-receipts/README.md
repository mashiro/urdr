# Seven-host Spot run with direct receipts, 15 December 2026

**Two original databases survived. The ascent is incomplete.** The controller
rejected the 768/s transfer during authentication. SkyPilot subsequently
reported at least one terminated node. The final SQL/ACK audit and final
key placement are unknown. No seven-host capacity or scaling factor follows.

## Plan and results

Revision e921bea, verified workdir (`../direct-receipts/bundle.sha256`),
preflight (`preflight.txt`), [protocol](../direct-receipts/README.md).
A single automatic launch of seven c7i.xlarge Spot nodes in Ubuntu 24.04
containers, each with 50 GB medium storage. FDB on 0–2, one Gateway on
each of 3 and 4, real writer, proxy, Postgres, subscriber and driver on
5, k6 and otelop on 6. All seven ran Collectors. One 65,536-cart seed,
unique AddItem, one double ssd-2 generation. Only 512 and 640 have
authenticated receipts. The third stage reached the export barrier but
has no trustworthy local result. The last three rates never started.

|Target/s|In 40 s|In time/s|OK|p95 ms|p99 ms|Unsent/errors|Warm unsent/errors|Peak ACK lag|Drain s|
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
|512|20,477|511.925|20,480|12.437|23.703|0/0|0/0|465|0.835|
|640|25,593|639.825|25,600|11.375|20.750|0/0|1/0|590|1.048|

The extra 10 s warm-up is scored separately. At 640 one late warm-up
slot fails the criterion even though the measured window had no errors
or skips. No sustained saturation was established. After each drain the
driver showed committed/acked/backlog of 91,136/91,136/0 and
123,135/123,135/0. Both match seed plus reported successes. This cannot
establish per-ID durability, SQL receipt contents or the final audit.

All three seed key families had 128 samples each covering all three
storage hosts in replica pairs. The final three preflight samples were
stable. The six 10/30/49 s samples showed full double replication,
the same roles and generation, and zero queued and moving bytes at the
instants sampled. All three hosts increased reads and writes at each
rate. At 640 between 30 and 49 s the move-write counter increased by
3,195,500 bytes and partitions rose from 17 to 19. Thus zero instantaneous
movement does not imply fixed placement. Placement (`placement.json`)
lists stored bytes, change in queried bytes, mutation bytes, query count
and mutations in that order. All six FDB limit labels were workload.

|Target/s|CPU busy % by rank 0–6|CPU pressure some % by rank|Gateway cores 3/4|Sampled commit RPCs 3/4|
|---:|---|---|---|---|
|512|17.9/8.9/8.1/9.3/9.0/21.9/10.0|1.4/0.9/0.8/1.0/1.0/5.6/1.6|0.341/0.335|81/90|
|640|17.0/10.2/9.7/11.5/10.5/27.0/11.4|1.2/1.0/0.9/1.2/1.1/7.5/1.6|0.417/0.397|121/152|

Process counters (`intervals-640.jsonl`) are container-visible Linux
observations. Rank 5 proxy/writer/subscriber/Postgres used 0.345/0.233/
0.061/0.039 cores then 0.428/0.297/0.074/0.052. Rank 6 k6/otelop used
0.205/0.092 then 0.244/0.099. Rank 3 has 39 process samples in the
first window, others have 40. All seven have 40 distinct CPU timestamps
per window in DuckDB. Gateway HTTP histogram peaks by service lifetime
were 41,743/41,742 then 53,025/53,024, including traffic outside
measurement. Both Gateways have real sampled CommitDecision spans
in each window. The cumulative 640 file holds 803 traces, 8,145 spans and
377,685 metric points. Do not sum across cumulative files.

[Three-host comparison at 4c24f34](../ascent/README.md) had 511.900
and 639.875 on-time/s, p95/p99 15.843/24.984 and 17.625/25.812 ms,
zero unsent and errors including warm-up, peak lag 372 and 489.
The seven-host differences are +0.025 and -0.050/s. The hottest
observed host fell from 61.6/72.3% to 21.9/27.0% across these rates.
Both count and role placement changed. Service restarts and longer
gaps changed cache and connection state. The three-host 896/s onset
was never retested here. There is no repeated or audited capacity comparison.

## Timing and failure

Times below use seconds from 06:15:39.081 UTC. Request times indicate
submission, not the exact instant a VM started or disappeared. See
request history (`requests.json`), local timestamps (`times.json`) and
lifecycle excerpts (`lifecycle.txt`).

- Pre-launch checks returned zero active clusters. A separate dry run
  failed before arming. It submitted no actual provisioning. For this
  name, the launch request before arming was a dry run, then one real
  launch. SkyPilot reported insufficient capacity in eu-west-3c and
  automatically selected eu-west-3b. No second group was requested.
- Launch returned at +230 s, confirmed UP with 25-minute autodown at
  +233 s. Stage starts were +345.677 and +599.290 s. The start gap
  was 253.613 s. Subtracting 50 s and the first drain leaves 202.778 s
  for coordination, closing, transfer, validation, restart and other
  gaps. The foreground export request to receipt took about 61 and
  56 s including CLI overhead. Receipts published at +520.24 and
  +775.35 s. Their sizes were 12,595,200 and 20,983,808 bytes.
- At +980.6 s the third foreground export began. Its exec and associated
  CLI log stream requests report success. The local AES-GCM decrypt
  raised InvalidTag, so the temporary generation was discarded and
  never acknowledged. No claim about the damaged frame or root cause
  can be made from those request statuses. At +1050 s bounded recovery
  began. Its queue observations failed. A further read-only request for
  the sealed stage and the ordinary fallback export both failed.
  SkyPilot status (`node-loss.json`) confirmed unhealthy INIT with one
  or more terminated nodes. No evidence establishes the rank, time or
  cause of termination or a causal link to the authentication failure.
  The last API log was no longer available. No later workload was sent.
- Targeted down began at +1134 s, confirmed absent and TERMINATED
  at +1161.5 s. A subsequent global refresh returned an empty list.
  The 22+3+5 minute limits were preserved. SkyPilot charged an estimated
  1,153 s at USD 0.0288 per node-hour for seven nodes, USD 0.064568.
  With USD 0.044839 allowance, estimate USD 0.109407 for the group,
  USD 0.489120 rolling day. Taxes, unmetered traffic and hidden
  provider overlap are unknown. See costs (`costs.json`) and removal (`verified`).

## Offline restoration

Use the experiment directory at e921bea with this report available.
The private directory below and the ignored .local/urdr-width-1797315328
hold both generations. Keep the full directories private. The latest DB
contains both stages. No cloud or key is needed. Local control diagnostics
are in .local/direct-live. Git contains summaries and hashes only.

```sh
set -e
out=$PWD/raw/seven-receipts
run=$HOME/.local/share/urdr/load-tests/urdr-width-1797315328
(cd "$out" && shasum -a 256 -c MANIFEST.sha256)
(cd "$run" && shasum -a 256 -c "$out/original.sha256")
python3 -B -c 'import sys,pathlib,capacity_cli as c; assert c.receipts(pathlib.Path(sys.argv[1]))==([512,640],[])' "$run"
for rate in 512 640; do
  db="$run/stage-$rate/otelop-0/otelop.duckdb"
  test ! -e "$db.wal"
  duckdb -readonly -no-agent -init /dev/null "$db" < "$out/check-$rate.sql" | diff - "$out/observed-$rate.txt"
done
python3 -B capacity_report.py "$run/stage-640" --intervals | diff - "$out/intervals-640.jsonl"
```

The results (`results.json`) describe the recovered prefix. The verified
marker is about teardown only. A new measurement would need separate
authorization. The operational command and timers are in [the CLI guide](../../CAPACITY_CLI.md).
