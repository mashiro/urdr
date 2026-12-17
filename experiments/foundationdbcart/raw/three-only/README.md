# Three real storage owners at 512/s

On 2026-12-15, **20,476 of 20,480 scheduled requests completed in the
40-second window (511.900/s, 99.9805%)**. This passes the registered
single-window checks. The four pending replies succeeded after the cutoff.
The upper block did not return its audit. No capacity boundary, repeated
sustainable rate, scale factor or first bottleneck was established.

The [plan](PRECOMMIT.md) preceded launch. The owner later stopped the
scope at the first ascent. No repeat, replacement group or two-owner run
was started. Three c7i.xlarge Spot hosts each provided four vCPUs, 8 GiB,
a 50 GB medium SSD and Ubuntu 24.04 containers. All ran FDB transaction,
coordinator, log and storage roles with double ssd-2, Collector and sampler.
Rank 1 ran writer, proxy, Gateway, subscriber, PostgreSQL and audit.
Rank 2 ran k6 and otelop. Requests were unique AddItem commands with the
same uniform schedule and seed as the [historical control](../paired-512/README.md).

| Observation | 3 owners now | 2 owners at 0683866, reference only |
|---|---:|---:|
| Warm sent of 5,120 | 5,120 | 5,120 |
| Scored sent of 20,480 | 20,480 | 20,480 |
| Window successes / s | 511.900 | 511.875 |
| p95 / p99 ms | 15.312 / 24.796 | 18.906 / 27.109 |
| Unsent / errors / unknown | 0 / 0 / 0 | 0 / 0 / 0 |
| Peak lag / drain seconds | 368 / 1.042 | 387 / 1.044 |
| SQL receipts / ACK | 91,136 / 91,136 | 91,136 / 91,136 |

The difference is one window completion (+0.025/s) across separate
allocations. The audit (`earlythree.log`) counted 182,272 SQL units,
65,536 seed plus 25,600 successes, zero lost, unconfirmed, invalid or
missing after errors and zero backlog before and after verification.
The four ten-second mean backlogs were 350.9, 349.8, 222 and 216.
Windows (`windows.json`) include warm-up, bins, tails, dispatch and status.

## Real keys, movement and resource sharing

At admission three consecutive snapshots 15 seconds apart had 17 partitions,
stable identities and move-write counts, full replication and no queued or
in-flight bytes. Each real-key sample before and after load had 128 heads,
128 histories and 128 outcomes, two distinct replicas per key and all three
owners represented. At 10, 30 and 49 seconds, replication, partition count,
processes and storage identities held, with zero queued and in-flight bytes.
**Movement counter caveat** — cumulative move writes rose from 32,149,000
to 34,189,500 bytes between 10 and 30 seconds. The sampled gates passed,
but there was intervening activity. Do not claim continuous quiescence.
Storage counters can include redistribution.

| Rank | Stored B at 49 s | Read B | Mutation B | Queries | Mutations | CPU busy % | CPU pressure % | Transaction / storage cores |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 0 | 37,723,499 | 11,630,526 | 10,269,618 | 172,406 | 69,369 | 13.328 | 1.090 | 0.159 / 0.120 |
| 1 | 26,441,500 | 5,179,568 | 7,541,237 | 178,953 | 72,674 | 61.469 | 22.485 | 0.331 / 0.167 |
| 2 | 25,828,499 | 6,985,373 | 8,566,978 | 132,884 | 72,889 | 16.290 | 2.682 | 0.175 / 0.102 |

Storage deltas cover seconds 10–49. Intervals (`intervals.jsonl`) use 40
samples per rank. Host-visible CPU excludes idle and I/O wait. Container
process ticks on rank 1 show Gateway 0.814, proxy 0.429, writer 0.305,
subscriber 0.074 and PostgreSQL 0.053 cores. Rank 2 shows k6 0.218 and
otelop 0.060. Rank 1 was busiest. These averages cannot attribute saturation.

## Upper block and termination

512/s was deliberately isolated so its audit would survive any later failure.
TestCapacityRun requires committed and ACK counts of exactly 65,536 at entry
and audits the full list at block exit. The upper block therefore initialized
a fresh database and projection on the same group and reseeded once.
Both seed logs confirm 65,536. All upper levels shared that second database.

The controller (`lifecycle.log`) hit a 30-second local timeout reading
sky logs for job 1, with --no-follow --tail 0. The API history (`requests.json`)
shows SUCCEEDED for the server request, which does not establish that the
client received its output. The last saved job log ended at threea-pre2.
Partial capture began at 03:34:39.991 UTC. Shutdown was asynchronous.
The original database (`observed.txt`) proves k6 reached 640/s (32,000
cumulative HTTP requests) and began 768/s (1,150 observed) before stopping.
They are request counters, not audited successes. Upper placement, scored
timing, role intervals, full SQL and ACK outcomes are incomplete. Neither
level gets a verdict. No descending stage was observed.

The original WAL-free 14,168,064-byte otelop file contains 352 traces and
3,625 spans for earlythree, including writer, proxy, Gateway and subscriber,
and 422 traces and 4,603 spans for threea. In the 512/s window k6 reported
16 metric names and each rank 21 host metrics. The first block reached
25,600 HTTP requests, commands and applied events. Traces are sampled.

## One launch and verified removal

SkyPilot automatically moved from insufficient capacity in eu-west-3c
to eu-west-3b. The 30-minute estimate at USD 0.0212 per node-hour in the
dry run was 0.0618 including the allowance. The actual selected price was
0.0288 (0.0732 for 30 minutes), below the 0.2019 envelope. Launch request
03:23:55.155 UTC, targeted down 03:36:27.862, absence confirmed 03:36:59.494
(784.34 seconds). The down client timed out at 25 seconds, but the API
succeeded, cost status (`verified`) was TERMINATED and the global refreshed
list was empty. Cost (`cost.json`) for 777 seconds was USD 0.018648 compute
plus 0.012950 estimated incidentals at 0.02 per node-hour, total 0.031598.
Rolling 24 hours rose from 0.246467 to 0.278065. This is an estimate,
excluding tax and unreported charges.

## Offline restoration

From experiments/foundationdbcart, run the following. Keep the private
original and evidence off Git. Tracked FDB logs use documentation addresses
by rank and a field subset. The private archive contains full inputs.

```sh
r="$PWD/raw/three-only"
p="$HOME/.local/share/urdr/load-tests/urdr-width-1797304997"
(cd "$r" && shasum -a 256 -c MANIFEST.sha256)
(cd "$p/evidence" && shasum -a 256 -c "$r/private.sha256")
(cd "$p" && shasum -a 256 -c "$r/original.sha256")
duckdb -readonly -no-agent -init /dev/null "$p/otelop.duckdb" < "$r/check.sql" | diff - "$r/observed.txt"
python3 -B capacity_report.py "$p/evidence" --intervals | diff - "$r/intervals.jsonl"
```

To recover the prelaunch configuration, copy the experiment files at
0683866 to a private directory, apply runtime.diff using patch -p1 there,
and stage the 15 files per CAPACITY_DAEMONS.md. Verify bundle.sha256.
The isolated tests (`final.log`) covered seven targeted cases. The private
working copy remains at .local/three-only.BIY0ml. No default changed.
