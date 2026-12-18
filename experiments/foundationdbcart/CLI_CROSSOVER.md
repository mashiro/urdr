# CLI storage crossover, 2026-12-15 JST

> Historical record. For offline replay, use the recorded revision or
> `34d20af` for retired scripts. For new runs see [Fleet and SSM](../../tools/fleet/CAPACITY_FLEET.md).


**The capacity multiplier remains unknown.** Both audited screens sustained
64.00 in-window successes/s at the sole offer of 64/s. Both had **two**
actual data holders. The 1.000 observed goodput ratio describes two
placements at the same low offer. The requested third holder never
appeared. The next database failed to initialize before the ascending
sweep. There is no saturation boundary, reverse repeat, qualifying B
window or evidence for accepting or rejecting a storage scaling gain.

## What ran

Both allocations used the same five files (`raw/cli-crossover/bundle.sha256`)
built from `a5050d8`. The application sent AddItem through the writer,
proxy and dense Gateway to FoundationDB 7.4.8 with double SSD and three
logs. The sole SQL subscriber, PostgreSQL 19, application processes and
open-loop driver shared rank 0 throughout the scored pair. PostgreSQL's
schema check requires durable commits. The ranks ran on three distinct
4-vCPU, 8 GiB hosts with 50 GB medium disks. Each block started from a
new database, 65,536 full carts and 64 lanes. The
[protocol](CAPACITY_CLI.md) and [acceptance criteria](CAPACITY.md)
were unchanged. The early pair at 64/s precedes A and B at 256, 512,
1024 and 2048/s, then the descending B and A repeats.

Only the second group delivered audited windows. No comparison crosses
machine types. The first group in Paris seeded the two-holder case and
delivered four placement snapshots. The last had two storage processes
with 32,217,750 bytes each, 15 partitions, full replication and zero
in-flight bytes. Its latest retained job snapshot had no driver audit.
The SkyPilot status daemon still showed three UP machines at 01:58:59
JST. The next failed queue request (`raw/cli-crossover/first/queue-failure.txt`)
reported INIT at 01:59:33. The CLI returned a JSON object missing the
cluster key, raising KeyError in the controller. The underlying reason
for INIT and any provider interruption remain unproven. The controller
issued targeted down and verified termination.

## Measured on the same three c6a.xlarge Spot machines

The first column gives requested storage width. Each 10 s warmup
delivered 640/640. Each 40 s window delivered 640 successes in every
ten-second bin. Both rows had zero unsent (late or busy), slow
dispatches over 50 ms, errors and pending operations. Latencies include
scheduling delay and retries.

| Requested | Actual ranks | OK / offered | OK/s | p95 / p99 ms | Dispatch p99 ms | Mean ACK backlog by bin | Peak | Drain ms | Placement gate |
| --- | --- | --- | ---: | --- | ---: | --- | ---: | ---: | --- |
| A, 2 | 1, 2 | 2560 / 2560 | 64.00 | 12.446 / 13.896 | 1.075 | 3.9, 3.4, 3.7, 1.4 | 7 | 210.116 | Pass |
| B, 3 | 0, 1 | 2560 / 2560 | 64.00 | 12.656 / 14.147 | 1.076 | 4.1, 5.2, 1.5, 1.3 | 10 | 209.518 | Fail |

Both windows had ten lag samples in each bin with no growing backlog.
Both full block audits reconciled 65,536 + 640 + 2,560 = 68,736
confirmed carts, 68,736 SQL receipts and 137,472 units. Committed,
acked and outstanding counts immediately before and after each indexed
audit were 68,736 / 68,736 / 0. Lost, invalid, unconfirmed and missing
after error all equal zero. The archived driver and SQL evidence
for A (`raw/cli-crossover/second/earlytwo.log.gz`) and
for B (`raw/cli-crossover/second/earlythree.log.gz`) covers only these
blocks. The 40 s windows cannot establish long-duration stability.

### Actual storage and resource use

The 10, 30 and 49 second FDB snapshots all showed healthy double SSD,
two remaining replicas, three logs, three coordinators, zero bytes in
flight and no conflict increments. There were 16 partitions in A and 13
in the attempted B. The boundary counts before and after were 15/15
and 12/12. At each endpoint all 128 samples per head, history and
outcome family mapped to a single owner pair. Counter deltas below span
the first and last status samples and include any background traffic.
Stored bytes are the final sample. Every actual holder served queries
and mutations.

| Request | Rank and process class | Stored B | Queried B | Mutation B | Queries | Mutations |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| A | 1 storage | 33,786,499 | 6,184,485 | 2,461,001 | 187,203 | 17,792 |
| A | 2 storage | 33,786,499 | 5,641,810 | 2,461,272 | 170,713 | 17,793 |
| B | 0 storage | 33,859,249 | 6,393,078 | 2,457,135 | 192,219 | 17,771 |
| B | 1 transaction | 33,859,249 | 5,827,053 | 2,457,395 | 179,533 | 17,772 |

| Request | Rank | Host busy % | CPU pressure % | Busiest NVMe busy % | Network MB/s | Transaction / storage cores |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| A | 0 | 34.91 | 5.02 | 54.17 | 5.05 | 0.132 / absent |
| A | 1 | 5.87 | 0.68 | 50.82 | 3.23 | 0.107 / 0.070 |
| A | 2 | 5.85 | 0.82 | 52.14 | 2.81 | 0.108 / 0.084 |
| B | 0 | 35.78 | 5.47 | 38.45 | 3.26 | 0.110 / 0.087 |
| B | 1 | 4.71 | 0.55 | 33.93 | 2.91 | 0.146 combined |
| B | 2 | 4.66 | 0.79 | 32.91 | 1.15 | 0.155 / absent |

Rank 0 driver, writer, proxy, Gateway, subscriber and PostgreSQL CPU
cores were 0.027, 0.050, 0.113, 0.349, 0.048 and 0.020 for A and
0.027, 0.051, 0.114, 0.358, 0.049 and 0.020 for B. Host samples span
38.4–39.7 s. CPU accounting uses 100 ticks/s. The raw samples also
contain RSS pages. The B placement co-located storage with the front
end and combined storage and transaction work on rank 1. Host CPU,
device activity and FDB's workload QoS label at a low fixed offer do
not identify a first saturated layer.

### Why the comparison stopped

After the first audit, the three-rank release command ran alongside
the foreground job. During B, the dedicated storage processes on
ranks 1 and 2 both reported
Local address in use on port 4501 (`raw/cli-crossover/second/storage.log`).
FDB assigned a storage role to the transaction process at rank 1
port 4500. The controller retained the degraded block after eight
placement checks, as required. Stop reported two absent processes.
A second release completed. When starting the next A block, the
rank 0 configure command hit its 25 s timeout. SkyPilot reported
exit codes 1, 137, 137 (`raw/cli-crossover/second/failure.log`)
after cleaning up the other ranks. A single read-only three-rank
`sky exec` collected the storage log tails after both scored windows.
The logs show both worker storage processes joined the next cluster.
The cause of that configure timeout and the previous port owner remain
unknown. No new application or storage configuration was applied in place.

The launcher reuses the same ports between blocks. Its stop command
checks process exit, and its start command backgrounds the new process.
Neither proves that each new process owns its address and has joined
the intended database. Before another paid run, validate the transitions
offline, including readiness of every intended port and role. Keep the
same placement and durability gates. A screen with fewer data holders
cannot support a claim about adding storage.

## Time and cost

One clock started at 01:54:50.984 JST. Work cutoff was 02:19:50,
backup cleanup at 02:20:50, final deadline 02:24:50. A shared local
lock covered each supervised run. SkyPilot alone selected locations,
first trying two unavailable Paris pools before succeeding in a third.
The second allocation followed explicit approval after
zero active clusters (`raw/cli-crossover/zero.json`). It used another
non-burst x86 type to avoid the same interrupted pool. The preflight
catalog minimum was USD 0.0163/h for this type. The SkyPilot plan
actually selected a pool at about USD 0.05 per host hour. The original
deadline was carried forward, rounding the initial epoch down to a
whole second. The temporary controller reduced the native autodown
and job timeout to 14 minutes. It accounted for 484 seconds already
elapsed at the start of its watchdog (`raw/cli-crossover/second/guard.log`).

| Allocation | Nodes and selected AZ | CLI launch request JST | Targeted down JST | Verified gone JST | Reported seconds | Compute USD | Extras USD |
| --- | --- | --- | --- | --- | ---: | ---: | ---: |
| First (`raw/cli-crossover/first/verified`) | 3 c7i.xlarge, eu-west-3a | 01:54:55.631 | 01:59:36.907 | 01:59:45.505 | 279 | 0.0073935 | 0.0046500 |
| Second (`raw/cli-crossover/second/verified`) | 3 c6a.xlarge, ap-south-1b | 02:02:55.041 | 02:11:31.768 | 02:11:49.356 | 526 | 0.0213030 | 0.0087667 |

The final confirmation was 1,018.37 s from the initial clock. Both
clusters were TERMINATED and the final status (`raw/cli-crossover/final-status.json`)
was empty. There was one active group at most. Automatic failover
within one request does not bound total instance starts. The real
requests were each preceded by a dry run and name check. The initial
trial reserved USD 0.2019, including USD 0.02 per node-hour for extras.
The replacement conservatively reserved an entire half-hour at the
maximum cached rate plus extras, USD 0.1803, despite the shorter
remaining time. Both daily estimates were below USD 3.

SkyPilot reported USD 0.0286965 compute in total. With USD 0.0134167
assumed extras the **increment is USD 0.0421132**, or USD 1.0021132
when added to the conservative USD 0.96 starting allowance. Actual
charges, network traffic, taxes and any unreported provisioning
overlap are unknown. The before (`raw/cli-crossover/budget.json`)
and after (`raw/cli-crossover/final-budget.json`) reports use all
SkyPilot usage intervals overlapping the rolling 24 hours. Each row
is name, node count, full compute cost, full seconds, overlapping
seconds and status. Earlier names are pseudonyms. Prorating each
interval gives USD 0.581732 before and USD 0.382758 after with extras.
Older usage aged out. Charging every overlapping record in full gives
USD 0.661886 and USD 0.593206 respectively.

No further allocation was made. At teardown about 481 s remained
before the original work cutoff. Even with instant acquisition, six
fresh placements need at least 288 s. Two screens, eight ascending
windows and four or six reverse windows need 700–800 s of load alone.
A clean attempt should allow roughly 100–150 s for provisioning,
288–576 s for placement, 700–800 s for load and additional time for
seeds, drain, audits, CLI polling, release and shutdown. The 25-minute
work budget leaves little margin when placement takes the full 96 s
per block. Keep five minutes for cleanup. A full ABBA within 30 minutes
cannot be guaranteed.

## Offline reproduction

From this commit at the repository root, extract the experiment into a
fresh directory. This needs only Python 3 and the tracked snapshot.
It performs no provisioning and leaves the live launcher untouched.

```bash
set -eo pipefail
copy=$(mktemp -d)
git archive HEAD:experiments/foundationdbcart | tar -xf - -C "$copy"
cd "$copy"
(cd raw/cli-crossover && shasum -a 256 -c SHA256SUMS)
python3 -B -m unittest cli_crossover_test > "$copy/screens.jsonl"
```

The replay checks teardown sequencing, both SQL and FDB audits,
replication, actual owner traffic and the rejected width. It prints
the two rows using the existing reducer's per-window calculations.
The full ABBA reducer cannot run on missing sweeps. Original framed
artifacts were reconstructed from standard job logs using the recorded
SHA-256 digests. All recovered files also present in the controller
output were compared byte for byte. The archive uses documentation IPs
by rank, strips local paths and retains only selected lifecycle and
diagnostic lines. Original frame digests describe the private originals.
`SHA256SUMS` covers the sanitized archive. Logs and summaries allow
offline reconciliation of the completed database audits. The databases
were ephemeral and cannot be re-queried.

The first task and [CLI procedure](CAPACITY_CLI.md)
belong to revision `a5050d8`. The
second task (`raw/cli-crossover/second/task.yaml.txt`) and
[temporary changes](raw/cli-crossover/second/config.diff) document this
specific expired clock. Do not reuse its absolute timestamp. The five
payload files were identical in both groups. No default changed.
A read-only `sky logs --follow --tail 0` stream also captured the
second job alongside the controller snapshots. Future live work needs
fresh authorization, current pricing, the existing local lock and
SkyPilot environment, the verified bundle or its cached build inputs,
and successful transition checks. No other checkout is needed for
the archived replay.
