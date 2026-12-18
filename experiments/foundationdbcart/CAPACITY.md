# Dense cart capacity by number of storage hosts

See [the current Fleet procedure](../../tools/fleet/CAPACITY_FLEET.md).
All allocation commands and pool policies below are historical. The previous
authorization is spent. See [the last interrupted audit](SPOT_SEQUENCE.md)
and [the shared-host continuation](CAPACITY_RESULTS.md).

## Initial verdict on 2026-12-14

**Independent-host scale-out remains unmeasured.** The one authorized
SkyPilot request for three c7i.xlarge Spot machines in us-east-2c
failed before setup. SkyPilot logged InsufficientInstanceCapacity on
all five internal attempts with MinCount and MaxCount both three and
no instance IDs. No replacements, alternate zones or resubmissions.
The protocol and launcher were committed before launch at 1b4903b.

| Planned block | Result | Unavailable measures |
| --- | --- | --- |
| Two storage hosts on three machines | No allocation | Success/s, tails, unsent, errors, lag, audit and resource use |
| Three storage hosts on the same machines | No allocation | Same, plus actual placement on the added host |
| Reverse pair | No allocation | Capacity ratio, repeat spread and first limiting layer |

SkyPilot lifecycle and provision excerpts (`raw/capacity/lifecycle.log`)
show that the failed cluster was already gone when the supervisor
issued name-scoped down. SkyPilot status confirmed zero matching names.
Cost-report showed TERMINATED after 12 s, estimated USD 0.000657, or
USD 0.038253 together with the previous USD 0.037596. The conservative
estimate including reserves was USD 0.54133. These are estimates only.
No direct provider queries. No cluster remains. A future independent
comparison needs fresh allocation authorization and enough simultaneous
Spot capacity for one group. Retain the worktree and cached local build.

### Local preflight only

The real application ran successfully on loopback before provisioning.
All FDB, application and load processes shared one amd64 container under
emulation with three CPUs and 5 GiB. SQL ran in a separate local container
on a Unix socket. The three different machine IDs simulate placement on
one physical computer. Only one low rate was offered once per topology.
The equal 1.00× delivery ratio at 64/s reflects the offered load. It
cannot establish a capacity ratio or identify the first bottleneck.
There was no local per-role host monitor. No inference about production
latency, hardware scale, failover or OTel spans follows from this check.

| Storage processes | Window OK / offered | OK/s | p95 / p99 ms | Dispatch p99 ms | Unsent / failed / pending | ACK mean by 10 s | Peak | Drain ms |
| --- | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: |
| 2 | 2560 / 2560 | 64 | 13.22 / 22.41 | 1.61 | 0 / 0 / 0 | 1.3, 1.6, 1.1, 1.9 | 6 | 4.72 |
| 3 | 2560 / 2560 | 64 | 14.49 / 25.09 | 1.46 | 0 / 0 / 0 | 2.1, 2.0, 2.1, 1.4 | 8 | 206.38 |

Both warmups succeeded 640/640. Each full audit matched 68,736 carts
(seed plus 3,200 real commands), 68,736 SQL receipts, 137,472 units and
the final ACKs. Zero lost, invalid, unconfirmed or missing after errors.
The first local attempts failed the audit on the first seed outcome.
The fixture now hashes the request digest as the Gateway does. The
archived red logs preserve that failure. A Docker volume removal raced
automatic container cleanup after the successful three-process audit.
That exact volume was removed and the local script now removes the
container explicitly first.

Both corrected runs showed 16 boundaries in the dense range before and
after. Every sample had two copies. At the end the two-process history
sample all used ranks 1 and 2. In the three-process sample 72 used 0+1
and 56 used 1+2. Ownership changed from the seed sample. No data was in
flight at the three measured status snapshots in either run. Movement
between samples cannot be ruled out. Storage traffic is skewed. Below
are final sampled stored bytes and changes in bytes queried and mutation
bytes from the 10 s to 49 s status calls, including background traffic.

| Processes | Rank | Stored | Queried | Mutations |
| --- | ---: | ---: | ---: | ---: |
| 2 | 1 | 33685749 | 6117866 | 2166503 |
| 2 | 2 | 33685749 | 6049166 | 2166551 |
| 3 | 0 | 18631000 | 1194373 | 912402 |
| 3 | 1 | 28877249 | 6361754 | 2324623 |
| 3 | 2 | 20065999 | 8910132 | 1540655 |

Run `python3 -B -m unittest capacity_report_test` here to validate the
local raw logs (`raw/capacity/`) after checkout. Use gzip -dc on each
local*.log.gz for the full FDB status, lag series and stage evidence.
The repository check, seven compiled Go tests and 18 Python tests
passed. The remote path past provisioning has not been exercised.

## Decision fixed before the Spot request

The question is whether one more storage host increases sustainable
real AddItem throughput at unchanged replication and fixed front end.
H1 predicts a higher passing rate only if storage limits the two-host
arm. H0 predicts the same boundary if shared ingress, the single SQL
projection, coordination or another fixed layer limits first. A worse
result on three hosts is possible because the added storage process
shares the application host. No product changes or failure testing.

Use one SkyPilot allocation in us-east-2c with three c7i.xlarge Spot
hosts, 50 GB medium disks, no recovery. Keep the same three coordinator
addresses, three transaction processes, three requested logs and
double SSD 7.4.8. Use storage processes on ranks 1 and 2 for A and
0, 1 and 2 for B. Share zone and machine ID across processes on one
host. Record actual recruitment each time. Two storage machines can
hold both copies but have no spare destination to rebuild a lost copy.
This is a healthy-load trial in one physical availability zone.

One Go driver, writer, URL proxy, stock dense Gateway, system subscriber
and PostgreSQL 19 with fsync and synchronous commit on rank 0 throughout.
Same four vCPUs shared without per-process reservations. Sample per-role
CPU and memory and per-host CPU, pressure, network and disk every second.
Do not attribute a plateau to storage without repeat evidence of its
saturation and source headroom. Treat high host CPU or pressure together
with driver misses as a shared-host limit. Distinguish an increasing
ACK queue with prompt writes from a write limit.

Each block starts a fresh database and projection. Bulk-load 65,536
complete carts including real protobuf records, scoped outcomes, logs,
64 checkpointed lanes, receipts and totals. Use a permutation of 24-bit
cart numbers across the same key ranges for seed and traffic. Hold
placement settings fixed at 1 MB minimum and 4 MB maximum shard size
with 30 bytes per square root byte. Inspect actual boundaries and owner
pairs before and after, allow 48–96 s for settlement, and keep all runs
even for imperfect distribution. Require two distinct owners per sample,
healthy double replication, positive storage on each intended machine,
multiple boundaries and actual read and mutation traffic on every owner
for placement credit. Flag moves and role drift. No estimate of live
migration or production shard sizing.

Run AB then BA. First sweep 64, 128, 256, 512, 1024, 2048 per second.
Repeat the earliest rejected offered rate and its two neighbors descending
in both arms. If both pass all, try 4096, 2048, 1024. These are shorter
screens than SUSTAIN.md. Each step has 10 s warmup then 40 s scored,
four ten-second bins, unique carts, 2048 outstanding limit, 50 ms cutoff
and 3 s client timeout. Count scheduled-to-success tails including retries
and late completions. Divide successes completed within the window by
40. Record missed sends and failures separately. Drain before next step,
allowing 100 s to collect evidence. Audit the complete block once after
drain, including the seed, every request, SQL and ACK. Invalid or missing
evidence disqualifies the block.

Reject any warm or measured misses, slow dispatch or errors, measured
success below 99% of offered, p99 at least 1 s, drain outside 0–30 s,
incomplete lag sampling (under nine per bin or gaps over 3 s), or three
strictly increasing final bin means rising by more than ten events.
An error with durable effects still fails. Use first rejection to choose
the reverse sweep before the block audit gate. Report highest repeated
pass, first failures, actual goodput ratios and any nonmonotonicity.
Require both orders to improve the passing boundary, at least 15% more
in-window goodput at the higher boundary in each matched pair beyond
repeat spread, and control p95 and p99 max/min at most 1.2 there to
claim scale-out. A common passing floor alone cannot establish a ceiling.

Dry run showed USD 0.20 for three nodes. Reserve USD 0.90 per fleet
hour (three times USD 0.25 plus USD 0.05 each for disk and address),
USD 0.50 overhead and USD 0.037596 already spent. At 90 minutes this
is USD 1.887596. Keep SkyPilot autodown at 85 minutes, remote timeout
82.5 minutes, local alarm at 90 minutes, one-minute monitoring and
early stop at USD 2.50 estimated. Always down only this name then check
absence before analyzing. No replacements or additional submissions.

## Continued allocation policy fixed before retrying

The previous pool (us-east-2c c7i.xlarge) had only capacity errors,
five internal failures, MinCount = MaxCount = 3, zero instance IDs,
metadata removal, zero matches on a new status check and TERMINATED.
The continuation permits one actual group. Keep 1b4903b's ABBA,
binaries, roles, disks and all gates. Use CAPACITY_POOL numbers in
this order, one manual submission at a time, all in us-east-2.

| Pool | AZ | Spot type | vCPUs | GiB |
| --- | --- | --- | ---: | ---: |
| 1 | a | c7i.xlarge | 4 | 8 |
| 2 | b | c6i.xlarge | 4 | 8 |
| 3 | a | m6i.xlarge | 4 | 16 |
| 4 | c | c6a.xlarge | 4 | 8 |

Use a fresh name in .local/clusterN and expect .local/crossoverN.
Check every dry run and skip unaffordable or unavailable plans. Move
to the next pool only after SkyPilot proves capacity exhaustion before
any actual launch, all-or-none count three, no instance IDs, down,
absence and TERMINATED. Stop on any ambiguity, partial allocation,
success, or four candidates. No managed recovery or replacement.
Charge the dry-run display conservatively as per node, capped at
USD 0.33 plus USD 0.05 disk/address per node hour. With USD 0.038253
prior cost, USD 0.03 failed-attempt allowance and USD 0.50 reserve,
90 minutes at USD 1.14 per fleet hour totals USD 2.278253. Keep the
one-minute cost watchdog, USD 2.50 stop, 85 minute autodown and
90 minute alarm. No cloud fallback outside these pools.

### Local continuation fixed before the shared run

Pool 1 had zero starts and verified removal. Pool 2 provisioned, then
became unreachable in the first stage. SkyPilot reported it already
terminated at down. No replacement is permitted. Use the local fixture
for the full ABBA schedule, same binaries and placement gates as above.
No independent-host conclusion is possible here. Keep 3 CPUs and 5 GiB
shared by all FDB, App and driver processes with amd64 emulation. Use
one PostgreSQL 19 container per fresh block on the same Docker VM.
Use the existing shared host lock, rotation.watch admission and
SUBSCRIBER.md resource guards every three seconds plus sampling time.
Stop on pressure without retry. Preserve stage results even if a later
audit fails. Assess container throttling, process CPU ticks and VM
pressure alongside FDB, subscriber progress and driver dispatch.

### Lower-rate control plan fixed after the shared safety stop

The original local screen hit the 5% full memory PSI stop (5.36% at
1024/s) and was torn down. Do not restart it, repeat its rates or pool
its unaudited results with controls. The last complete stage at 512/s
had already hit the three-CPU quota, late arrivals and rising ACK lag.
To collect the requested paired control within the safe range, restrict
a separate local experiment to three new rates, all below 512/s. Use
192/s as a lighter control, 320/s and 448/s between the last apparently
clean rate and first dispatch failure. Run both ascending and descending
for both layouts in ABBA order. Keep all other gates, startup admission,
resource protection and binaries unchanged. Do not extend this control
or retry on pressure. Apply the same audit, drift and comparison checks
only within this control.
