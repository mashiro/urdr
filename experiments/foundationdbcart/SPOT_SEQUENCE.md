# Storage width on one Spot group

> Historical record. For offline replay, use the recorded revision or
> `34d20af` for retired scripts. For new runs see [Fleet and SSM](../../tools/fleet/CAPACITY_FLEET.md).


## Fixed before provisioning

Keep the Paris hardware, binary hashes, single-AZ layout, placement
and acceptance gates. Use the existing SkyPilot zone mapping and
c7i.xlarge Spot catalog. Omit the exhausted eu-west-3b. Try each
eligible pool once in ascending price order. Start with eu-west-3c,
eu-west-3a, eu-north-1b, eu-north-1a, eu-north-1c and eu-west-2d.
Use the previous Paris image there and the SkyPilot x86 CPU Ubuntu
image for other regions. Verify each plan and mounts before the real
request. Proceed only after three required together, no instance IDs,
five capacity errors, termination, metadata removal, name-scoped down,
empty status and TERMINATED cost record. Any ambiguity ends allocation.
A successful group is the only group even if its trial fails.

The first actual submission sets one monotonic epoch. All subsequent
planning, cleanup, data transfer and work count against it. The
25-minute work cutoff and 26-minute independent cleanup use the same
epoch, with the remaining time reflected in remote setup and SkyPilot
autodown. The last four minutes are for cleanup only. Never extend
the 30-minute limit. Charge USD 0.02 per node hour in addition to
catalog Spot rates, recheck the rolling day before every submission
and require the conservative day projection to stay below USD 3.
The starting day estimate is USD 0.960781.

Use [the Paris protocol](PARIS.md) for the early audited 64/s A and B
then fresh 256, 512, 1024, 2048/s blocks A and B. At the reverse
decision, if under 550 seconds of work remain, keep the first rejected
rate and its lower neighbor for both reverse blocks. If all passed,
keep 4096 and 2048 instead. Otherwise use all three reverse levels.
Do not credit a partial block or use a low-rate tie as a ceiling.

## Observed result on December 15, 2026 JST

**The comparison is inconclusive.** The only allocated three-host
group lost rank 2 during A. The harness completed A's audit, then
SSH to rank 2 timed out during the block transition. B and the main
ABBA never started. There is no matched ceiling, multiplier, reverse
repeat or first saturation bottleneck. Do not use the interrupted
rate or substitute an earlier single-host run.

The owner changed placement policy after teardown. Both real submissions
below used the earlier AZ pins. There were no subsequent submissions.
The Paris and ordered-pool command entry points now exit before planning
or launching. Any future authorized allocation must leave both region
and AZ selection and failover to SkyPilot's cost optimizer with Spot
required. No manual pool loop, second group, replacement or restart.
The automatic placement path was not exercised here.

### Timeline and cost

Request fields (`raw/spot-sequence/requests.json`) and the
controller log (`raw/spot-sequence/life.log`) record one preliminary
dry run, a dry run before each submission, two actual submissions
with retry-until-up disabled, and the name-scoped cleanup checks.
The configured shape was three c7i.xlarge Spot nodes with 50 GB
medium disks. The first two eligible catalog entries (`raw/spot-sequence/pools.json`)
were the only ones reached.

| Pool and cluster suffix | USD per node hour | Dry run USD per group hour | Result | SkyPilot seconds | Compute USD |
| --- | ---: | ---: | --- | ---: | ---: |
| eu-west-3c 1797261302 | 0.0212 | 0.06 | Zero started | 14 | 0.00024733 |
| eu-west-3a 1797261336 | 0.0309 | 0.10 | Three started | 309 | 0.00818850 |

| Clock | Observation |
| --- | --- |
| 00:15:12.620 | Shared clock armed before the first request. SkyPilot reported five internal capacity errors (`raw/spot-sequence/eu-west-3c/capacity.log`) for the three-together request and removed its metadata. No instance IDs appeared. |
| 00:15:27.961 to 00:15:36.459 | Down found the failed name absent. Status was empty for it and cost reported TERMINATED before proceeding. |
| 00:15:44.618 | Second request submitted. The second guard (`raw/spot-sequence/eu-west-3a/guard.log`) started with 32 s already spent. |
| 00:17:57.327 to 00:19:14.827 | Job 1 returned. Block A began at 00:18:08.095. Two healthy placement checks preceded the 64/s stage. |
| 00:19:20.812 | Last SkyPilot refresh (`raw/spot-sequence/refresh.json`) with all three UP. |
| 00:20:07 | FDB controller timestamp on the final response. Rank 2 coordinator unreachable. The driver had reported a transaction timeout on its progress read at +47 s. |
| 00:20:10.353 | A audit output collected. SSH later failed while stopping rank 2 for the switch to B. |
| 00:20:26.533 | SkyPilot observed two UP and marked the group INIT. The remaining addresses mapped to ranks 0 and 1. |
| 00:20:44.096 to 00:21:02.133 | Immediate cleanup on the SSH exception. Down succeeded, the name was absent at 00:21:00.193 and cost reported TERMINATED. Total elapsed **349.51 s** including cleanup. |

The node disappeared before teardown, far before the work cutoff or
idle timer. The recorded timeouts affect the progress read and SSH.
SkyPilot and FDB corroborate the loss of a worker. Neither records
why the worker disappeared. Spot interruption is possible but unproven.
No automatic recovery, extra group or deadline reset occurred.

Including USD 0.02 per requested node hour for disk and address,
the full half-hour projections were USD 0.0618 and 0.07635 respectively.
Charge even the empty attempt conservatively. The two cost rows add
USD 0.00843583 compute and 0.269167 requested node hours, an estimated
**USD 0.01381917** increment. The rolling day rose from USD 0.96078133
to **USD 0.97460050** (USD 0.67600050 compute plus 14.93 node hours
of extras), below USD 3. These estimates exclude transfer and tax.

### App, persistence and placement

The driver log (`raw/spot-sequence/eu-west-3a/earlytwo.log.gz`)
contains the App → Gateway → FDB double SSD → SQL and ACK observations.
Rank 0 shared the driver, writer, proxy, Gateway, PostgreSQL 19,
subscriber and one FDB transaction process. Ranks 1 and 2 each held
a transaction process and storage. The initial configuration had
three coordinators and three logs. The seed covered 65,536 real carts
over 64 shards, with 960 to 1,087 carts per shard and 32,217,750
stored bytes on each storage rank. Both placement probes reported
10 interior boundaries. For each of head, history and outcome the
128 pre-run and 122 post-run samples named the same pair. A location
mapping alone cannot establish that both copies remained reachable.

| A at 64/s | Offered | In window | Success/s | Errors | p95 ms | p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Warm 10 s | 640 | 640 | 64 | 0 | 11.828 | 12.917 |
| Measured 0–10 s | 640 | 640 | 64 | 0 | 10.957 | 12.663 |
| 10–20 s | 640 | 640 | 64 | 0 | 10.615 | 11.733 |
| 20–30 s | 640 | 640 | 64 | 0 | 10.740 | 11.853 |
| 30–40 s | 640 | 479 | 47.9 | 161 | 2619.070 | 2931.233 |
| Measured 40 s | 2560 | 2399 | 59.975 | 161 | 1134.944 | 2619.070 |

Measured success was 93.71%. No unsent, busy, slow-dispatch or
pending requests. Dispatch p99 was 1.058 ms. ACK backlog averaged
1.2, 1.6, 1.5 and 11.6 in the four bins with 10, 10, 10 and only
5 samples. Peak observed was 45 and drain took 213.345 ms. The
stage fails the unchanged error, goodput, p99 and ACK coverage gates.
Exit zero means the audit ran successfully.

All 68,575 confirmed outcomes (seed, warm and measured) survived.
Two errored calls also persisted and 159 were absent. The audit
found zero invalid outcomes, 68,577 SQL receipts, 137,154 units and
both committed and acknowledged counts at 68,577. The post-run
state cannot establish survival beyond the observation window.

| FDB rank | Read bytes | Mutation bytes | Queries | Mutations |
| --- | ---: | ---: | ---: | ---: |
| 1 | 3,014,079 | 1,238,684 | 91,525 | 8,945 |
| 2 | 2,993,606 | 1,238,686 | 90,802 | 8,945 |

These deltas use only the first two snapshots (+10 and +30 s).
Both show generation 2, two live storage processes, 11 partitions
and no data moving. The +49 s request returned generation 4, only
rank 1 storage and zero further zone failures tolerable. Despite
the healthy data flag, rank 2 was unreachable and log roles had
moved. Counters reset across recovery. The change overlaps the
error burst and precludes a steady capacity diagnosis.

| Rank | Sample span s | CPU busy % | CPU pressure % | Disk busy % | Network MB/s |
| --- | ---: | ---: | ---: | ---: | ---: |
| 0 | 38.200 | 11.561 | 1.506 | 46.872 | 4.466 |
| 1 | 38.151 | 3.813 | 0.295 | 46.271 | 2.889 |

Rank 0 mean cores were Gateway 0.208, proxy 0.071, writer 0.034,
subscriber 0.026, PostgreSQL 0.011, driver 0.018 and transaction
0.047. Rank 1 used 0.076 transaction and 0.049 storage cores.
Rank 2 host counters could not be collected. The available averages
show no CPU ceiling and cannot exclude short stalls.

## Restore and verify offline

The frozen experiment revision is 7ad1f2e. The bundle hashes (`raw/paris/bundle.sha256`)
were checked before launch. This branch contains the evidence and
source. Generated executables, private SkyPilot state and unredacted
logs stay outside Git. The archive strips ANSI and trailing whitespace,
maps rank addresses to 192.0.2.1 through .3, replaces the public
SSH destination and retains selected request fields and refresh
counts without credentials or provider identifiers.

From the repository root at the evidence commit, extract into a fresh directory.

```sh
out=$(mktemp -d)
git archive HEAD:experiments/foundationdbcart | tar -xf - -C "$out"
cd "$out"
python3 -B -m unittest spot_evidence_test spot_sequence_test paris_test \
  capacity_lifecycle_test capacity_test capacity_report_test \
  capacity_shared_test triad_test system_hosts_test
```

The checks replay the lifecycle, costs, placement change and audit
from saved files. No provisioning or workload is needed. Keep the
older full repository check separate. Only offline experiment checks
ran for this continuation following the earlier local pressure stop.
