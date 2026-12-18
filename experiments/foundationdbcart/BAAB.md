# Three-holder-first Spot run, 2026-12-15 JST

> Historical record. For offline replay, use the recorded revision or
> `34d20af` for retired scripts. For new runs see [Fleet and SSM](../../tools/fleet/CAPACITY_FLEET.md).


**The three real holders delivered 511.875 in-window successes/s at
512/s offered. The first failed rate was 1,024/s.** This is a single
ascending observation. The block failed the predeclared no-movement
check at higher rates. The controller stopped before the two-holder
block. No repeated capacity, matched ratio or scale-out verdict follows.
The [earlier two-holder screen](CLI_RETURN.md) used different machines
and cannot serve as the comparison.

## Results

The [preregistered order](raw/baab/PLAN.md) put the three-holder screen
and ascending sweep first, ahead of the two-holder screen, its ascending
and descending sweeps and the final three-holder repeat. Three c6a.xlarge
Spot hosts each had four vCPUs, 8 GiB and a 50 GB medium disk. Rank 0
ran the actual cart App, proxy, Gateway, load source, PostgreSQL 19 and
SQL subscriber. Each rank ran a transaction and storage process.
FoundationDB 7.4.8 used double SSD, three logs and three coordinators.
The initial screen (`raw/baab/earlythree.log.gz`) qualified independently.
The ascending block (`raw/baab/threea.log.gz`) used a new database and seed.
Each rate had a 10 s warmup and a 40 s measured window.

| Offer/s | In-window / offered | Success/s | p95 / p99 ms | Busy / late unsent | Errors | Pending at cutoff | Driver criteria |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| 64 | 2,560 / 2,560 | 64.000 | 12.191 / 14.159 | 0 / 0 | 0 | 0 | Pass |
| 256 | 10,239 / 10,240 | 255.975 | 14.392 / 24.152 | 0 / 0 | 0 | 1 | Pass |
| 512 | 20,475 / 20,480 | 511.875 | 25.315 / 35.247 | 0 / 0 | 0 | 5 | Pass |
| 1,024 | 10,013 / 40,960 | 250.325 | 2,853.326 / 2,965.037 | 8,898 / 0 | 20,555 | 2,042 | Fail |
| 2,048 | 9,307 / 81,920 | 232.675 | 2,850.319 / 2,964.330 | 50,372 / 10 | 20,911 | 2,048 | Fail |

Total successful responses for these cohorts including later completions
were 2,560, 10,240, 20,480, 11,507 and 10,627. Pending is a point-in-time
count and overlaps eventual outcomes. At both failed rates the 2,048
outstanding limit prevented dispatch and the ACK backlog grew persistently.

| Offer/s | Mean ACK backlog per ten seconds | Peak | Drain ms |
| ---: | --- | ---: | ---: |
| 64 | 3.9 / 2.9 / 2.1 / 1.9 | 14 | 208.03 |
| 256 | 169.4 / 175.1 / 176.5 / 131.2 | 210 | 616.70 |
| 512 | 423.7 / 540.2 / 438.9 / 448.7 | 639 | 822.68 |
| 1,024 | 4,668 / 6,879.1 / 9,257.6 / 10,985.3 | 11,968 | 9,566.96 |
| 2,048 | 3,443.6 / 5,955.1 / 8,007.6 / 9,800.3 | 10,499 | 9,692.71 |

The screen reconciled 68,736 carts and receipts, 137,472 units and all
ACKs. The ascending block scheduled 192,000 commands including warmups.
68,585 succeeded, 72,213 went unsent and 51,202 returned errors.
The 65,536 seed carts plus successes gave 134,121 confirmed effects.
Of the errors, 49,650 had no persisted effect and **1,552 persisted
without a successful reply**. These remain errors. The indexed audit
found zero lost confirmed effects and zero invalid effects. The FDB
committed and acked counts were 135,673 both before and after the
audit, matching 135,673 SQL receipts and 271,346 units. These are
whole-block counts. They cannot attribute the 1,552 to individual rates.

## Placement and first observed limit

Both blocks passed initial placement on the sixth sample after movement
settled. The three holders covered all sampled key families with two
copies per key. The sweep sampled 128 keys per family before and 53
confirmed entries per family afterward. Across its 12 status snapshots
the connection, generation, process set and storage IDs stayed constant.
All three holders served traffic in every window. The following FDB
counters include background activity from seconds 10 to 49.

| Offer/s | Rank 0 read / mutation B | Rank 1 read / mutation B | Rank 2 read / mutation B | In-flight MB at 10 / 30 / 49 s |
| ---: | ---: | ---: | ---: | ---: |
| 64 | 6,859,419 / 1,864,018 | 3,117,124 / 1,819,807 | 1,266,903 / 988,483 | 0 / 0 / 0 |
| 256 | 3,693,195 / 4,648,300 | 2,640,405 / 3,945,830 | 7,499,892 / 4,500,467 | 0 / 0 / 0 |
| 512 | 4,876,958 / 9,725,177 | 4,505,671 / 7,875,808 | 8,529,209 / 8,038,605 | 0 / 0 / 0 |
| 1,024 | 2,062,447 / 4,770,198 | 1,476,861 / 4,260,705 | 5,777,065 / 3,918,657 | 0 / 2 / 0 |
| 2,048 | 3,236,601 / 4,577,098 | 7,435,402 / 4,339,471 | 2,851,439 / 3,952,557 | 0 / 2 / 2 |

The database stayed healthy and fully replicated. Partitions increased
from 15 to 28 and dense boundaries from 14 to 27. The failure (`raw/baab/failure.log`)
was the fixed zero-in-flight check inside topology verification after
the full audit. The driver emitted its results before that check. The
controller independently rejected the same snapshots. No release to A
occurred. Worker exit codes 137 followed job cleanup.

Machine snapshots (`raw/baab/measurements.json`) show rank 0 at 78.1–91.1%
CPU at 512/s and 96.2–99.3% at 1,024/s and above. The two other ranks
were at most 12.5% at the failed offers. The first visible constraint is
consistent with contention on the shared rank and the driver reaching
its outstanding limit. Repartitioning coincided with overload. FDB's QoS
label was workload throughout. Sweep per-process monitor dumps were
unavailable because release never happened. These observations cannot
isolate a single saturated process or prove a storage ceiling.
The JSON field `pass` is the per-rate driver result. The separate
`placement_gate` applies to the whole block.

## Lifecycle and cost

The public CLI (`raw/baab/requests.json`) made a dry run and one real
request with no location restriction. SkyPilot selected ap-south-1b.
The alternate type avoided the last unavailable c7i pool. There was
no active group (`raw/baab/initial-status.json`) before launch.
The guard (`raw/baab/guard.log`) armed at 02:47:56.493 JST and the launch
request was recorded at 02:47:58.108. The controller initiated targeted
down at 02:58:30.921 and confirmed TERMINATED (`raw/baab/verified`)
and absence (`raw/baab/removed.json`) at 02:58:48.787. Elapsed time to
confirmation was 652.29 s within the 1,800 s limit. No further launch.

The estimate (`raw/baab/dry.log`) reserved USD 0.1803 including extras.
643 billed-estimate seconds at USD 0.0486 per node-hour give 0.0260415
compute plus 0.0107167 at the 0.02 per node-hour ancillary allowance.
The increment was **USD 0.0367582**. The rolling 24-hour estimate rose
from 0.137410 (`raw/baab/cost.summary.json`) to
0.174168 (`raw/baab/after.summary.json`). This excludes unreported usage,
transfer and tax.

## Restore offline

The run copy used ed8d4eb plus [the recorded diff](raw/baab/order.diff).
The two binaries were unchanged. The rank-order test failed before
reordering and passed afterward (`raw/baab/order-test.log`). The public
controller and a separate follow stream yielded 27 complete artifacts
with byte-for-byte agreement. Original digests (`raw/baab/frame-digests.json`)
refer to the private originals in ignored `.local/baab.WkMo2G`.
The manifest below covers the sanitized copies with documentation IPs
by rank and normalized home paths. No live database remains. From the
experiment directory at this commit, use the following without SkyPilot.

```bash
set -euo pipefail
a=$PWD/raw/baab
(cd "$a" && shasum -a 256 -c SHA256SUMS)
copy=$(mktemp -d)
cp capacity{,_cli,_report,_test}.py capacity.yaml "$copy/"
cd "$copy"
patch -p1 < "$a/order.diff"
python3 -IBS - "$a" <<'PY'
from pathlib import Path
import sys, gzip, json, shutil
sys.path.insert(0, str(Path.cwd()))
import capacity as c, capacity_cli as cli, capacity_report as report
a = Path(sys.argv[1])
p = Path('records')
p.mkdir()
shutil.copyfile(a/'stop', p/'stop')
for f in a.glob('*.gz'):
    (p/f.stem).write_bytes(gzip.decompress(f.read_bytes()))
cli.check_placement(p, 'earlythree')
for phase, rates in [('earlythree', [64]), ('threea', c.rates)]:
    log = (p/(phase+'.log')).read_text()
    print(phase, 'first rejected offer', cli.audit(log, rates))
    for row in c.stages(log):
        print(row['rate'], row['measure']['Rate'], report.placement(row['status']),
              [s['data']['moving_data']['in_flight_bytes'] for s in row['status']])
try:
    cli.check_placement(p, 'threea')
except ValueError as error:
    assert str(error) == 'unexpected generation or unhealthy database'
else:
    raise AssertionError('unexpected placement credit')
PY
```
