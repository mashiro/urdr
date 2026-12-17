# One 512/s pair on the same three Spot machines

Both 40-second windows delivered **20,475 successes before the cutoff
(511.875/s, 99.9756%)**. Only the two-owner block qualified. The three-owner
block had one missed warm-up slot and active rebalancing at the 10 s sample.
Neither a sustained capacity multiplier nor the first bottleneck is known.
The controller exited with the expected placement rejection after saving
both blocks, the original receiver database and verified teardown.

## Fixed conditions and results

[Registered order and rules](PRECOMMIT.md) were applied to cd04ed4 on
2026-12-15. Three c7i.xlarge Spot hosts had 4 vCPU, 8 GiB and 50 GB medium
SSD each. Ubuntu 24.04 containers ran the same mise daemons on both sides.
All ranks retained transaction, coordinator, log, Collector and sampler.
Rank 1 owned Storage, the writer App, proxy, Gateway, subscriber, PostgreSQL
and audit. Rank 2 owned Storage, k6 and otelop. Only rank 0 changed Storage
membership. The three-owner phase came first, followed by full shutdown
checks and a fresh two-owner generation. Both used double ssd-2, three logs,
65,536 seed records and the same uniform 512/s k6 AddItem schedule.

| Observation | B (3 owners) | A (2 owners) |
|---|---:|---:|
| Start UTC | 03:05:53.832 | 03:09:23.576 |
| Warm-up sent / offered in 10 s | 5,119 / 5,120 | 5,120 / 5,120 |
| Scored sent / offered | 20,480 / 20,480 | 20,480 / 20,480 |
| In window / eventually successful | 20,475 / 20,480 | 20,475 / 20,480 |
| Scored unsent / errors / unknown | 0 / 0 / 0 | 0 / 0 / 0 |
| p95 / p99 ms | 18.375 / 26.843 | 18.906 / 27.109 |
| Four bin-local success rates per second | 511.6, 511.5, 511.5, 511.5 | 511.4, 511.4, 511.5, 511.5 |
| Mean ACK backlog in each bin | 352.9, 352.6, 356.9, 351.2 | 353.2, 361.1, 365.7, 354.5 |
| Peak / drain seconds | 383 / 1.0433 | 387 / 1.0439 |
| Confirmed = SQL receipts = final ACKs | 91,135 | 91,136 |
| SQL units | 182,270 | 182,272 |
| Lost / invalid / unconfirmed outcomes | 0 / 0 / 0 | 0 / 0 / 0 |
| In-flight bytes at 10, 30, 49 s | 2,000,000 / 0 / 0 | 0 / 0 / 0 |
| Decision | Rejected | Pass at this rate |

The five pending replies per scored window completed after its end.
Each 10-second bin has its own deadline. Bin-local counts do not add up to
the 40-second count. Both backlogs had 40 samples without a growing trend.
Both sides independently reached zero before and after the full audit.
The one late warm-up dispatch in B explains the one-record difference.
See B (`earlythree.log`), A (`earlytwo.log`) and window data (`windows.json`).

### Real placement and load

Before and after load, 128 keys per family (head, history, outcome) mapped
to two distinct replicas per key. The union covered the intended owners.
B reached 18 partitions with zero in flight at admission, then rebalanced
at the start of scoring. A had 16 partitions. All six status samples
showed full replication. These are per-server deltas from 10 to 49 s.
Migration may contribute to B counters.

| Phase / rank | Bytes stored at 49 s | Bytes queried | Mutation bytes | Queries | Mutations |
|---|---:|---:|---:|---:|---:|
| B / 0 | 27,555,249 | 8,358,808 | 8,566,077 | 124,021 | 73,469 |
| B / 1 | 34,831,500 | 7,770,280 | 10,241,121 | 165,032 | 89,610 |
| B / 2 | 27,391,999 | 7,761,623 | 7,351,927 | 126,152 | 50,848 |
| A / 1 | 45,183,749 | 9,907,837 | 12,960,625 | 208,025 | 106,216 |
| A / 2 | 45,183,749 | 9,530,714 | 12,960,905 | 204,227 | 106,217 |

### Shared resources

Intervals (`intervals.jsonl`) contain 40 samples per rank in each scored
window covering about 39 seconds between endpoints. Host-visible CPU busy
excludes idle and I/O wait. Process ticks measure cores in the container
PID namespace. The host-visible disk busy time is not service utilization.

| Phase / rank | CPU busy % | CPU pressure % | Disk busy % | Transaction / Storage cores | Other cores |
|---|---:|---:|---:|---|---|
| B / 0 | 11.86 | 0.94 | 92.91 | 0.153 / 0.091 | Collector 0.004 |
| B / 1 | 58.51 | 20.39 | 86.01 | 0.310 / 0.176 | App 0.298, proxy 0.410, Gateway 0.752, SQL 0.047, subscriber 0.062 |
| B / 2 | 16.42 | 2.66 | 91.49 | 0.170 / 0.105 | k6 0.221, otelop 0.056 |
| A / 0 | 10.25 | 0.73 | 93.04 | 0.146 / absent | Collector 0.004 |
| A / 1 | 58.78 | 20.59 | 85.38 | 0.313 / 0.193 | App 0.301, proxy 0.411, Gateway 0.743, SQL 0.049, subscriber 0.064 |
| A / 2 | 16.33 | 3.09 | 91.14 | 0.123 / 0.137 | k6 0.220, otelop 0.062 |

Rank 1 had the highest CPU pressure. Busy disks and colocated work can
confound attribution. FDB reported workload-limited at all six samples.
There was no overload sweep or reverse repeat. At the prior 244 s launch
time, six setups, placement waits and the minimum 14 load stages would
already exceed 22 minutes before control and audits. The pair was closed
immediately to preserve the original database. No second allocation.

## Original telemetry and teardown

The read-only results (`observed.txt`) come from one 11,546,624-byte
otelop database shared across the two blocks, with no WAL. Encrypted export
completed and the file hash was unchanged after opening. It contains
327 sampled traces / 3,606 spans in B and 347 / 3,811 in A across writer,
proxy, Gateway and subscriber. The 187,271 metric points include all three
host Collectors (21 metrics and 6,600 points each per scored window).
Cumulative k6 requests, writer commands and events applied agree at
25,599 for B and 25,600 for A, including warm-up. B also recorded one
unsent slot. These sampled traces are independent of full SQL validation.

SkyPilot selected eu-west-3a after two capacity misses within one request.
The first sky.launch in requests.json is the dry run. The second is the sole provisioning request.
The launch (`launch-excerpt.log`) began at 12:00:21.784 JST. The dry run
selected 3c at USD 0.0212 per node-hour. The actual 3a rate was 0.0318,
or 0.07770 for 30 minutes including the 0.02 per node-hour allowance.
Targeted down began at 12:13:52.976. The local 25 s wait expired, then
API history (`requests.json`) showed success. Verification (`verified`)
at 12:14:24.882 found TERMINATED, 843.1 seconds after the request.
A second global refresh found zero active clusters (`active-after.json`).
Billed-time estimate for 836 seconds was USD 0.022154 compute plus
0.013933 allowance, 0.036087 total. Five-group total (`cost.json`)
was 0.072299 and the rolling day 0.246467 across 18 terminated rows.
Transfer, tax and any charges absent from SkyPilot remain unknown.

## Restoration

The private directory is ~/.local/share/urdr/load-tests/urdr-width-1797303594.
It holds the original DB and the unredacted run in evidence/. The same
bytes remain under .local/paired.HlYuXy/.local/urdr-width-1797303594/
in this worktree. Keep the private files off Git. The tracked logs use
documentation addresses by rank and retain only the FDB fields needed
to verify placement. Process samples are gzip compressed.

From experiments/foundationdbcart, verify without a network connection.

```sh
r="$PWD/raw/paired-512"
p="$HOME/.local/share/urdr/load-tests/urdr-width-1797303594"
(cd "$r" && shasum -a 256 -c MANIFEST.sha256)
(cd "$p/evidence" && shasum -a 256 -c "$r/private.sha256")
(cd "$p" && shasum -a 256 -c "$r/original.sha256")
duckdb -readonly -no-agent -init /dev/null "$p/otelop.duckdb" < "$r/check.sql" | diff - "$r/observed.txt"
python3 -B capacity_report.py "$p/evidence" --intervals | diff - "$r/intervals.jsonl"
python3 -B - <<'PY'
from pathlib import Path
from capacity_cli import audit, check_placement
p=Path('raw/paired-512')
for phase in ('earlythree','earlytwo'):
    print(phase, 'first rejected rate', audit((p/(phase+'.log')).read_text(),[512]))
    try:
        check_placement(p,phase)
    except ValueError as error:
        print(phase,error)
        assert phase=='earlythree'
    else:
        assert phase=='earlytwo'
PY
```

For reproduction under a future authorization, use the cd04ed4 checkout
and its [staging procedure](../../CAPACITY_DAEMONS.md). In a private copy
set common_rate to 512 and restrict blocks to earlythree and earlytwo
in that order. Stage the identical capacity.py in .local/bundle. Verify
all 15 hashes (`bundle.sha256`). Use the existing CLI plan, budget checks
and supervised launch. Do not reuse this launch name or expired clock.
