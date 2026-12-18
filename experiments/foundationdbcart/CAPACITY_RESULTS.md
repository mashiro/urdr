# Storage width continuation, 2026-12-14

> Historical record. For offline replay, use the recorded revision or
> `34d20af` for retired scripts. For new runs see [Fleet and SSM](../../tools/fleet/CAPACITY_FLEET.md).


**No measured independent-host scaling factor.** The three-host Spot
comparison stopped during the first block. See the
[offline lifecycle review](CAPACITY_LIFECYCLE.md) for the cleanup evidence. On the shared Docker VM, CPU
quota and late dispatch already constrained the two-storage-process
run at 512/s. VM memory pressure stopped it in the next step. Neither
run reached a paired boundary, a reverse pair or a block audit. The
[earlier audited loopback fixtures](CAPACITY.md) remain useful for
checking the harness only. No change to storage or product defaults.

## Independent machines

[Allocation gates](CAPACITY.md#continued-allocation-policy-fixed-before-retrying)
were fixed at c7c9634. SkyPilot reconfirmed zero starts for the earlier
us-east-2c request (3 requested together, five capacity failures, no
instance ID, metadata removed, absent, TERMINATED). The new attempts
used the same bundle verified against the committed hashes.

| Pool | Dry run USD | SkyPilot outcome | Seconds | Estimated USD |
| --- | ---: | --- | ---: | ---: |
| 1, c7i.xlarge 2a (`raw/capacity/continued/cloud/pool1.log`) | 0.21 | Five internal capacity failures, no instance IDs, all three required | 11 | 0.00063433 |
| 2, c6i.xlarge 2b (`raw/capacity/continued/cloud/pool2.log`) | 0.23 | Three provisioned, remote command failed during A | 204 | 0.012937 |

After each submission the supervisor ran down only for that name,
checked absence and separately confirmed empty matching status and
TERMINATED via cost-report. With USD 0.038253 prior, cumulative compute
estimate USD 0.05182433. Last conservative elapsed estimate USD 0.63370
including reserves. These are estimates, not billing records. No
replacement, further candidates or direct provider queries.

On pool 2, all three controls held coordinator and log roles. Storage
on ranks 1 and 2 showed 32,254,000 bytes each, healthy double SSD,
two minimum replicas, 12 partitions and zero bytes in flight before
load. The real driver saw 11 dense boundaries and 128 paired samples
per key family. The partial log (`raw/capacity/continued/cloud/twoa.log.gz`)
ends at 25.003 s of the 64/s stage, including ten seconds warmup.
Persisted counters rose from 65,536 to 67,136, ACKs to 67,135.
These totals cannot establish client success, latency, unsent or
receipt agreement. The next command returned nonzero with empty
output. SkyPilot reported the group already terminated during down.
Accounting links termination to the cleanup request. The underlying
cause remains unknown.
No host samples were recovered from this block. The three-storage arm
and reversed pair never ran.

## Separate shared-host screen

Same 65,536 seeded carts and scoped outcomes, real AddItem path and
SQL subscriber. All simulated FDB machines shared the three-CPU limit
with the App, driver, proxy, Gateway and subscriber under amd64
emulation. PostgreSQL ran in a separate container on the same VM.
Only the first A block produced completed windows. All figures below
are diagnostic. In-window success uses every scheduled slot in 40 s.
Latency includes all eventual successes and starts at scheduled time.

| Offered/s | On time / scheduled | % | OK/s | p95 / p99 ms | Dispatch p99 ms | Unsent / errors / pending | ACK peak | Drain ms |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 64 | 2560 / 2560 | 100 | 64 | 13.89 / 22.16 | 1.67 | 0 / 0 / 0 | 7 | 208 |
| 128 | 5120 / 5120 | 100 | 128 | 13.70 / 22.81 | 1.27 | 0 / 0 / 0 | 27 | 208 |
| 256 | 10239 / 10240 | 99.99 | 255.975 | 22.61 / 53.83 | 5.85 | 0 / 0 / 1 | 110 | 207 |
| 512 | 20450 / 20480 | 99.85 | 511.25 | 65.59 / 100.84 | 32.13 | 11 / 0 / 19 | 660 | 665 |

The first three rates passed the timing and backlog screens alone.
At 512/s the warmup missed another 11 slots. All measured misses
were late. Final three 10 s mean backlogs rose from 288.8 to 333.0
to 378.3. At drain, counters and ACKs agreed at 113,514, exactly
65,536 + 48,000 scheduled across four stages minus 22 misses. This
is aggregate agreement only. No per-ID or SQL audit completed.

Mean CPU cores from cumulative process ticks and cgroup counters,
first to last monitor sample inside each measured window (35.5–36.7 s).
Control and storage columns sum the corresponding FDB processes,
including any colocated roles. SQL is outside the three-core budget.
Throttled is the fraction of cgroup periods with throttling.

| Rate | Group | Throttled % | Driver | Writer | Proxy | Gateway | Sub | SQL | Control | Storage | FDB conflicts |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 64 | 1.07 | 0 | .03 | .05 | .08 | .28 | .05 | .02 | .30 | .15 | 0 |
| 128 | 1.70 | 0 | .05 | .10 | .15 | .45 | .08 | .04 | .49 | .25 | 4 |
| 256 | 2.30 | 15.1 | .09 | .17 | .24 | .58 | .10 | .05 | .66 | .33 | 54 |
| 512 | 3.01 | 97.2 | .15 | .31 | .43 | .69 | .09 | .06 | .77 | .42 | 1163 |

The first directly observed constraint was shared CPU. Throttling
appeared at 256/s and was nearly continuous by 512/s as VM CPU some
PSI rose from 8.8% to 24.0%. VM I/O some PSI rose from 3.8% to 5.2%.
Conflicts also rose, so CPU cannot be isolated as the sole cause.
FDB samples at 10, 30 and 49 s all reported healthy double, 17
partitions, no in-flight movement and workload-limited QoS. The two
storage roles both served reads and writes. At 512/s the first-to-last
snapshot deltas for ranks 1 and 2 were 9.21 and 8.98 MB queried and
11.44 and 11.43 MB mutated. Background operations contribute to these
counts and conflicts. This gives no evidence of a storage ceiling.

At 1024/s backlog reached 3,926 within 12.3 s and the last saved sample
at 15 s had 3,922 pending. The VM full memory PSI avg10 guard stopped
execution at 5.36%, about 20 s into this step. The 79 runtime samples
had at least 1,604,480 KiB VM memory available, 46% host memory free
and over 30 GiB free on both disks. Monitor gaps reached 7.78 s under
load. The original campaign was never resumed. A separate lower-rate
control planned at df7953c for 192, 320 and 448/s failed admission at
5.29% VM full memory PSI before starting any load, so none of its
stages ran. Do not retry either stopped experiment.

## Offline verification and restoration

Restore 5905b60's descendant at the saved verdict branch with
`git worktree add --detach NEW_PATH mashiro/urdr-fdb-scale-verdict`.
From experiments/foundationdbcart use the committed gzip files.
The cloud archive replaces private IPs with 192.0.2.1–3 by rank,
strips ANSI color, trims trailing spaces and shortens the checkout
path. The shared archive retains the monitor, startup snapshots,
setup and partial driver output. No user checkout or credentials
are needed for offline replay.

```sh
python3 -B -m unittest capacity_test capacity_report_test capacity_shared_test triad_test system_hosts_test
python3 -B capacity_report.py raw/capacity/continued/shared --partial
gzip -dc raw/capacity/continued/shared/{shared,bounded}.monitor.gz | tail -15
gzip -dc raw/capacity/continued/cloud/twoa.log.gz | grep -v '^STATUS '
```

In the reducer, pass refers only to the timing and backlog screen.
All four rows have qualified=false and block_audit=null. The earlier
repository check passed before the continuation. This continuation
ran targeted offline tests and shell syntax checks only. No further
heavy checks following the pressure stop.

For provenance, the original shared invocation was
`python3 -B lock.py python3 -Bu capacity_shared.py .local/shared`
with stdout and stderr redirected to .local/shared.monitor. The
separate admission used .local/bounded and --bounded. Both require
the existing LOAD_LOCK and the cached inputs in [CAPACITY](CAPACITY.md).
The actual SkyPilot submissions used CAPACITY_POOL=1 then 2, fresh
names in .local/cluster1 and .local/cluster2, and the documented
local SkyPilot Python command with --launch. The group authorization
is spent. No additional provisioning is part of replay.
