# Offline review of pool 2 on 2026-12-14

> Historical record. For offline replay, use the recorded revision or
> `34d20af` for retired scripts. For new runs see [Fleet and SSM](../../tools/fleet/CAPACITY_FLEET.md).


**A single unsuccessful observation sent the supervisor into cleanup.
The cause of that observation failure and the physical termination are
unresolved.** The saved SkyPilot accounting event points to our cleanup
request. Its own log says the cluster was already terminated. Neither
record proves which action removed the machines. The evidence does
not establish a Spot interruption or an expired idle timer.

## Evidence and order

Use the supervisor output (`raw/capacity/continued/cloud/pool2.log`),
partial driver log (`raw/capacity/continued/cloud/twoa.log.gz`) and
selected SkyPilot records (`raw/capacity/continued/cloud/lifecycle-fields.json`).
The last file retains only relevant fields from the local API request
history, the down request log and status refresh daemon. Serialized
request fields were inspected as literal pickle opcodes without
executing them. User and machine identifiers were removed. Times
below are JST on December 14. The remote driver's clock was not
independently synchronized with the supervisor for this review.

| Time | Evidence |
| --- | --- |
| 23:16:16.753 | Actual launch request after planning. Three c6i.xlarge Spot nodes in us-east-2b. |
| 23:17:35.101 | Launch returned job 1. The supervisor began block A at 23:17:45.506. |
| 23:17:54.130 | Refresher saw all three UP and no external failures. |
| 23:18:47.436 | Second healthy placement check. Two copies of 32,254,000 bytes. |
| 23:18:50.062 | Remote driver started 64/s. |
| 23:18:59.945 | Refresher again saw all three UP and no external failures. |
| 23:19:15.262 | First wait command returned STAGE 64. A subsequent log copy saved driver progress through 25.003 s. |
| By 23:19:39.245 | The next wait command returned nonzero with no stdout or stderr. The supervisor printed down from finally, 202.49 s after launch. |
| 23:19:40.248–40.469 | Status returned UP, autostop 85 and to_down true, with refresh NONE. This cached answer cannot prove live health. |
| 23:19:40.598–42.011 | The name-scoped down request 1e81a6b6 reported already terminated and skipped. |
| 23:19:41 | Accounting interval ended inside that same request. Cost history identifies its full request ID as the user termination event. |
| 23:19:43.116 and 23:19:52.492 | Two empty status results. Accounting then reported 204 seconds and USD 0.012937 for this group. |

The API server log shows no earlier down, stop, cancellation or exec
submission in this interval. There is no saved provider interruption
notice, remote monitor exit status, driver completion marker, terminal
job state or fresh three-machine status between the lost read and
cleanup. The original exception's zero was **rank 0**. The old runner
discarded the nonzero exit code. Treating the down log alone as proof
that the cluster vanished before cleanup would overstate the evidence.

## Timers and ownership

The submitted job ran `timeout 4950 bash capacity-node.sh setup`.
After setup, each rank replaced the shell with the foreground Python
host monitor. The benchmark itself ran over cached SkyPilot command
runners with detached processes. Those commands did not submit
additional SkyPilot jobs. A running monitor is not a record of driver
health. There is no evidence those commands reset any idle timer.

The request contained 85 minutes, down true and wait_for none. Even
counting from launch with no idle resets, 202.49 seconds cannot exhaust
85 minutes. Neither the 82.5 minute remote timeout, 25 minute driver
timeout nor the former 90 minute local alarm was due. The 180 s budget
sample was USD 0.6253 versus the USD 2.50 stop. The failed command
normally waited up to 25 seconds inside a 60 second runner timeout.
Less than 24 seconds separate the prior successful poll and cleanup,
including copying the log. No configured runner timeout is shown
expiring. A lower-level connection failure is possible but unverified.
The traceback identifies observation failure as the trigger for exiting
the trial. It says nothing about driver success or failure.

## Changes for a future authorized comparison

* A short read retrieves the completion marker and driver log together.
  Wait locally five seconds between observations. Record read errors,
  exit code when available and elapsed time. Retry only this read after
  two seconds, at most three consecutive attempts with 15 s per call.
  Keep the last successful snapshot via atomic replacement. An actual
  driver exit remains visible, including nonzero exits. A persistent
  outage propagates to the existing name-scoped cleanup and absence
  check. Signals bypass the retry loop. No workload or allocation retry.
* Keep the fixed remote timeout and autodown backstop independent of
  assumptions about tracked jobs. The local alarm now runs at 78 minutes
  from submission, before both. The budget watchdog and finally cleanup
  remain active. The deadline is a hard abort even during a run.
* On exactly one group, first collect earlytwo and earlythree in fresh
  databases with the same 65,536 seeded carts, placement checks, 64/s
  schedule, 10 s warmup, 40 s measurement, drain and full audit each.
  Preserve each log, monitor and status evidence locally. Check DURABLE,
  driver exit, replication, ownership, ACK and receipts before crediting
  either screen. No overlap between the two arms. The previous timing
  suggests about 2 minutes per arm after setup, subject to settlement
  and audit. This cannot guarantee a pair within a 204 s lifetime.
* Then run the original fresh ABBA blocks. Early observations cannot
  select a boundary, replace a failed block or count as a repeated
  capacity result. All [original acceptance gates](CAPACITY.md) remain.
  No new execution or allocation is authorized here.

## On-demand arithmetic

Only Spot prices appear in this run's saved logs and harness. The
USD 0.23 display is consistent with a **fleet** rate of USD 0.2283/h
from the recorded duration and cost. It cannot price on-demand nodes.
No catalog, network, SDK or cloud lookup was used for this review.

For an on-demand quote p in USD per node-hour, keep the original 90
minute conservative allowance, USD 0.05 per node-hour for disk and
address, USD 0.50 overhead, USD 0.03 contingency and USD 0.051825
prior cost rounded up. The total is 0.581825 + 4.5 × (p + 0.05).
The USD 3 cap permits p up to about 0.48737. Staying below the
USD 2.50 watchdog for that entire allowance requires p below about
0.37626. The unchanged USD 1.14/h fleet guard budgets up to USD 0.33
per node-hour, totaling USD 2.291825. Without a saved on-demand quote,
feasibility at the actual price is unknown. The launcher remains Spot only.

## Recheck offline

Run from experiments/foundationdbcart. No workload, SkyPilot import,
API request or provisioning is needed. The simulated tests cover an
empty nonzero read, transport timeout, recovery, persistent loss,
interrupt, driver failure and isolation of the early pair.

```sh
python3 -B -m unittest capacity_lifecycle_test capacity_test capacity_report_test capacity_shared_test triad_test system_hosts_test
gzip -dc raw/capacity/continued/cloud/twoa.log.gz | grep -v '^STATUS ' | tail
```
