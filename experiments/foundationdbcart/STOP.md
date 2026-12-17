# Why the evacuated FDB container exited 137

The [previous live drain](DRAIN.md) used a normal Docker stop with an
explicit ten-second timeout. Its exit record (`raw/drain/db4-state.log`)
shows 137 without an OOM kill. It had no signal trace. Two fresh
singletons isolate the process launch from placement and evacuation.

## Launch and signal evidence

[run.py](run.py) starts the cached arm64 `urdr-fdb748` image
(`b2c50fa27daf`, no entrypoint or custom stop signal) with
`sh -ec`. The shell writes the local cluster file then already uses
`exec fdbserver`. There is no shell left to swallow SIGTERM.
Each trial used the same singleton SSD setup, memory settings, fresh
volume, internal network and ordinary `docker stop NAME`. These are
disposable singleton shutdowns, never individual removal from a live
replicated cluster.

|Launch|PID 1|FDB PID / parent|Docker signal events|Stop wall time|Exit|
|---|---|---|---|---:|---:|
|Original (`raw/stop/direct.log`)|fdbserver|1 / 0|15 then 9|3.143 s|137|
|With init (`raw/stop/init.log`)|docker-init|6 / 1|15|0.122 s|143|

The server's Linux signal masks in both runs were zero for blocked and
ignored signals and `0000000104000ce8` for caught signals. Bit 14
(`0x4000`, signal 15) is clear. SIGTERM has no installed handler.
A Linux PID namespace's init process is protected from ordinary default
termination signals. The zero ignored mask alone does not show that
PID 1 can be terminated by TERM. Docker recorded signal 15 followed
3.007 s later by signal 9 on this engine with its default stop settings.
This reproduces 137 (128 + 9) and explains the previous timeout without
requiring a stuck shell, an OOM kill or an unfinished FDB evacuation.
The exact sequence of the earlier trial remains inferred.

With `--init`, docker-init handles forwarding and fdbserver is an
ordinary child subject to default TERM termination. Exit 143 (128 + 15)
is consistent with that path. Docker events observe signals sent to
the container, not a syscall trace inside init. Neither a successful
Docker command nor 143 proves graceful database shutdown or exit zero.
The improvement sought here is avoiding timeout escalation after
confirmed evacuation. Do not remap 143 to zero.

## Reproduce offline

From this directory use the [cached prerequisites](ONLINE_REBALANCE.md#local-reproduction)
and local Unix Docker socket. Keep at least 12 GiB free with extra
build headroom. Check VM pressure before starting. The runner guards
at 512 MiB available memory and 10% full memory PSI avg10 during
sampling. The probes capture memory before each stop. Use Python
without optimization. No new images or dependency downloads are needed.

```sh
docker image inspect urdr-fdb748 --format '{{.Id}} {{json .Config.Entrypoint}} {{json .Config.StopSignal}}'
python3 -B -m unittest stop_test drain_test partitioned_test online_test durable_audit_test
python3 -B -u stop_probe.py direct
python3 -B -u stop_probe.py init
```

Each probe creates its own cluster and removes it after inspection.
The original paired probes inserted the init flag at Docker launch.
The committed probe uses the equivalent explicit setup option. Retained
events are limited to stop, kill and die on each container ID. Docker
names its signal events `kill` even for the TERM sent by ordinary stop.

For one live check use a fresh worktree and the [previous workload
and safety gates](DRAIN.md). The build uses network none. Containers
use internal bridges, no published ports and no pulls.

```sh
BUF_DISABLE_VERSION_CHECK=1 bash local-build.sh --gateway
build=$(echo .local/windows-*)
log=$(mktemp .local/stop-XXXXXXXX)
python3 -B -u drain.py "$build" 4 >"$log" 2>&1
python3 -B drain_report.py "$log"
grep -E '^(state |seconds |[0-9]+ (kill|die|stop) )' "$log"
```

Only the drain harness opts in to init for FDB servers by default.
The [probe helper](stop_probe.py) records the process tree, raw
container state, elapsed stop time and recent Docker events. The
ten-second live stop timeout is unchanged. Failure to obtain a
populated db4 or positive exclusion and placement evidence prevents
individual removal. Whole-sandbox teardown uses normal stops before
removing containers and volumes.

## One live repetition

Captured evidence (`raw/stop/live.log`). The four-process cluster
started in double SSD-2 mode with only db1 through db3 coordinating.
The same 36,864-event seed yielded seven partitions. At readiness db4
held 80.712 MB and seven of ten sampled replica pairs included it.
These covered two history keys, one head, one decision and three
feed keys. A sampled pair does not represent a distinct partition.

|Seconds from load start|Evidence|
|---:|---|
|19.13|Probe AddItem through App 0 returned version 2|
|20.006|Ordinary blocking exclusion requested for db4 only|
|22.28|Commit proxy gone from db4|
|34.22|Only storage remained on db4|
|58.20|Healing with 42,185,920 bytes in flight|
|62.54|db4 had no roles, data still moving|
|70.36|CLI exit 0 and explicit safe removal for the exact address|
|74.27|Third consecutive healthy, fully replicated sample with empty queues|
|75.90|All ten keys reread with two distinct surviving owners, stop requested|
|76.16|Stop and inspection complete|
|82.19|Three processes visible|

The seven affected pairs became four db1/db3, two db1/db2 and one
db2/db3. The other three pairs were unchanged. Role loss alone at
62.54 s would have been premature. The init process was PID 1 and
fdbserver PID 7 with parent 1. Ordinary stop took 0.206 s. The
container exited 143 with OOMKilled false and only signal 15 recorded.
This confirms TERM termination after a safe planned drain on this
image. It does not test failure recovery or prove an internal flush.

### Workload and audit

|Load window (s)|Starts / missed|Adds/s|AddItem p95 / p99 ms|Start lag p99 ms|Max success gap ms|
|---|---:|---:|---:|---:|---:|
|0–20|1,200 / 0|60|19.22 / 40.61|2.67|51|
|20–160|8,400 / 0|60|25.11 / 73.32|3.67|280|
|160–200|2,400 / 0|60|14.56 / 26.31|4.67|84|

All 12,000 cycles completed without dropped iterations, HTTP errors or
failed checks. The longest gap ran from 20.609 to 20.889 s shortly
after exclusion began. Sixteen successes occurred during stop and
inspection with a maximum gap of 27 ms. The mixed middle window
includes settled traffic. Different placement, VM contention and one
run preclude attributing any request latency difference to init.
All load samples reported full replication. Minimum sampled VM
available memory was 1,699 MiB and free host space was 23,412 MiB.

After another add through App 1 returned version 3, replay through
App 1 returned the original version 2 response and token. Both Apps
read two units and SQL held exactly two retry receipts for two units.
Apps and gateway retained their original IDs and start times. The
64-partition audit matched 50,083 events across 5,313 streams and
44,770 units with zero rejections and 226,563,301 scratch bytes.
The gateway also counted 50,083 events. This check covers the tested
post-load snapshot. It cannot establish atomicity across FDB and SQL.

Run `python3 -B drain_report.py raw/stop/live.log` to verify retained
evidence. All 26 focused tests passed. The full repository check was
outside the offline constraint because it can install console packages
and start other database services. All trial resources were removed.
