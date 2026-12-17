# Split local smoke admission

## Decision before implementation on ed8075e

The previous attempt (`raw/system-base-03c0f1a.log`) stopped before build.
The 2 GiB container and 512 MiB SQL service would have overlapped, so
the 1 GiB reserve required 3,670,016 KiB available. The observed
3,381,040 KiB does not qualify that layout. Keep the normal launcher
unchanged by default. Only base and kill-gateway can opt into separation.

[dense.sh](dense.sh) already runs the [functional fixture](DENSE.md)
with 1,536 MiB including a 960 MiB FDB process, two CPUs, and a separate
512 MiB PostgreSQL 19 server on one CPU. The new driver uses the same
FDB flags and one or two Gateway children, one writer and one subscriber.
At most eight requests are outstanding and there are at most 96 slots.
The 576 MiB above the FDB process limit is for the driver, Go children,
native clients, kernel charges and filesystem cache. The server setting
alone is not a bound on the entire group.

| Prior cgroup memory.current maxima, bytes | Before SQL | With SQL, shared | SQL |
|---|---:|---:|---:|
| Campaign (`raw/profile-campaign.monitor`) | 291799040 | 238768128 | 141819904 |
| Batch smoke (`raw/profile-batch-smoke.monitor`) | 287088640 | 166027264 | 88739840 |
| Variance (`raw/profile-variance.monitor`) | 341352448 | 402812928 | 202342400 |

For each hostKiB block read the number after VM disk, then the optional
number before usage_usec for SQL. These are sampled peaks. Build cache
state and process layouts differed. Keep the full 2 GiB cold build limit.
Do not infer workload capacity or guaranteed memory consumption.

## Frozen procedure

Acquire the existing shared lock through both phases and cleanup. Admit
the isolated compiler for 2,048 MiB without SQL, build the stock binary
and test binary with cached modules only, remove the compiler, then run
a new full admission for 1,536 + 512 MiB. Both phases require at least
3,145,728 KiB available before starting work. Do not add FDB a second
time or sum non-overlapping phases. Preserve the 1 GiB running reserve,
15% host memory, 15 GiB initial and 13 GiB monitored disk thresholds on
both systems, 60 s under 1% full PSI avg10 within ten minutes, 5% stop,
and four-second monitor gap abort. No retries after a failed gate,
pressure, OOM or trial failure. Record cgroup memory peaks and OOM events.
Network none, pull never, disposable outputs and SQL socket only.
Run base once and require a clean audit and no misses before separately
admitting kill-gateway once. Keep every failure and late completion.

## Reproduction

From this experiment directory select the existing shared LOAD_LOCK and
the cached local Docker Desktop installation specified in [SYSTEM](SYSTEM.md).
The launcher takes the lock itself. Use the split flag for one arm at a
time under separate admission. The second arm requires a passing base
and its own complete admission. No capacity or independent host mode
can select this path.

```sh
test -f "$LOAD_LOCK"
python3 -B -u system_eval.py --split-smoke base
```

For the separate fault arm substitute kill-gateway for base. Build and
execution both disable additional swap by setting the combined limit
equal to the memory limit. The runtime mounts the output read-only.
Check memory.max and memory.peak in bytes and the cumulative oom and
oom_kill counters. After each stage inspect the logged IDs for removal.
The red tests (`raw/light-red.log`) and seven passing tests (`raw/light-tests.log`)
cover scope, limits, command selection, teardown order and pressure
aborts. Test subprocesses are mocked. The real runs below use native FDB
7.4.8, the unmodified Gateway, generated AddItem via urdr.Connect,
one proxy URL, a separate ObserveBatch App and durable PostgreSQL 19
receipts and totals before FDB ACK. Each scheduled cart uses one explicit
command ID scoped to that cart. The previous stopped trial stays separate.

## Base observations

Base ledger and monitor (`raw/light-base.log`). Both admissions passed
after 60.463 and 60.594 s continuously below 1% full PSI avg10.
Initial VM available was 3,365,560 and 3,381,988 KiB. The maximum PSI
including admission was 0.72%. The minimum monitored VM available was
3,017,172 KiB. Minimum host and VM disk were 28,227,568 and 959,195,840
KiB. Minimum host memory was 45%. The compiler peaked at 712,380,416
bytes, the runtime at 156,291,072 and SQL at 128,049,152. No cgroup OOM
or OOM kill was recorded.

| Scheduled cohort | In-window OK / offered | Late / busy / errors | Scheduled p95 / p99 ms |
|---|---:|---:|---:|
| First 8 s at 2/s | 16/16 | 0/0/0 | 10.117 / 10.117 |
| Next 8 s at 4/s | 32/32 | 0/0/0 | 18.076 / 29.062 |
| Whole base | 48/48 | 0/0/0 | 12.260 / 29.062 |

Every sampled backlog was zero. Await finished 31.319 ms after the
window and the complete audit at 35.395 ms. All 48 scoped positions,
outcomes, history and log copies, heads, counters, 42 used lanes and
48 receipts for 96 units matched. No missing or duplicate effect or
reported duplicate delivery. The first sampled head belonged to the
only FDB process. No failure was injected in this arm.

## Gateway process loss

Fault ledger and monitor (`raw/light-kill-gateway.log`). With two Gateways
at startup, the driver offered four commands/s for 24 seconds. It killed
the first Gateway and confirmed SIGKILL at 6.019042378 s. The other
Gateway continued serving through the same proxy URL. The first was
never restarted. All 24 earlier responses succeeded. All 72 requests
sent after confirmed death succeeded during absence. All 96 completed
in-window, with zero late or busy skips and zero client errors. Scheduled
p95 was 9.896 ms and p99 was 54.269 ms.

Cart 24 was due at 6 s, sent at 6.019083253 s and completed at
6.054269878 s. The first observed new success was **35.2275 ms after
confirmed death**. The previous success completed at 5.753572294 s.
The gap across the fault was 300.698 ms including the 250 ms arrival
interval. This does not measure an exact outage duration or count
internal transport retries. No lost-commit-response hook was used.

The sampled ACK count progressed from 24 at 6.005 s to 28 at 7.003 s
and 96 by the final sample. Every sampled backlog was zero. Sampling can
miss short stalls. Await finished 81.258 ms after the window and the
complete audit at 86.654 ms. The full key and SQL checks passed across
58 used lanes, 96 receipts and 192 units with no missing or duplicate
effects. No duplicate delivery was reported.

Separate build and runtime admissions passed at 60.620 and 60.619 s,
with initial VM available of 3,368,252 and 3,344,772 KiB. Peak full
PSI including admission was 0.61%. Minimum monitored VM available was
3,010,924 KiB, host free memory 46%, host disk 28,166,420 KiB and VM
disk 959,172,240 KiB. Cgroup peaks were 722,558,976 bytes for compilation,
141,070,336 for runtime and 110,223,360 for SQL. No OOM or OOM kill
was recorded.

For both trials, recomputation from SLOT lines confirmed distinct carts,
unique scoped tokens, successful scheduled counts and both nearest-rank
percentiles. Docker inspection confirmed removal of all five containers
and the socket volume per arm. Temporary build directories were removed.
The full repository check was excluded under the offline service limits.

**Scope.** This demonstrates light cart traffic and ACK progress across
one Gateway process loss in one VM. The proxy, writer, subscriber,
single SSD FDB process, PostgreSQL and VM stayed healthy. The arms
have different arrival schedules. Neither capacity, host tolerance,
database failover nor sustained performance was tested.
