# One unplanned process loss on bbeed81

## Protocol frozen before implementation

Use only the offline gateway overlay, disposable internal bridge and fresh
volumes. Reuse the four-server seed from [STOP](STOP.md). Unlike
[DRAIN](DRAIN.md), never exclude. Unlike fault.py, keep the three
coordinators, both Apps, gateway and subscriber running and never clear
progress. Expect a possible gap while roles recover, including ambiguous
client failures. Predict unchanged acknowledged results and one SQL effect
per committed add after convergence. Reject any mismatch or missing audit.

One attempt, one SIGKILL at most. Require three stable healthy full samples,
empty migration queues, double SSD-2, both zone tolerances >= 1, three exact
coordinators, four storage processes, positive db4 bytes and verified paired
real keys including db4. Verify private ownership, ID, address and data
volume before interruption and restart. Otherwise skip. Restart after
roughly 20 seconds on the same volume. Allow 120 seconds for recovery.
Bound seed at 150 seconds plus k6 grace, audit at 90 seconds and whole
trial at 540 seconds. Abort on pressure (512 MiB available, full memory PSI
avg10 10%, host floor 12 GiB with extra headroom). Remove only owned resources.

Drive two scheduled adds/s through App 0 for about 50 seconds with
bounded concurrency. Persist requests and replies independently on host.
Count starts and completions separately, include cross-boundary gaps,
misses, timeouts and unknown outcomes. Reconcile ambiguous IDs against
SQL before any replay. Replay all pre-loss acknowledgements through App 1
after further writes. Compare full responses including tokens, both latest
reads, per-ID receipts, and the partitioned durable audit of committed
history and SQL. Record any missing evidence. No throughput or uptime claim.

## Reproduce offline

Use a fresh checkout containing this harness, from experiments/foundationdbcart.
Use the local Docker Desktop Unix socket with DOCKER_HOST unset. Check
that Go, buf, Python, the modules in local-build.sh and the three images
are already cached. Do not install or pull. Keep at least 16 GiB free
before building and check the VM has spare capacity.

```sh
docker context inspect --format '{{.Endpoints.docker.Host}}'
df -h .
docker image inspect --format '{{.Id}}' urdr-fdb748 postgres:19.0 grafana/k6:2.4.0
docker run --pull=never --network none --rm --memory 64m urdr-fdb748 sh -ec 'grep MemAvailable /proc/meminfo; grep full /proc/pressure/memory'
python3 -B -m unittest live_recovery_test stop_test drain_test partitioned_test online_test durable_audit_test
BUF_DISABLE_VERSION_CHECK=1 bash local-build.sh --gateway
log=$(mktemp .local/live-XXXXXXXX)
python3 -B -u live_recovery.py .local/windows-* >"$log" 2>&1
echo "$?" "$log"
grep -E '^(kill |offline |restart |running |recovered |window |miss |unknown |latest |durable OK|verified |removed )' "$log"
```

Run without Python optimization. The build uses network none, an offline
Go module replacement and a private overlay. The cluster uses an internal
bridge without published ports. The SQL trust setting is for this isolated
sandbox only. Preserve the log on failure. A hard host interruption can
bypass cleanup. Match full created IDs and trial labels before any manual
disposal. Never use global prune.

Each start line identifies the command and SKU on the logged cart with
quantity one. End lines include the original reply or curl process status.
The host uses monotonic seconds. Starts precede Docker exec and ends include
its overhead. They measure client attempts, not server ingress. Windows give
starts, all completions, successful completions and maximum adjacent
success gap in seconds assigned by the later completion. No implicit gap
to a window edge. Curl has a five-second limit. Exit 28 indicates timeout,
other failures are unknown including HTTP errors collapsed by curl -f.
Neither proves a write failed. The gateway retries counter counts transaction
callback re-entry across all operations. It cannot attribute retries to
individual requests or see all internal FDB retries.

## Observations

Host ledger and samples (`raw/live-recovery/trial.log`).
The seed completed 4,096 carts and 36,864 events. On the last pre-kill
sample db4 (.16) held 81,100,000 bytes, served 1,140 cumulative queries
and carried storage, log and commit proxy roles. Only .3, .4 and .5
coordinated. Seven partitions, full replication, zero bytes queued or
in flight and both tolerance values of one passed the gate. The selected
cart was 001658f344dfd0bf1eafac2243cbb57b. Its version-one history key
was on .16 and .3 immediately before the fault. Locality is sampled
per key. It does not establish placement of every subsequent mutation.

One explicit kill at 8.075436 s returned at 8.210493 s. Exit 137 with
OOMKilled false followed the requested signal. A separate read-only
status sample (`raw/live-recovery/status.json`) taken via online.status()
on db1 during the interruption showed three processes, generation 4,
initializing and zero tolerance for another zone loss on both dimensions,
even with full_replication true. This supplementary sample has no precise
host timestamp. Restart requested at 28.077391 s returned with the same
container and data mount verified by 28.268431 s.

The longest interruption between successful replies ran from 8.060820
to 12.378006 s. The first success after the request to kill arrived
4.303 s later, before restart. Overlapping requests completed out of
submission order. During recovery the gateway counters rose from zero
to 23 retries and 25 conflicts. The client did not automatically retry.
Three curl exits of 22 coincided with three HTTP 500 messages. The
response bodies were discarded and the internal cause is unknown.

|Client window by request to kill and restart|Starts|Completions|OK|HTTP 500|Timeout|Max success gap (s)|
|---|---:|---:|---:|---:|---:|---:|
|Before kill|17|17|17|0|0|0.539|
|Kill to restart|40|39|36|3|0|4.317|
|From restart|43|44|44|0|0|0.561|

All 100 scheduled attempts started and completed. live-56 crossed the
restart request. The last window includes initialization. The load ended
at 49.570428 s. Status samples use seconds from setup, separately from
the load clock. The 500 ms arrival interval contributes to success gaps.

### First attempt stopped before replay

The recovery gate passed at 76.468091 s. The 64-partition audit passed
for 36,961 events and 32,865 units. Exactly live-18, live-21 and live-22
were absent from the 97 test receipts, matching the three HTTP errors.
No commit for them was observed at this boundary. A harness assertion
incorrectly compared rows sorted by SKU with rows sorted including the
delimiter (live-1|1 versus live-10|1). Cleanup ran before replay, final
identity, locality and latest-read checks. These are missing for this run.

Protocol amendment before rerunning: allow one corrective fresh trial
only, same bounds and gates, no replacement of the first result. Compare
the sorted multiset on both sides. This second trial has its own ledger
and cannot supply missing observations for the first.

## Corrective trial

Second ledger (`raw/live-recovery/repeat.log`). The same preconditions
passed with eight partitions. db4 again served storage, log and commit
proxy roles with 80,149,000 stored bytes and 94,526 queries. The sampled
version-one history key for 850a473cebffc72e927fbd00e82b8167 had owners
.16 and .5. The kill request at 7.620970 s returned at 7.777084 s.
A supplementary db1 sample (`raw/live-recovery/repeat-status.json`)
again saw generation 4 and three processes with zero reported tolerance
during the interruption. The gap from 7.566182 to 11.925557 s included
4.305 s after the kill request. Gateway retries reached 11 and conflicts
18. Role overlap prevents isolating the effect of storage loss alone.

|Window|Starts|Completions|OK|HTTP errors or timeouts|Max success gap (s)|
|---|---:|---:|---:|---:|---:|
|Before kill|16|16|16|0|0.511|
|Kill to restart|40|40|40|0|4.359|
|From restart|44|44|44|0|0.596|

Restart requested at 27.627988 s, running by 27.815001 s on the same
volume. No missed starts or ambiguous replies. Load ended at 49.579209 s.
The third stable healthy sample passed at 75.457562 s, 47.830 s after
restart request. App and gateway IDs and start times stayed fixed.
The sampled keys still had two distinct owners each.

App 1 returned the identical original version and token for all 16
pre-kill App 0 commands, after 84 more adds. Both Apps returned the
expected full cart and 108 items (eight seeded plus 100). Each test SKU
had one receipt of quantity one. Before and after replay, 64 partitions
matched 36,964 events across 4,096 streams, 32,868 units and the same
terminal stamp 00000000135bdbc00000. The audit checks contiguous history,
heads, feed, outcomes, receipts, totals and acknowledged progress.
No duplicate effects were observed at these boundaries.

## Limits and verification

Two disposable single-VM runs exercise one process loss each with
surviving disk. No independent host loss, disk destruction, coordinator
loss, multi-cell isolation or sustained performance measurement. A hot
cart can contend on its head and a single gateway is shared. Recovery
here involved no capacity addition or data migration by the operator.
Neither a bound on future outages nor atomicity across FDB and SQL follows.
The initial run shows real client errors despite successful recovery.

Minimum recorded available VM memory was 1,629 MiB and host free space
23,416 MiB. Guards sample pressure and cannot exclude shorter excursions.
The alarm is a watchdog, with cleanup and in-flight calls potentially
extending wall time. Label-filtered checks found no remaining trial
containers, networks or volumes. Logs omit absolute checkout paths and
trailing spaces. The retained-ledger test recomputes both tables and
checks the first failure and second replay. All 32 focused tests passed.
The full repository check can install dependencies and start unrelated
services and was outside this local-only experiment.
