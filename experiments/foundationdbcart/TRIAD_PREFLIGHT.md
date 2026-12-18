# Three-machine Spot trial preflight

> Historical record. For offline replay, use the recorded revision or
> `34d20af` for retired scripts. For new runs see [Fleet and SSM](../../tools/fleet/CAPACITY_FLEET.md).


**Blocked before launch.** No system capacity or failure result. The local
SkyPilot 0.14.3 API server was healthy. The ordinary SkyPilot planner
returned LoginRefreshRequired during dry-run. No credential or IAM change,
direct cloud command, alternate region, retry, upload or paid launch.
SkyPilot listed zero clusters before and after. There was no trial cluster
to delete, no timer activated and no incremental VM cost from this
attempt. No provider bill or underlying resource inventory was queried.

## Hypotheses and rejection rules before any measured run

Use one three-machine Spot cluster in one zone without managed recovery.
First keep the third machine idle. Run the [positions model](../fdbpositions/README.md)
on the first host and one fresh single SSD FDB 7.4.8 on the second.
Compare identical input schedules, synchronous durability, 64 shards,
uniform and shard-zero distinct streams, 4,096 commands per arm, 1, 4,
16 and 32 workers with four alternating AB/BA pairs at each width.
Record successes/s, p95/p99, conflicts per success, retries, errors and
audit results. Expect contention on the shared dense counter to grow
with workers. Reject advancing Versionstamp if any concentrated pair
gains under 15%, fails to reduce conflicts or falls within repeat spread,
if either tail regresses over 10% on any workload, or if any audit,
error or unknown-result check fails. Report noisy or truncated data as
inconclusive. A plateau requires repeatable flattening at greater
concurrency plus correlated CPU, I/O, contention or queue evidence.
The positions driver issues FDB transactions directly. Neither layout
runs an App decision, Gateway, projection or ACK.

Then reuse the same machines with a separate fresh double SSD cluster,
one process and failure zone per machine, three coordinators. Co-locate
the driver, real App, single-URL proxy, Gateway, subscriber and SQL with
FDB roles and report that contention. Compare healthy and single-process
loss at one matched arrival schedule. Require healthy replication, two
owners for sampled old history, positive data on the target and both
one-zone tolerance fields before stopping one verified FDB process.
Keep the other services alive. Require new successful writes and ACK
progress during absence, no lost confirmed IDs, no duplicate effects,
exact SQL totals and clean recovery after restart. Report the outage,
time to first new success, misses, errors, tails, backlog, drain, CPU,
I/O and available telemetry. Changing replication and sharing hosts
prevents attributing changes to extra hardware. Process loss cannot
prove host survival. The current [independent driver](SYSTEM_HOSTS.md)
assumes dedicated roles and needs a separate three-host arrangement
before this part can run.

## Offline verification

The local log (`raw/triad-offline.log`) contains 13 Go and 10 Python
passing tests. They exercise synthetic position semantics, schedules,
audit and comparison rules, supervisor timing and role generation.
No native DB, transport or OTel results were collected. The repository
check was not run for this report-only change.

```sh
export GOPROXY=off GONOPROXY=none GOSUMDB=off GOWORK=off GOTOOLCHAIN=local GOTELEMETRY=off
test -f "$LOAD_LOCK"
python3 -B lock.py bash -ec '
go test -count=1 -v ../fdbpositions/_trial
go test -count=1 -v _dense/system_metrics*.go _dense/sustain_metrics*.go
python3 -B -m unittest -v system_hosts_test
(cd ../fdbpositions && python3 -B -m unittest -v test_compare)
'
```
