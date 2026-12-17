# Dense system evaluation

Plan fixed against e2cfd85 before implementation. The question is whether
adding hosts raises sustainable end-to-end capacity and whether service
continues through one loss. Only the experimental cart path is in scope.

| Prior evidence | Observed rate or recovery | Dependencies and remaining failure points |
|---|---|---|
| [Older Spot trial](PAIRED_RESULTS.md), 128 VUs, 2 Apps | 1 Gateway/4 FDB 3730.4, 2/4 5002.5, 2/3 3538.0 successful adds/s | Separate hosts, double SSD, three coordinators, single SQL projection, closed loop, private stamped feed and ACK. No dense inference. |
| Dense profile (`raw/profile-campaign.log`), uniform 512/s | 16,351 successes across four 8 s windows (~511/s including late completions), zero conflicts. Concentrated shard 14,953 successes, 1,409 busy skips, 25,872 conflicts | Shared VM, profiled handlers and one FDB. No independent capacity or host tolerance. |
| [Dense A](DENSE.md) | Two Gateway processes, four receipts and eight units per subscriber after App crash. No sustained rate | One FDB and SQL, explicitly chosen destinations. SQL commit before ACK permits redelivery. |
| [Read recovery](DESIGN_REVIEW.md) | Manual second Gateway recovered one committed ID. Native single URL stopped at 5.10% PSI | Private fixture, healthy FDB. Loopback double has no durable state. Neither #47 nor #52 is resumed. |

## Matched arms

Hold stock serial urdr.Connect, generated AddItem, one fresh cart per slot,
command ID once scoped by cart, sku quantity two, dense A 64 shards,
direct writes, full prefetch and one grant per Pull constant. One URL
balances RPCs across separate stock Gateway processes. Keep a single
ObserveBatch consumer with one durable PostgreSQL 19 database, fsync and
synchronous_commit on, transactional receipts and totals before ACK.
Keep the load generator, ingress, SQL and subscriber resources fixed.

| Arm | Writer Apps | Gateways | FDB |
|---|---:|---:|---|
| Local control | 1 | 1 | 1 single SSD |
| Local App / Gateway separately | 2 / 1 | 1 / 2 | 1 single SSD |
| Independent control | 1 | 1 | 3 double SSD |
| App / Gateway separately | 2 / 1 | 1 / 2 | 3 double SSD |
| Storage only | 1 | 1 | 6 then 9 double SSD |

Local processes share one VM, CPU budget and disk. Never compare single
against double to infer scale. On dedicated hardware use identical hosts
(at least 4 CPUs, 8 GiB RAM, equal provisioned SSD IOPS and bandwidth),
one FDB 7.4.8 process per machine with distinct machine and zone IDs, fixed
4 GiB process limit, 1 GiB cache, coordinators on the first three.
Use separate machines for other roles. Capture status json, process roles,
zone IDs, storage bytes, log queues, replication health and sampled existing
key addresses before and after each expansion and against a no-add control.
Preload enough data to split ranges. Wait for full replication and movement
to settle and prove old ranges moved to new owners before scoring. Record
movement separately. Adding Gateway replicas leaves hot heads and shared
shard counters intact. This does not test fenced cell migration.

Local smoke uses 2 then 4 arrivals/s for 8 s each, fresh disposable
databases per arm. Faults are separate fresh runs at 4/s for 24 s, kill
one of two Gateways or the sole FDB at 6 s, restart FDB on the same disk
after 4 s. Require pre-fault success. Report time to first success issued
after loss, success while down, failed/unsent slots, drain and audit.
A restart is recovery only. On independent hosts repeat with a verified
storage role held down through drain, then restore and confirm replication.
Also remove a whole host separately, including coordinator loss. Require
continued successful writes and ACKs while absent and zero lost confirmed
IDs or duplicate effects. Report any interruption, even with eventual recovery.

For capacity on dedicated hosts use fresh matched data per rate, 60 s
warmup then 300 s at 32/s doubling until first breach. Interleave four
control repeats with reversed arms. Count completions inside the window,
late and busy skips, errors, scheduled p95/p99 and ACK backlog. For this
screen require zero misses/errors, final drain within 30 s, no growing
backlog and p99 below 1 s. Reject comparisons with control tail spread
above 1.2x or gains within drift. Correlate throughput plateaus with CPU,
throttling, I/O, conflicts and queues by layer. Reject generator saturation.
A tiny local pass cannot qualify a rate. Independent cells and isolation
still need the separate [distribution tests](../../docs/DISTRIBUTION.md).

## Resource budget

Reserve 13 GiB free on host and VM throughout, including 1 GiB margin
over the 12 GiB floor. Allow 2 GiB additional scratch for cold Go build
(cache, temporary objects, binaries), PostgreSQL, FDB files and traces.
Require 15 GiB before starting. Bound workload container to 2 CPUs and
2 GiB including FDB (960 MiB), SQL to 1 CPU and 512 MiB. Require room
for both plus 1 GiB VM reserve. Use existing shared load lock through
cleanup, cached images and modules only, network none, no published ports.
Use READ_ENDPOINT pressure admission and stops. No retries on pressure.

## What prior measurements support

| Configuration | Capacity or limit | One loss |
|---|---|---|
| Built-in PostgreSQL, fixed App, [shared host](../../docs/DISTRIBUTION.md#fixed-app-sample) | 805–816 to 1233–1301 writes/s with 1 to 4 half-CPU DBs. At equal total CPU one DB was faster. | Independent host continuity unknown. |
| Old Spot trial | 2 vs 1 Gateways +34% at 128 VUs. 4 vs 3 FDB +41%, but roles changed and the 3-host repeats differed by over 1000/s. At 256 VUs commit p95 reached 59–62 ms on four. No proven CPU or disk ceiling. | [Separate local trial](LIVE_RECOVERY.md) lost a storage/log/proxy process among four on one VM. First run had three HTTP 500s. Corrected audit run had 100/100 successes with a 4.359 s maximum gap. Neither tests dense or host loss. |
| [Dense uniform](DENSE_PROFILE.md#observations), shared VM | 16,345 in-window successes / 32 s, 33 late skips, scheduled p95 4.47–11.46 ms, p99 8.04–22.87 ms. Subscriber count changed across arms. Single-shard contention demonstrated, independent layer saturation unknown. | Manual Gateway switch only. |
| New local 1/1/1, 2/1/1 and 1/2/1 | Unmeasured. | Gateway kill and single-FDB restart unmeasured. Single FDB cannot keep serving durable writes while stopped. |
| Dense on 3, 6 or 9 independent FDB machines | Unmeasured at every size. | Unknown, even if FDB is replicated. |

**No end-to-end scale or single-host availability claim.** A single URL
still has one proxy here. One writer in the control, the sole subscriber,
SQL server and shared Docker host are independent reasons service or
projection progress can stop. A SQL outage stalls ACK even if writes
continue. Host qualification needs redundant client ingress, Apps,
Gateway endpoint replicas, Gateway processes, subscriber takeover and
durable SQL failover in distinct domains, plus measured failover at every
tier. The single URL needs a redundant serving path. Test database
replication health and coordinator quorum after each loss. A materialized
view that depends on a single host cannot pass the whole-system gate.

## Reproduce the local test

The preflight and test record (`raw/system-offline.log`) shows 15,125,004
KiB free vs 15,728,640 required, and LOAD_LOCK unset. Docker Desktop was
already running with 8,319,705,088 bytes and both matching images. No
admission probe, workload container, native link, or fault attempt ran.
There are no new latency, placement, backlog or resource measurements.
The full repository check can fetch dependencies or start services and
was excluded under the offline restrictions.

From this directory, use Go 1.27.5 and Python 3.11+ on macOS. The
red test (`raw/system-red.log`) precedes implementation. The named-file
race tests use only loopback HTTP and the standard library. The Python
cleanup test mocks Docker, including the printed container ID. To repeat
the type check, point FDB_DEB at a cached 7.4.8 arm64 clients archive
with data.tar.gz. Only headers are extracted.

```sh
set -eu
export GOPROXY=off GONOPROXY=none GOSUMDB=off GOTOOLCHAIN=local
export GOWORK=off GOTELEMETRY=off GOMAXPROCS=2 MISE_OFFLINE=1
go test -race -v -count=3 _dense/system_metrics*.go _dense/system_proxy*.go
python3 -B -m unittest -v system_eval_test
mkdir -p .local
tmp=$(mktemp -d "$PWD/.local/system-XXXXXXXX")
ar p "$FDB_DEB" data.tar.gz | tar xzf - -C "$tmp" ./usr/include/foundationdb
cp ../../go.mod ../../go.sum "$tmp/"
mod=github.com/apple/foundationdb/bindings/go
binding=$mod@v0.0.0-20260924201714-3ce230b69616
go mod edit -modfile="$tmp/go.mod" -require="$binding" -replace="$mod=$(go env GOMODCACHE)/$binding"
CGO_CFLAGS="-I$tmp/usr/include" go vet -modfile="$tmp/go.mod" -mod=readonly -tags=densesystem ./_dense
```

For an admitted window only, set LOAD_LOCK to the existing shared host
file. The [launcher](system_eval.py) acquires it directly. Select one
arm per invocation from base, apps, gateways, kill-gateway or kill-fdb.
Do not wrap with lock.py, queue a series or retry a pressure stop.

```sh
test -f "$LOAD_LOCK"
log=$(mktemp .local/system-run-XXXXXXXX)
python3 -B -u system_eval.py base >"$log" 2>&1
```

Admission requires 60 consecutive sampled seconds below 1% VM full
memory PSI avg10 within ten minutes. Stop at 5%, under 15% host free
memory, under 1 GiB VM available or under 13 GiB on either filesystem.
Abort on a monitoring gap over four seconds during the trial. Sampling
can miss spikes. The launcher uses cached [dense images](DENSE.md),
a private module file and no protocol overlays. The SQL socket volume
and two containers are disposable. No old campaign is invoked.

The [fixture](_dense/system_test.go) starts separate writer processes
behind a round-robin driver and one subscriber. All use the same
[proxy](_dense/system_proxy.go), which quarantines transport failures
without resending. A single persistent FDB directory lasts through
restart within the run. The parent opens FDB for auditing and sampling.
Status JSON records roles before and after. The FDB fault checks actual
ownership of the first head before loss and after drain. Local ownership
cannot show movement. The independent hardware matrix is a protocol,
not a multi-host launcher.

SLOT records use monotonic nanoseconds since start for due, send and
finish. Reject missing slots. A 50 ms late cutoff, eight outstanding
requests and a 3 s client deadline bound the driver. WINDOW reports
successful scheduled p95/p99 in microseconds and in-window successes/s
for each offered cohort and the full run. Errors stay errors even if a
saved outcome exists. Before counts successes completed before confirmed
death. Down counts new requests issued after death and completed before
restart or the window end. RecoveryMS starts at confirmed death and
ends at the first completion of a new successful request (-1 if absent).
It includes arrival spacing. A passing audit alone does not imply uptime.

PROGRESS samples committed, acknowledged and outstanding events roughly
once per second. Missing samples during outages are unknown. DRAIN
includes request settlement, outcome lookup and Await checks. Compare
each confirmed scoped token and each found uncertain outcome against
[the complete key and SQL audit](_dense/reconcile_test.go). Check every
head, payload digest, sequence, log/history pair, final checkpoint,
receipt and total. Duplicate deliveries are logged separately. A missing
outcome on a failed request is an observation at audit time only.
PROCESS identifies Linux PIDs. Difference /proc stat fields 14–15 and
read_bytes/write_bytes across samples per PID. Use cgroup cpu.stat and
io.stat for SQL and the shared container. Driver and proxy share a PID.
Short processes, page cache and the observer can distort attribution.
No stage in this local smoke establishes a saturation point.

## Independent host follow-up

The [locked preflight and host scripts](SYSTEM_HOSTS.md) add offline
role generation and evidence checks for independent smoke comparisons.
The VM memory gate prevented local startup. No measured verdict changed.

## Sustained driver

[Single-rate independent trials](SUSTAIN.md) add an explicit 60 s
warmup and 300 s measurement option to the role generator. Smoke remains
the default. Only offline tests have run for the sustained path.

## Split smoke follow-up

[Split build and runtime](LIGHT_SMOKE.md) passed the light base and
single Gateway process loss trials with separate admission for each
phase. The original combined budget stop remains valid. These results
do not qualify a sustained rate or a machine loss.
