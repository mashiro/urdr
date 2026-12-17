# Dense comparison on independent machines

## Admission decision after the initial system plan

The locked preflight (`raw/system-budget.log`) used the supplied existing
host lock and one 64 MiB, network-none, pull-never probe. Its ID was
removed under the lock. No build, database, base or fault arm started.
VM MemAvailable was 3,338,020 KiB versus 3,670,016 required (2 GiB
workload, 512 MiB SQL, 1 GiB reserve). One sample of 0.00% PSI is not
60 s admission. No retry. Host free space of 15,107,432 KiB left
1,475,944 KiB above the 13 GiB monitor floor, below the 2 GiB estimate.

The log records first sampled free space minus minimum sampled free
space, separately for host and VM. For read trials use the first and
minimum guard columns 2 and 6. For profiles use hostKiB and the VM
disk line following avg10. The cold native run (`raw/read-recovery.log`)
saw 393,500 and 302,768 KiB declines. The short SQL
profile (`raw/profile-campaign.monitor`) saw 294,332 and 433,204 KiB.
The long rotation (`raw/profile-rotation.monitor`) reached 1,245,576
and 1,002,112 KiB. These are sampled filesystem changes, with unrelated
activity, sparse VM backing, different cache state and possibly missed
peaks. They cannot bound simultaneous cold compilation and SQL/FDB.
Separate build and run with a fresh admission and retained binaries
could reduce overlap, but would not clear the VM reserve here. Keep all
existing thresholds. No cache removal or rerun of earlier trials.

## Interface review and acceptance before implementation

The archived Spot launcher used eleven machines, three/four DBs, private RPC
counts and closed-loop VUs. Its node script downloads
dependencies, pins each App to a Gateway and starts the old subscriber
on the SQL node. Its SQL audit expects SKU totals and a progress table.
None is compatible with dense. Do not run or import the old provisioner.

The [local fixture](_dense/system_test.go) owns its children and starts
a new single SSD server. It uses loopback, one SQL socket and verifies
one local owner. For independent hosts generate offline, inspectable
per-role commands with no provider, installation or remote execution.
Reuse the driver, actual Connect command, proxy, SQL projection and full
audit. Separate SQL credentials from the inventory. Hold three coordinators,
double SSD and per-machine resources fixed. Reject duplicate addresses,
unsuitable placement, missing roles, changed durability, moving data or
owners outside the selected set. Compare old immutable history keys and
require actual movement onto new hosts before claiming redistribution.
The default comparison is a small functional gate. See [SUSTAIN](SUSTAIN.md)
for the opt-in independent driver and external supervisor record.

## Offline generation

[system_hosts.py](system_hosts.py) reads a whitespace-separated inventory
of 17 distinct private IPv4 addresses in this order. Reserve the same
indices across all arms. Unused slots need no running machine.

| Slots (1-based) | Roles | Ports |
|---|---|---|
| 1–9 | FDB, first three also coordinators | 4500 |
| 10–11 | Writer Apps | 8080 |
| 12–13 | Gateways | 8401 |
| 14 | Proxy serving the one Gateway URL | 8500 |
| 15 | Subscriber | 8600 readiness |
| 16 | PostgreSQL 19 | 5432 |
| 17 | Driver, auditor and status collection | outbound |

Generate one arm with a fresh alphanumeric trial ID for each new cluster.
Use the same ID only to expand the same cluster. The output directory
must not exist. The generator reads local files only and never launches
a process on the inventory hosts.

```sh
python3 -B system_hosts.py hosts.txt base run01 --out base01
```

| Arm | Active FDB | Writers | Gateways | Total active machines |
|---|---:|---:|---:|---:|
| base | 3 | 1 | 1 | 9 |
| apps | 3 | 2 | 1 | 10 |
| gateways | 3 | 1 | 2 | 10 |
| six | 6 | 1 | 1 | 12 |
| nine | 9 | 1 | 1 | 15 |

Each output contains plan.json, fdb.cluster and per-role Bash scripts.
Scripts expect an isolated private lab with the same cached FDB 7.4.8
tools and native library, synchronized clocks and dedicated data disks.
The prototype has no RPC authentication. Keep all ports inside that lab.
Verify the physical inventory separately. Different IPs and machine/zone
IDs are necessary but cannot demonstrate independent failure domains.

## Procedure for a separately authorized lab

1. On a matching Linux builder with preinstalled Go 1.27.5, FDB headers,
   library and module cache, build the two binaries from the repository
   root with no overlay. Use a private module file outside the checkout.

   ```sh
   set -eu
   export GOPROXY=off GONOPROXY=none GOSUMDB=off GOTOOLCHAIN=local
   export GOWORK=off GOTELEMETRY=off GOMAXPROCS=2
   tmp=$(mktemp -d)
   cp go.mod go.sum "$tmp/"
   binding=github.com/apple/foundationdb/bindings/go@v0.0.0-20260924201714-3ce230b69616
   go mod edit -modfile="$tmp/go.mod" -require="$binding" -replace="${binding%@*}=$(go env GOMODCACHE)/$binding"
   pkg=./experiments/foundationdbcart/_dense
   go build -mod=readonly -modfile="$tmp/go.mod" -o "$tmp/gateway" "$pkg"
   go test -mod=readonly -modfile="$tmp/go.mod" -tags=densesystem -c -o "$tmp/systemtest" "$pkg"
   ```

2. Stage the appropriate binaries with each script. Keep library versions
   and binary hashes fixed. Install the generated cluster file as
   /tmp/fdb.cluster on dedicated DB, Gateway and driver machines only.
   Scripts check its contents. Use clean work directories and no inherited
   experiment variables. Run each script with bash from its directory.
   Start db1.sh through the last active DB on their assigned machines.
   Keep the data directories unique and writable. Run configure.sh on
   the driver once per new cluster. Preserve the output of status.sh.
3. Use a fresh dense database on a separately managed PostgreSQL 19
   server with role dense, fsync and synchronous_commit on. Provide
   credentials locally via PGPASSFILE and set PGSSLMODE and trust roots
   as appropriate on the subscriber and driver only. Run schema.sh on
   the driver before starting the subscriber. No SQL credentials are
   generated or required on writers or Gateways.
4. Start gatewayN.sh on each active Gateway and wait for /readyz. Start
   proxy.sh, the active writerN.sh scripts and subscriber.sh. Verify the
   proxy can reach a ready Gateway and each App is listening. Under
   supervision, run driver.sh once on slot 17 with stdout and stderr
   captured. It invokes [the same driver](_dense/system_test.go) with
   external peers, checks for a fresh domain and projection, offers 2/s
   then 4/s for eight seconds each, checks saved outcomes, waits for ACK,
   and reconciles the full keyspace and SQL. Require 48 on-time successes,
   both individual windows complete, zero errors and a passing audit.
   Each WINDOW is checked separately to exclude late completions
   crossing into the following window. Preserve both pre/post
   status, process and disk metrics on each machine independently.
5. Run status.sh and owners.sh on the driver after drain. Keep their
   outputs separately. Validate the saved cluster state offline. Require
   all configured machines, exact coordinator identities, double SSD,
   two or more log hosts, full replication, health, both one-zone loss
   budgets, empty movement queues and positive storage on each machine.
   A small fixture might leave some hosts empty. A failed gate means no
   evidence of utilization. Repeat observations over a settled interval.

   ```sh
   python3 -B system_hosts.py hosts.txt base run01 --status status3.json
   ```

For a movement check retain the original cluster, generate six with the
same ID, start only db4–db6 and wait for replication to settle. Do not
configure a new DB, recreate SQL or rerun driver.sh. Capture a second
snapshot without adding machines first to document baseline movement.
Compare the same 48 immutable history keys before and after adding hosts.

```sh
python3 -B system_hosts.py hosts.txt six run01 --out six01
# After adding machines and collecting the two new snapshots
python3 -B system_hosts.py hosts.txt six run01 --status status6.json
python3 -B system_hosts.py hosts.txt six run01 --compare base owners3.log owners6.log
```

Repeat six to nine with db7–db9 and compare against six. Require two
distinct in-cluster owners for every key, identical history digests and
some old data on **each** added machine. A few tiny keys are unlikely
to cover many ranges. Failure to observe movement cannot establish
immobility. Use separate fresh trials for the fixed-size arms. Keep
the lab supervisor responsible for stopping just its own processes and
retaining or disposing of isolated test volumes under the lab policy.

## Verification and remaining limits

Red (`raw/system-hosts-red.log`) and offline checks (`raw/system-hosts-offline.log`)
cover generation into temporary directories, Bash syntax for every role,
synthetic status and owner rejection cases, existing HTTP proxy and
schedule race tests, and Go vet using cached headers. The mocked
cleanup test prints a synthetic container ID. Reproduce from this directory
under the supplied host lock using the private modfile procedure in
[SYSTEM](SYSTEM.md) and the following tests.

```sh
python3 -B -m unittest -v system_hosts_test system_eval_test
go test -race -count=3 _dense/system_metrics*.go _dense/system_proxy*.go
```

No generated role was run. The new host mode has no provisioning,
automatic stop orchestration, remote resource collector, large preload,
or distributed failure injection. Native linking,
actual role assignment, movement, throughput, gateway failover and
host survival remain unverified. The single proxy, SQL instance and
subscriber remain failure points. No repository-wide check was run under
the offline and service restrictions.
