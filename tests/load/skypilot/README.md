# Distributed cart load test on AWS Spot

Edit [load.yaml](load.yaml) to choose the number and type of PostgreSQL
hosts, application replicas and k6 generators. Each role runs on separate
hosts, including one dedicated otelop node by default. Each run starts with empty databases.

Use Python 3.11+ with PyYAML and cryptography. Set `SKY_PYTHON` to the
interpreter path if needed. The launcher calls the standard `sky` CLI.
It needs no SkyPilot or AWS Python packages in its own interpreter.

From the repository root, these commands do not provision instances.

```sh
mise run load-spot -- --verify  # fake sky, ShellCheck and Node
mise run load-spot -- --build   # stage the Linux amd64 binary and validate load.yaml locally
mise run load-spot              # ask SkyPilot for a Spot plan and estimate
```

The first two commands skip SkyPilot. Planning and launching require a
local SkyPilot 0.14.3 client and API server at `http://127.0.0.1:46580`
with AWS enabled. **Planning can contact cloud services.** It uses
`sky launch --dryrun` with resource-only YAML, without workdirs or secrets.
Use a compatible PrettyTable version (3.16.0) in the SkyPilot environment
if the optimizer rejects `hrules`. A missing, ambiguous or unrecognized
Spot quote stops the run. Recheck CLI output formats when upgrading.

**Only `mise run load-spot -- --launch` starts paid resources.** It builds
locally, prints the private results directory and repeats planning before
provisioning. Each role receives only its own staged files through its
task YAML. Only the database and app receive the random per-run password,
via `--secret PGPASSWORD` with the value in the CLI process environment.

## Node lifecycle

SkyPilot runs [runtime.sh](runtime.sh) in two steps in the same fresh
workdir on each node, including App nodes.

1. `setup` installs [mise 2026.12.6 and pitchfork 2.38.0](install.sh)
   from their Linux x86_64 releases and checks both SHA-256 digests. It
   installs the host Collector when enabled, adds the local dependencies
   to the staged role configuration and runs `mise install`. Each job
   uses a private `.home` and `.tools` directory. Experimental mise
   features are enabled only in the job. Keep the workdir private and
   short enough for Unix sockets. Reusing a workdir is unsupported.
2. `run` calls [node.py](node.py) with the installed tools offline.
   `mise daemons start` starts dependencies and waits for readiness.
   The otelop node starts its receiver before its Collector. On database
   and App nodes the Collector starts first. PostgreSQL runs in the
   foreground after initdb. Once pg_isready succeeds, the job creates
   the databases. App readiness uses `/readyz`. The generators still
   wait for all replicas and each other before running k6 once.

The SkyPilot job stays attached and checks `mise daemons ls --json`.
An unexpected daemon exit fails the job. A stop request or interruption
unwinds services in reverse order, then stops only this job's pitchfork
supervisor. A requested stop can return success even when a process
fails during shutdown. [service.sh](service.sh) records a marker only
after the foreground process exits successfully. A missing marker fails
the job and prevents publication of an incomplete snapshot.

For live logs, in the staged workdir use `bash runtime.sh logs app`
(or `db`, `otelop`, `collector`). Logs stay on that node until teardown.
For a local lifecycle test, put the pinned mise and pitchfork binaries
on PATH and run `python3 -B verify_daemons.py` in this directory with
the Python dependencies above. It uses private temporary homes and
stand-in processes to check startup, early exit, failed flush and
interruptions during startup and normal operation. No cloud access or
tool downloads are needed.

## SkyPilot environment

Use the existing local SkyPilot server and workspace. The standard
[project configuration](.sky.yaml) requests the restricted
`urdr-load-autodown` instance profile on AWS and disables credential
uploads for the other configured providers. The launcher rejects changes
to those settings and an overriding `SKYPILOT_CONFIG`. It never creates a
profile, reads cloud credentials or retries with a default role.

SkyPilot 0.14.3 gives server workspace settings priority over the project.
Its CLI reports the selected workspace but cannot prove the effective
instance profile, permissions or credential mount policy. Use a trusted
workspace that preserves these settings and only allows the restricted
profile. A conflicting workspace is unsupported. The existing profile
allows instance, VPC and security group discovery and termination of
matching load-test Spot instances with that profile. Using only
`NO_UPLOAD` for AWS would allow SkyPilot's default profile.

SkyPilot chooses the host image. The otelop task checks its runtime
libraries and Python cryptography before reporting its address. An
incompatible image stops the run before the database or generators start.
Use a common private subnet and the default SkyPilot security group.
The tasks request no public service ports. Use disposable test data.

## Placement, cost and cleanup

The first dry run specifies only `infra: aws` for the most numerous
machine type. SkyPilot selects a Spot zone. Independent launches do not
share placement automatically, so the planner quotes the remaining types
and runs every role with the same optimizer-selected zone. A conflicting
or unavailable quote stops the run. It does not search all common zones for a global minimum.
Every task requires Spot. After each launch, `sky status -o json` must
report the expected workspace, region, machine type, node count, Spot
market and 60-minute autodown. SkyPilot's status omits the actual zone.
The run record includes requested placement. A capacity failure
ends the run. Replan before retrying.

The estimate multiplies each one-node CLI quote (rounded to cents per
hour) by its count. [estimate.py](estimate.py) adds illustrative gp3
rates for storage, 3,500 IOPS and 218 MiB/s, plus one public IPv4 address
per node. These rates are assumptions and can differ by region. All nodes
are counted for every VU stage, five seconds of grace per stage and
8–18 minutes of setup and cleanup. Taxes and transfers are excluded.
The range is not a spending limit.

The launcher uses `sky queue -o json` to track each submitted job by ID.
It uses `sky exec` to read the service jobs’ private IP lists in their
original rank order and each generator’s JSON summary after completion.
Even if k6 fails a threshold, the launcher saves available reports before
teardown. A missing, duplicate, incomplete or failed report still fails the
run. No job log download or parsing is needed.
After k6 finishes, `sky exec` signals every app node, then PostgreSQL,
then otelop. The launcher waits for each original job and checks its exit
status. Collectors drain before the receiver closes DuckDB. A separate
`sky exec` streams only a closed, nonempty database without a WAL as
numbered AES-GCM authenticated frames encoded in Base64. A fresh secret
key is passed by name. An authenticated end record detects truncation.
The launcher publishes the snapshot only after verification. Treat missing,
duplicated or corrupted output as a failed capture. SkyPilot log retention
and throughput can limit large transfers.

Even after a partial launch or failed capture the launcher attempts
`sky down -y` for every attempted name in reverse order and checks
`sky status --refresh -o json`. Each cluster also requests deletion
60 minutes after provisioning and file sync, before installing role tools.
An interruption can leave a pending request or resources without a timer.
After disconnects or errors, check the planned names in `run.json` and repeat
`sky down -y NAME` for remaining clusters. An empty SkyPilot listing alone
cannot prove provider-side cleanup. Escalate unresolved costs or resources
to the account administrator.

## Telemetry and results

Apps wait for the private OTLP gRPC listener on port 4317. The otelop UI
and OTLP HTTP listener bind to loopback. Apps sample 1% of traces by default
and export application metrics every five seconds. Keep `otelop.enabled`
set to `true` for performance measurements. Disabling it removes the otelop
host from the estimate and launch and skips all Collectors.

Each k6 generator uses the [native OpenTelemetry output](https://grafana.com/docs/k6/latest/results-output/real-time/opentelemetry/)
to send metrics directly to the same private OTLP endpoint every second.
Filter by service `urdr-k6` and tag `generator`, then by `scenario` and
`op` for request latency. Turning telemetry off also disables the k6
exporter. The final k6 summary remains available in both modes.

With telemetry enabled, every node runs the core OpenTelemetry Collector,
including the k6 and otelop hosts. [collector.sh](collector.sh) verifies the
Linux amd64 release checksum. [collector.yaml](collector.yaml) samples CPU
(including I/O wait), memory, disk I/O, filesystem usage, network traffic and
load averages every second. The Collectors send metrics directly to otelop.
Filter by service `urdr-host` and `service.instance.id` (e.g. `db-0`).
These measurements cover the whole host, including the Collector itself.

Each run gets a private directory under
`${XDG_DATA_HOME:-$HOME/.local/share}/urdr/load-tests/` outside the checkout.

- `load.yaml` and `revision.txt` record the scenario and source revision.
- `run.json` records the requested placement, workspace, planned cluster
  names and estimated cost before the first launch.
- `k6-<rank>/summary.json` records the Unix start time, check counts and
  per-operation summary in both telemetry modes. The `complete` flag tells
  whether every operation was measured at every VU level.
- `otelop-0/otelop.duckdb` contains sampled spans and metrics. Filter on
  service `urdr-load`, instance `app-<rank>` and the `urdr.load.database`
  attribute (`event-0000`, `directory`, `reports`, etc.). Compare pool wait
  metrics with request latency and CPU during the same VU stage.

When the DuckDB CLI is installed, the launcher checks for spans and metric
series after teardown. For each generator and VU stage it requires request
duration and check samples with gaps of at most three seconds. This allows
jitter around the one-second export interval and excludes the five-second
grace periods. A gap indicates insufficient time resolution. It cannot
identify the cause or establish that the receiver dropped a batch.
The launcher checks all six host metric groups per node for
samples near both ends of the workload (within three seconds) and coverage
of at least 90% of its seconds. A very short run may produce no sampled traces.
Inspect the archive read-only, or give otelop a copy so its retention
policy cannot prune the original.

```sh
duckdb -readonly otelop-0/otelop.duckdb -c \
  'SELECT name, count(*) FROM spans GROUP BY name ORDER BY count(*) DESC LIMIT 20'
```

## Comparing runs

For example, set `k6.count` to 2, `app.count` to 4 and `db.count` to 1.
With 32 VUs per generator this gives 64 VUs across four application
replicas. Change `db.count` to 4 for a fresh run with four event stores.
Record the selected zone and per-role machine types when comparing results.
The app pool size is adjusted for the replica count.

Each replica uses `postgres.OpenCluster` with the same list of event
databases, even in the one-database case. The first database host also
runs the directory and SKU reports in separate databases. Both can limit
scaling. A hot partition still has one owner. This setup measures direct
storage access with shared reports. It does not measure independent cells,
live resharding or recovery after losing a database.

The generators wait for the application replicas and each other. Each
rotates requests across replicas and uses a separate SKU and command ID
namespace. The shared [cart scenario](../cart.js) reports throughput,
latencies and failed checks per generator. Do not average percentiles.
Missing or duplicate generator summaries and failed checks fail the run.
Discard measurements interrupted by Spot reclamation.
