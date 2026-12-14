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
task YAML. PostgreSQL, otelop and k6 install tools with mise. Only the
database and app receive the random per-run password, via
`--secret PGPASSWORD` with the value in the CLI process environment.

## Required administrator review

SkyPilot cannot attest the AWS caller account, effective IAM policies,
workspace or region overrides, or image provenance. Launch fails closed
without a recent administrator review. This repository neither creates nor
modifies IAM resources. Use a dedicated, trusted local server. If the site
cannot enforce the following conditions for the run, do not approve it.

1. Restrict the launcher to the intended account, Spot only and passing
   only the `urdr-load-autodown` instance profile. Never allow an on-demand
   fallback. Use the default SkyPilot security group and a common private
   subnet. The task requests no public service ports. Use disposable data.
2. Check the sole EC2 role, its trust document and its complete inline and
   attached policies against [load_iam.py](load_iam.py). The role can
   describe instances, VPCs and security groups. It may terminate only
   Spot instances in that account with that profile and a matching
   `ray-cluster-name` load-test tag. Concurrent load tests share this scope.
3. Check that the effective identities for the selected workspace and
   region match [identity.yaml](identity.yaml) with no credential upload.
   The CLI uses this file as its project config. Keep other providers
   disabled and exclude policy or configuration changes during the run.
4. Verify a Canonical Ubuntu Server 24.04 LTS amd64 gp3 AMI in the planned
   region with Python 3 and cryptography available to the otelop task.
   All roles use the same image. Ubuntu 24.04 supplies otelop's runtime
   libraries. SkyPilot installs its runtime during provisioning.

Install the review as **data** in `/etc/urdr/load-spot.json` on the launcher.
Only administrators should be able to modify this file and its directory.
Record observed values, including complete policies. Never store credentials.
The JSON object must contain these fields.

| Field | Value |
| --- | --- |
| `reviewed_at` | Unix seconds at review, less than one hour old at launch |
| `user`, `workspace` | `user` from `sky api info -o json` and resolved `workspace` ID from `sky workspace info -o json` |
| `account`, `region`, `image` | Twelve-digit account string, planned AWS region and reviewed AMI ID |
| `identities` | Effective cloud-to-identity mapping in the shape of `identity.yaml` |
| `profile` | Object with `arn`, `roles` (names), `trust` (document), `managed` (empty list) and `inline` (policy name to document), matching `expected_profile(account)` |

The launcher compares the record with the requested identities, CLI user,
workspace, region and expected policy. This is an offline comparison.
It cannot detect subsequent IAM drift or a different AWS account behind
the same server. Withdraw the review if any condition changes.

## Placement, cost and cleanup

SkyPilot selects an AWS availability zone for the most numerous machine
type. The planner quotes other types in that same zone and stops if any
is unavailable. It does not search all common zones for a global minimum.
Every task requires Spot. After each launch, `sky status -o json` must
report the expected workspace, region, machine type, node count, Spot
market and 60-minute autodown. SkyPilot's status omits the actual zone.
The run log records requested placement and image. A capacity failure
ends the run. Replan before retrying.

The estimate multiplies each one-node CLI quote (rounded to cents per
hour) by its count. [estimate.py](estimate.py) adds illustrative gp3
rates for storage, 3,500 IOPS and 218 MiB/s, plus one public IPv4 address
per node. These rates are assumptions and can differ by region. All nodes
are counted for every VU stage, five seconds of grace per stage and
8–18 minutes of setup and cleanup. Taxes and transfers are excluded.
The range is not a spending limit.

Each role reports its private addresses through its numbered job log.
After k6 finishes, `sky exec` signals every app node, then PostgreSQL,
then otelop. The launcher waits for each original job and checks its exit
status. Collectors drain before the receiver closes DuckDB. A separate
`sky exec` streams only a closed, nonempty database without a WAL as
numbered AES-GCM authenticated frames encoded in Base64. A fresh secret
key is passed by name. An authenticated end record detects truncation.
The launcher publishes the snapshot only after verification. Treat missing,
duplicated or corrupted output as a failed capture. SkyPilot log retention
and throughput can limit large transfers. No arbitrary files are retrieved
by `sky logs`.

Even after a partial launch or failed capture the launcher attempts
`sky down -y` for every attempted name in reverse order and checks
`sky status --refresh -o json`. Each cluster also requests deletion
60 minutes after provisioning and file sync, before installing role tools.
An interruption can leave a pending request or resources without a timer.
After disconnects or errors, check the exact names in `run.log` and repeat
`sky down -y NAME` for remaining clusters. An empty SkyPilot listing alone
cannot prove provider-side cleanup. Escalate unresolved costs or resources
to the account administrator.

## Telemetry and results

Apps wait for the private OTLP gRPC listener on port 4317. The otelop UI
and OTLP HTTP listener bind to loopback. Apps sample 1% of traces by default
and export application metrics every five seconds. To measure overhead,
repeat the same workload with `otelop.enabled` set to `false`. This also
removes the otelop host from the estimate and launch and skips all Collectors.

With telemetry enabled, every node runs the core OpenTelemetry Collector,
including the k6 and otelop hosts. [collector.sh](collector.sh) verifies the
Linux amd64 release checksum. [collector.yaml](collector.yaml) samples CPU
(including I/O wait), memory, disk I/O, filesystem usage, network traffic and
load averages every second. The Collectors send metrics directly to otelop.
Filter by service `urdr-host` and `service.instance.id` (e.g. `db-0`).
These measurements cover the whole host, including the Collector itself.

Each run gets a private directory under
`${XDG_DATA_HOME:-$HOME/.local/share}/urdr/load-tests/` outside the checkout.

- `load.yaml`, `revision.txt` and `run.log` record the scenario, source revision, placement, estimate and k6 output.
- `k6-<rank>/start.txt` records Unix time just before each generator starts.
- `otelop-0/otelop.duckdb` contains sampled spans and metrics. Filter on
  service `urdr-load`, instance `app-<rank>` and the `urdr.load.database`
  attribute (`event-0000`, `directory`, `reports`, etc.). Compare pool wait
  metrics with request latency and CPU during the same VU stage.

When the DuckDB CLI is installed, the launcher checks for spans and metric
series after teardown. It checks all six host metric groups per node for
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
