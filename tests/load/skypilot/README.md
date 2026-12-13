# Distributed cart load test on AWS Spot

Edit [load.yaml](load.yaml) to choose the number and type of PostgreSQL
hosts, application replicas and k6 generators. Each role runs on separate
hosts, including one dedicated otelop node by default. Each run starts with empty databases.

Use a local SkyPilot 0.14.3 API server with AWS enabled (`sky check aws`).
The task uses the Python interpreter from the `sky` entry point. Set
`SKY_PYTHON` to the interpreter with SkyPilot installed if using a shim.
The planner uses SkyPilot's AWS catalog and local request types, so check
the integration when upgrading SkyPilot.

From the repository root, these commands do not provision instances.

```sh
mise run load-spot              # show the placement and hourly compute estimate
mise run load-spot -- --verify  # mock provisioning and cleanup, check scripts with ShellCheck and Node
mise run load-spot -- --build   # cross-compile, stage the files and print the plan
```

**Only `mise run load-spot -- --launch` starts paid resources.** It builds
the Linux amd64 application locally, creates one SkyPilot cluster per role,
and prints the local results directory. Each role receives only its own files.
The PostgreSQL, otelop and k6 hosts install their tools with mise. The database
password is generated for each run and passed as a SkyPilot secret.

## Ubuntu image

After selecting the region, the launcher resolves Canonical's current Ubuntu
Server 24.04 LTS amd64 gp3 AMI once for all roles. The local AWS identity
needs `ssm:GetParameter` on the public parameter
`/aws/service/canonical/ubuntu/server/24.04/stable/current/amd64/hvm/ebs-gp3/ami-id`
for estimates and launches. The EC2 instance role needs no SSM access.
If resolution fails, the launcher stops before provisioning.

Ubuntu 24.04 supplies the runtime libraries needed by otelop 3.1.0.
SkyPilot installs its runtime during provisioning, which may take longer
than with the prebuilt image. Check the region and AMI ID in `run.log`
when comparing results across runs. The image can change between runs.

## AWS instance permissions

The launcher sets `aws.remote_identity` to the `urdr-load-autodown`
instance profile on each request. It leaves other SkyPilot launches and the
local AWS identity unchanged. The local identity provisions the clusters,
passes this role to EC2 and requests teardown. Keep its credentials on the
launcher. The nodes have no need for S3 or for local cloud credentials.

In a new AWS account, an administrator can create the role and profile once
with [load_iam.py](load_iam.py). Run it with the SkyPilot Python interpreter
and the intended AWS account selected. The script refuses to overwrite
existing resources. Allow time for IAM propagation before launching.

```sh
python tests/load/skypilot/load_iam.py --create
python tests/load/skypilot/load_iam.py  # verify only
```

Before provisioning, the launcher checks the profile, EC2 trust policy and
role policies. This requires `iam:GetInstanceProfile`, `iam:ListRolePolicies`,
`iam:ListAttachedRolePolicies` and `iam:GetRolePolicy`. Missing or unexpected
permissions on the role abort the launch.

SkyPilot 0.14.3 uses the instance role for the 60-minute fallback timer.
It can describe instances, VPCs and security groups across the account.
It can terminate only Spot instances in that account with this profile
and a matching `ray-cluster-name` tag for a urdr load test. Concurrent
runs share this scope. Recheck the policy and tag format on SkyPilot
upgrades. The profile persists after the run.

## Placement and cleanup

The planner minimizes the sum of the Spot catalog prices times the node
counts in a common availability zone. Before provisioning, the planner
prints an estimated cost range for the
configured VU levels and duration, allowing 8–18 minutes for setup and
cleanup. It assumes all nodes run for the full interval. It includes gp3
storage, provisioned performance and one public IPv4 address per node
when AWS Pricing is accessible (`pricing:GetProducts`). If the lookup
fails it labels the estimate as compute only. Taxes and transfers are
excluded. This range is not a spending limit. Prices and capacity can change.
Use the default SkyPilot security group and a common private subnet so
the clusters can communicate. The task requests no public service
ports. PostgreSQL uses password authentication on the private subnet.
Use disposable test data only.

After k6 exits, the launcher drains the apps and their Collectors, stops
PostgreSQL and its Collectors, then stops the otelop host's Collector before
closing DuckDB. It downloads results via SkyPilot SSH and rsync. It requests deletion of
every cluster even if provisioning, the workload or collection fails.
Each cluster also has its own 60-minute deletion timer that starts
after provisioning and file sync, before installing the role's tools.
An interrupted launch can leave resources without a timer. After a local
disconnect or a cleanup error, check SkyPilot and EC2 for the cluster
names in the log and use `sky down` for any remaining clusters.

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

- `load.yaml` and `run.log` record the scenario, placement, estimate and k6 output.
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
