# Distributed cart load test on AWS Spot

Edit [load.yaml](load.yaml) to choose the number and type of PostgreSQL
hosts, application replicas and k6 generators. All three roles run on
separate hosts. Each run starts with empty databases.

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
the Linux amd64 application locally, creates three SkyPilot clusters, and
saves the k6 log under `results/`. Each role receives only its own files.
The PostgreSQL and k6 hosts install their tools with mise. The database
password is generated for each run and passed as a SkyPilot secret.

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
the three clusters can communicate. The task requests no public service
ports. PostgreSQL uses password authentication on the private subnet.
Use disposable test data only.

The launcher requests deletion of every cluster when k6 exits or a launch
fails. Each cluster also has its own 60-minute deletion timer that starts
after provisioning and file sync, before installing the role's tools.
An interrupted launch can leave resources without a timer. After a local
disconnect or a cleanup error, check SkyPilot and EC2 for the cluster
names in the log and use `sky down` for any remaining clusters.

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
