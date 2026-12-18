# Archived CLI validation

> Historical record. For offline replay, use the recorded revision or
> `34d20af` for retired scripts. For new runs see [Fleet and SSM](../../tools/fleet/CAPACITY_FLEET.md).

## Historical offline checks against installed 0.14.3

These observations predate the isolated follow-up. The follow-up used
only static source comparison, fake CLI responses and archived records.
Live queue scheduling, log delivery, actual pricing, placement, failover
and cleanup still require an independently authorized run. An interrupted
job can lose any monitor sample or frame it had yet to publish. The
`verified` file records teardown alone.

In a temporary HOME with network and child process creation denied,
the installed task and resource schemas accepted this YAML. The task
parser returned three nodes, c7i.xlarge, Spot true, no region or zone
and 25-minute autodown. Click parsed the plan, launch, exec, queue,
log snapshot, API, status, cost and down arguments without invoking
the commands. The eight exclusions were present in the simulated client
configuration. The schema rejects task or resource keys for deadline,
timeout, max_run_duration, max_total_nodes and max_attempts.

SkyPilot's local Ray code generator emitted three STRICT_SPREAD
bundles requesting 0.5 CPU each. The short release job uses the same
default. Together they request 1 of 4 logical CPUs on each machine.
The FIFO scheduler's pre-resource set contains PENDING only. The
running main job therefore does not reserve every CPU or block a
subsequent job by status. References in the installed package are
`backends/backend_utils.py:148,4843-4868`, `backends/task_codegen.py:450-477,554-583,641-686`,
and `skylet/job_lib.py:275,309-342`. The release remains bounded because
real scheduling latency, resource loss and transport behavior have
not been tested. The CLI documents interrupted requests continuing
at `client/cli/command.py:342-360`, pre-execution failures at
`1288-1307` and job log scope at `2821-2843`. See
`backends/cloud_vm_ray_backend.py:1360-1410,3627-3637` for internal
failover and `execution.py:638-728` for the installation of autodown.

No live SkyPilot, cloud, application workload, dependency change or
repository-wide heavy check was used for this migration.


### Historical checks before stage receipts

The archived shared-lock command ran 61 tests in 1.74 seconds. The fake
CLI replay used the recorded status (`raw/seven/unhealthy.json`) after
missing queue data and a timeout, with no interruption notice and both
recovery commands unavailable. Other cases covered temporary observation
loss, a damaged sampler preceding intact files, an interrupted audit,
a late export, and normal shutdown. No live SkyPilot command was used.

The existing closed **three-host** DB was also replayed in an isolated
temporary copy of the test sandbox with 128 MiB tmpfs. Both the normal
AES-GCM round trip and an interruption after the last frame reproduced
all 17,838,080 bytes. Truncation and tag corruption failed closed.
The test only used this DB as a byte fixture. Its original read-only
SQL output matched the saved reference. With that private file present,
run the following in the experiment directory to recheck the fixture.

```sh
DB=.local/urdr-width-1797307027/otelop-0/otelop.duckdb
test -f "$DB" && test ! -e "$DB.wal" || exit 1
echo "fd1e2187dd4859e244b64399a2a36363219b2e260eaaa363ea0d17ba4e531b66  $DB" | shasum -a 256 -c - || exit 1
python3 -IBS lock.py duckdb -readonly -no-agent -init /dev/null "$DB" < raw/ascent/check.sql | diff raw/ascent/observed.txt -
```
