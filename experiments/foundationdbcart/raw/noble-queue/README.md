# First queue call timed out after the Ubuntu container launch

On 2026-12-15 the controller stopped before the first configuration
barrier. There is no comparison. Neither owner count reached the
controller's configure command, so no seeded keys, verified placement,
movement or per-owner read/write evidence, 512/s stage, high-rate stage,
SQL/ACK audit or capacity ratio exists. Successes, misses, errors,
latencies, backlog and resource samples are unavailable. No original
DuckDB was recovered. The presence of any remote spans or metrics is
unknown. No data from previous workloads is used.

## Timeline in UTC

* The SkyPilot 0.14.3 API recorded a dry run at 02:26:26.365. It selected
  eu-west-3c automatically. The first sky.launch entry chronologically
  in requests.json is this dry run. The second is the only acquisition.
* The controller armed at 02:27:16.095 and the server received the
  launch at 02:27:18.089. SkyPilot reported three Spot c7i.xlarge
  instances, Ubuntu 24.04 Docker startup and workdir sync, then
  detached setup and submitted job 1. The controller saved UP status
  and a 23-minute autodown at 02:30:53. Setup completion is unknown.
* At 02:30:54.365 the first sky.queue request reached the server.
  In capacity_cli.py, collect calls sky with a 15 s subprocess timeout
  that includes CLI startup. The client raised TimeoutExpired. The
  exception escaped to the existing unconditional cleanup path.
  No job.log existed, so the partial snapshot path did not run.
* The controller started targeted cleanup at 02:31:10.374. The server
  recorded sky.down at 02:31:11.507. Its final queue status was
  CANCELLED. The API log says cancelled by user but gives no separate
  evidence of a manual action or the reason for the delay.
* A diagnostic sky.logs request at 02:31:18.093 reported the cluster
  absent after down had already started. That message does not establish
  a Spot interruption. No extra job or replacement group was requested.
  The refreshed status was empty and cost-report showed TERMINATED by
  02:31:29.242, 253.15 s from arming. An independent status check
  confirmed absence. The underlying reason queue did not respond in
  time is unknown. A setup failure cannot be inferred from this trace.

## Budget and planned work

The rate in the staged experiment was explicitly set to 512/s for both
early widths. The original branch default remains 64/s. The initial
pair had to be independently audited before any sweep. The time budget
was shortened to 20 minutes through work plus three to capture and five
for removal. At USD 0.0212 per node-hour plus 0.02 for disks and
addresses the 28-minute estimate was USD 0.05768. At the catalog maximum
of 0.1146 it was 0.18844, or 0.199873 including the previous 0.011433.

The new row reports 242 s on three nodes, USD 0.00427533 compute plus
0.00403333 allowance. With both previous groups this is USD 0.01974167.
The rolling day estimate moved from 0.18560117 for 15 terminated rows
to 0.19390983 for 16 rows. Guard values use the higher 0.96 prior floor.
Taxes, network transfer and unreported charges are outside the model.

## Offline restoration

The private copy is .local/measured-noble.L8CXL1 in this experiment.
The isolated suite passed 59 tests with expectations for the shorter
clock and early rates. Fixture output is not workload evidence. The
archive omits machine paths, request IDs and request bodies. From the
experiment directory at this commit, reconstruct the exact runtime
parameters without provisioning anything.

```sh
d="$PWD/raw/noble-queue"
(cd "$d" && shasum -a 256 -c MANIFEST.sha256)
tmp=$(mktemp -d)
for f in capacity.py capacity_cli.py capacity.yaml; do
  git show "9a090f8:experiments/foundationdbcart/$f" > "$tmp/$f"
done
cp "$d"/{PRECOMMIT.md,bundle.sha256,estimate.json,precommit.sha256} "$tmp"
(cd "$tmp" && patch -p0 < "$d/parameters.diff" && shasum -a 256 -c precommit.sha256)
```

The original ignored bundle is under the private copy's .local/bundle.
Check it against bundle.sha256. Rebuilding uses the cached prerequisites
in CAPACITY_DAEMONS.md and the Ubuntu image in raw/capacity-noble.
Only capacity.py differed from that bundle. The controller, receipt
rules, image and monitored roles were not changed in the repository.
