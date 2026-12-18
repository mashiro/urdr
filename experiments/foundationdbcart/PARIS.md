# Paris storage comparison

> Historical record. For offline replay, use the recorded revision or
> `34d20af` for retired scripts. For new runs see [Fleet and SSM](../../tools/fleet/CAPACITY_FLEET.md).


## Frozen before provisioning

Run one SkyPilot request for three c7i.xlarge Spot nodes in
eu-west-3b with 50 GB medium disks. Use the Ubuntu image recorded
for the previous Paris group in SkyPilot. No fallback, managed
recovery, replacement or on-demand. The SkyPilot plan shows USD
0.09 per fleet hour. Its catalog maps 3b to euw3-az2 at USD 0.0281
per machine hour. Use USD 0.02 per machine hour for disk and address.
At 30 minutes this is USD 0.07215, or USD 0.07635 at the most expensive
Paris Spot rate in the catalog. The prior day had 14.64833 machine
hours and USD 0.667205 compute, about USD 0.960171 including those
extras. Guard against USD 3 cumulative. Estimates exclude transfers
and taxes.

Use only paris.py for this authorization. Start the wall clock before
the actual request. An independent, detached local process must signal
readiness first. It tracks elapsed time and projected cost every minute
and runs name-scoped down if orphaned or at 26 minutes. The main alarm
interrupts work at 25 minutes and runs down in finally even on failure.
Check status and cost-report immediately after down. Only teardown
can be retried. Configure SkyPilot autodown at 25 minutes with wait_for
none as another backstop. Bound the remote setup and foreground
monitor to 24 minutes from job start. The App block gets the remaining
local work budget minus 30 seconds for log capture, including setup,
warmup, load, audit and transfer in the 30-minute envelope. No remote
timer is assumed to cover provisioning. No extension.

Keep the [capacity gates](CAPACITY.md) and [early evidence](CAPACITY_LIFECYCLE.md).
A has storage on ranks 1 and 2. B adds rank 0 on the same three
machines. The real writer, Gateway, proxy, driver, SQL and subscriber
remain on rank 0. Use fresh seeded databases, 64 logical shards,
10 s warmup and 40 s measured per rate. First audit 64/s separately in
each topology. Budget the main ABBA as two matched increasing sweeps
at 256, 512, 1024 and 2048/s and then the original descending boundary
selection in both arms. This saves the repeated low-rate slots to fit
the hard limit. No early result counts as a repeated boundary.
An incomplete block cannot qualify. Report censored evidence separately.

## Outcome on December 15, 2026 JST

**No independent-host comparison could run.** The single real request
for the group returned InsufficientInstanceCapacity. The request
history (`raw/paris/requests.json`) contains two successful plans and one
failed non-dry submission with retry_until_up false. The provision
excerpts (`raw/paris/provision.log`) contain five internal capacity errors,
MinCount and MaxCount both three, no instance IDs and metadata removal.
The three nodes in cost-report are the requested count. Zero machines
were observed starting. No zone fallback, additional allocation,
replacement or recovery was attempted.

| Time JST | SkyPilot or supervisor event |
| --- | --- |
| 00:07:47.242 | Local deadline armed and independent guard (`raw/paris/guard.log`) ready before submission |
| 00:07:47.320 | Actual request accepted by local API |
| 00:07:54.193–00:08:00.033 | Five internal failures for the same group |
| 00:08:02.397 | SkyPilot removed failed cluster metadata |
| 00:08:02.654 | Request ended with failure |
| 00:08:02.885 | Name-scoped down invoked. SkyPilot had already forgotten the name |
| 00:08:08.659 | Status confirmed absence |
| 00:08:10.637 | Cost-report showed TERMINATED, 15 s and USD 0.00036 estimated compute |
| 00:08:11.026 | Cleanup checks finished 23.78 s from timer start |

The lifecycle (`raw/paris/lifecycle.log`) includes the second dry run,
the actual submission and cleanup. A second status check returned
zero matching clusters. A second 24-hour cost-report check returned
12 entries, USD 0.66756467 compute and 14.66083 requested node-hours.
Even charging extras on failed request intervals gives approximately
USD 0.96078 including disk and addresses, below USD 3. This includes
the prior spend once. It is an estimate, not a bill.

| Comparison | Available evidence |
| --- | --- |
| A and B early 64/s | No setup, FDB placement or audited carts |
| Matched rate steps and reverse order | No successes, p95/p99, missed arrivals, errors or backlog samples |
| Limiting layer and scaling ratio | Unknown. No host counters, saturation or repeated passing boundary |

Do not substitute the earlier shared-machine tests for these missing
observations. The early-pair and remote deadline paths were tested with
fakes only. Real failure cleanup ran, but no deadline had to fire.

## Restore and verify offline

The experiment changes are in 621d1be and the following evidence
commit on mashiro/urdr-fdb-scale-verdict. Keep that branch reachable.
Use a new path with `git worktree add --detach NEW_PATH mashiro/urdr-fdb-scale-verdict`.
From experiments/foundationdbcart in that checkout run the following.

```sh
python3 -B -m unittest paris_test capacity_lifecycle_test capacity_test capacity_report_test capacity_shared_test triad_test system_hosts_test
bash -n capacity-node.sh
python3 -B - <<'PY'
import json
from pathlib import Path
root = Path('raw/paris')
actual, = [r for r in json.loads((root/'requests.json').read_text()) if not r['dryrun']]
assert actual['status']=='FAILED' and not actual['retry_until_up']
assert (root/'provision.log').read_text().count('InsufficientInstanceCapacity')==5
log=(root/'lifecycle.log').read_text()
assert actual['request'] in log and 'TERMINATED' in log
assert float(log.split(' seconds ')[-1].splitlines()[0]) < 1800
PY
```

The plan (`raw/paris/plan.log`), lifecycle and request fields omit ANSI
formatting, personal identifiers and unrelated configuration. No private
cluster data or credentials are required. The staged executables matched
the previous binary digests. The new bundle hashes (`raw/paris/bundle.sha256`)
include the changed App timeout script. Rebuilding uses the existing
CAPACITY.md offline build steps, with the new capacity-node.sh. For
provenance the run used the configured SkyPilot interpreter with
paris.py, a fresh urdr-paris name in .local/paris-name and one explicit
launch. This authorization is spent. Offline replay does not invoke
the launcher. No full repository or load test ran in this continuation.
