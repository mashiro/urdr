# One Spot group, setup failed before either 512/s block

On 2026-12-15 UTC the single SkyPilot 0.14.3 launch reached three
c7i.xlarge Spot instances in eu-west-3c. The YAML requested AWS with no
region or zone constraint and one 50 GB medium disk per node. SkyPilot
selected the placement by price. Job 1 ended in FAILED_SETUP before the
YAML run step. SkyPilot reported one worker with PID 2526 and exit code 1.
The failure is in setup. The specific command and rank are unknown.

There were **no workload observations**. Neither width reached data
placement, the 512/s run or SQL/ACK audit. No in-window successes,
latencies, missed arrivals, failures, backlog, movement, ownership, CPU,
saturation, capacity or ratio can be reported. No original DuckDB was
produced or recovered. No spans or metrics can be verified for this run.
There was no second launch. Earlier workloads are excluded.

## Evidence

- PRECOMMIT.md and precommit.sha256 record the order and unmodified
  acceptance criteria before acquisition. The operator changed only the
  two early stage rates from 64 to 512 in a private copy of 9ee0479.
  Each phase was to have its own audit, with the two stages sharing one
  native otelop file. The 58 passing offline tests used fixtures and a
  fake CLI and did not exercise remote installation.
- The staged files for setup and telemetry were checked against the
  standard #222 path (e74ade8). The 15-file bundle matched
  raw/capacity-otel/bundle.sha256 apart from capacity.py. Setup installs
  FDB, the per-host Collector, mise and pitchfork, then the pinned tools.
  The run path uses mise daemons, App OTLP, direct k6 OpenTelemetry
  export and ordered drain before encrypted native file transfer.
  These were preflight checks only.
- Times below come from the local controller and logs, not VM clocks.
  It armed at 01:59:31.902. UP was saved at 02:01:03. FAILED_SETUP was
  recorded by 02:01:28. The partial snapshot drain timed out because no
  run step had created the drain markers. The targeted down began at
  02:02:14.849. The refreshed status was empty and cost-report showed
  TERMINATED by 02:02:34.026, 182.12 seconds from arming. This was within
  the single 22 + 3 + 5 minute limit. The watchdog also recorded costs.
- capacity-node.sh redirects install output to the host's workdir
  setup.log. The standard job log shows the exit code. The setup log
  returned by sky logs --sync-down had zero bytes (synced-setup.log).
  A read-only three-rank sky exec to tail the workdir log lost its log
  stream to teardown. No diagnostic was recovered from it. There is no
  evidence identifying a failed download, dependency, or Spot loss.
  To distinguish these in a future authorized run, preserve the failing
  setup step and a sanitized error in the standard SkyPilot log.
- plan.log rounds the hourly group quote to USD 0.06. Catalog per-node
  hourly prices ranged from 0.0212 to 0.1146. For three nodes for half
  an hour plus 0.02 per node-hour for disk and address, the estimates
  were 0.0618 to 0.2019. The pre-launch rolling 24 hours totaled
  0.12351817 compute + 0.050650 allowance for 13 groups. The guard used
  the higher 0.96 prior floor. The new row charged an estimated 172 s
  at 0.0212 per node-hour, 0.00303867 compute + 0.00286667 allowance.
  The 14 terminated rows at removal totaled 0.1800735 including this
  allowance. These figures are estimates, excluding taxes, transfer and
  charges not visible to SkyPilot. cost.json selects overlapping rows
  from two days and labels unrelated groups anonymously.

## Offline restoration

Run from the experiment directory. Verify the saved observations and
reconstruct the two run-specific sources outside the checkout. This does
not launch a job. The manifest covers the evidence files, excluding
itself and this narrative. Machine paths are redacted in the excerpts.

```sh
(cd raw/crossover512-setup && shasum -a 256 -c MANIFEST.sha256)
tmp=$(mktemp -d)
for f in capacity.py capacity_cli.py; do
  git show "9ee0479:experiments/foundationdbcart/$f" |
    sed 's/levels = \[64\]/levels = [512]/' > "$tmp/$f"
done
shasum -a 256 "$tmp/capacity.py"
grep '  capacity.py$' raw/crossover512-setup/bundle.sha256
```

The private run directory is .local/crossover512.7USN9h. It contains the
two modified sources, the original logs, offline test logs, the actual
.local/bundle and .local/urdr-width-1797299906. From that private
directory check the payload with
`(cd .local/bundle && shasum -a 256 -c ../../bundle.sha256)`.
These ignored files are machine-local. A Git archive preserves the
observations and recipe, not the compiled binaries. See CAPACITY_DAEMONS.md
for the cached build prerequisites. Do not treat the private raw fixture
directory as output from this job.
