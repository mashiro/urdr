# Seven-host continuous run on 15 December 2026

**No measured window was recovered.** SkyPilot reported one or more
terminated nodes before the controller could observe job 1 running.
There is no authenticated DuckDB, per-rate timing, ACK, FDB placement,
service traffic, host measurement or SQL audit for this run. An empty
stage list does not mean zero throughput. No saturation point or
difference from [4c24f34](../ascent/README.md) can be inferred. The
two windows in [the earlier run](../seven-receipts/README.md) belong
to a different execution and are excluded.

## Timeline

All times are JST. Execution urdr-width-1797321100 used 63ecd69.
See request submissions (`requests.json`), file times (`times.json`)
and controller excerpts (`lifecycle.txt`). Request status refers to
the CLI operation. A detached launch success does not establish
successful application setup or execution.

- At 16:51:46 the dry run selected eu-west-3c. The guard armed at
  16:51:51 and the only real launch request arrived at 16:51:52.
  SkyPilot reported insufficient capacity there and selected
  eu-west-3b within that same request. No replacement was requested.
- Container initialization (`container-starts-jst.json`) finished
  between 16:53:32 and 17:01:41. The workdir synced and setup
  detached. At 17:03:54 the launcher returned job ID 1. At 17:03:57
  the controller confirmed seven Spot nodes UP with automatic
  deletion (`group.json`).
- All three queue requests failed, including one diagnostic query.
  The diagnostic (`queue.txt`) reported INIT. The controller retried
  observation and refreshed status. The explicit termination
  report (`node-loss.json`) at 17:04:32 triggered fallback capture at
  17:04:34. The periodic loop only starts after RUNNING is observed.
  No progress snapshot was taken. The failed rank, termination cause,
  exact loss time and how far remote setup progressed are unknown.
- The normal drain and fallback file export requests both failed.
  The diagnostic job log request was cancelled during cleanup.
  Targeted down began at 17:05:00. At 17:05:29 the controller
  confirmed absence and TERMINATED (`verified`), 819 seconds after
  arming. Global refresh (`active-after.json`) showed zero active.
  No workload was resubmitted.

## Cost and replay

Prior and final estimates (`costs.json`) use the last 24 hours of
SkyPilot cost history plus USD 0.02 per node-hour. At USD 0.0288
per node-hour, 809 seconds for seven nodes cost USD 0.045304 plus
USD 0.031461 allowance, total USD 0.076765. Rolling estimate
USD 0.565885. Unobserved transfers, tax and provisioning overlap
are outside these estimates.

The preflight (`preflight.txt`) records roles, workload, cadence and
deadlines. See [the controller procedure](../../CAPACITY_CLI.md).
At 63ecd69 the prepared continuous binaries matched the corresponding
b8743a1 build. The 15 deployed file hashes are in bundle.sha256.
Private originals remain in experiments/foundationdbcart under
.local/urdr-width-1797321100 and .local/continuous-live.
There is no database file to restore.

From this directory, verify the sanitized records offline.

```sh
shasum -a 256 -c MANIFEST.sha256
python3 -B - <<'PY'
import json
from pathlib import Path
read = lambda p: json.loads(Path(p).read_text())
assert read('before.json') == read('active-after.json') == []
assert read('verified')['status'] == 'TERMINATED'
assert read('results.json')['node_loss_reported']
assert read('results.json')['stages'] == []
assert read('results.json')['audit'] == 'unconfirmed'
assert read('results.json')['placement'] == 'unconfirmed'
print(read('costs.json'))
PY
```
