# Configure FDB inside the running three-rank job

## What the saved run proves

On 2026-12-15 the local API history (`requests.json`) and request logs
show submission of configuration signal job 2 at 02:41:27.574 UTC.
The server returned HTTP 200 to the result read at 02:41:57.190.
The attached log request began at 02:41:57.210, about 29.6 s into a
45 s subprocess budget. The timeout (`../queue-recheck/lifecycle.log`)
was followed by submission of drain job 3 at 02:42:12.940.
Its result read returned at 02:42:42.925 and its attached log request
began at 02:42:42.949. Both attached reads ended CANCELLED. The
independent read of the main job at 02:42:22.410 succeeded. These are
request times. The records lack exact cancellation times and terminal
queue states for jobs 2 and 3.

In the installed SkyPilot 0.14.3 source, client/cli/command.py exec
follows submission with tail_logs unless detached. The /logs handler
in server/server.py registers task.cancel on response completion.
server/requests/executor.py records CancelledError on client disconnect
as a cancelled request. This fits a timed-out CLI closing its stream.
The records do not prove which side closed first or a failed remote job.

Job 1 on rank 1 printed Database created. The recovered seed matches
the archived result (`../queue-recheck/earlythree-seed`) byte for byte.
In _dense/capacity_seed_test.go the 64 counters sum to 65,536 after
committed FDB batches, checkpoints, the SQL receipt copy and totals
insert. The seed-only branch of TestCapacityRun then returns. This
proves that the rank-1 signal took effect. It does not prove all three
signal commands exited zero, final placement, an application stage or
a post-load audit. Both samples (`../queue-recheck/placement.json`)
were initializing with zero stored bytes on rank 2. No capacity or
DuckDB result can be recovered from that observation.

## Changed control path

* The existing YAML run launches capacity.py on all three ranks.
  Rank 1 waits for the generation's expected transaction and storage
  listeners, then runs fdbcli configure exactly once. A nonzero exit
  or a reply other than Database created stops the block before seed.
  Listener reachability alone cannot qualify a block. Fresh FDB topology,
  actual key owners before k6, the audit, three matching rank records
  and per-owner traffic checks remain required. A placement rejection
  stays rejected even if the independent next width can run safely.
* As in #222 (e74ade8, tests/load/skypilot/plan.py), the controller
  checks the numeric job ID in the CLI queue. Release, next-generation
  start and drain use one detached exec each. The exec receipt is
  Job submitted, ID, whereas launch also prints a Job ID hint. Every
  release rank checks the actual stopped record against its generation
  and SKYPILOT_NODE_RANK in the command. The next generation requires
  SUCCEEDED for that exact three-rank job. Missing or ambiguous IDs,
  failures and interrupts do not trigger a second submission.
* The main job still supplies evidence through non-following log reads.
  Only the encrypted original DB export still needs an attached exec
  stream, as in #222. It requires a closed receiver, no WAL and the
  authenticated end frame. A lost stream can still prevent recovery.
  The shared clock budgets 22 minutes including procurement, 3 minutes
  for drain and recovery (110 seconds reserved for export), then 5
  minutes for teardown. An early failure also caps recovery at 3 minutes.

## Offline reproduction and remaining checks

From experiments/foundationdbcart with the established shared lock,
cached test image and private staged bundle, run

```sh
test -f "$LOAD_LOCK" || exit 1
python3 -IBS lock.py bash capacity-unit.sh
(cd .local/bundle && shasum -a 256 -c ../../raw/in-job-setup/bundle.sha256)
```

73 isolated tests passed (`units.log`). The fake CLI reproduced the old
45 s timeout. A synthetic seed prefix progresses through the 512/s
three-owner and two-owner audits in order. The shell test rejects stale
or wrong-rank stop records. The full fake six-block path exercises a
stub snapshot and targeted cleanup. No real CLI, network, cloud, FDB,
k6 or telemetry data transfer participated in this validation.

Only capacity.py changed in the ignored 15-file bundle. The two cached
gzip files expand to the existing gateway and systemtest binaries.
Rebuild from the cached materials with capacity-build.sh under the same
lock if the bundle is absent. Restore the previous experiment from
fe48fc2 before applying its historical runtime.diff. Never reuse its
expired clock. The source default remains 64/s for the two early blocks.
For a separately authorized 512/s pair, set common_rate to 512 in the
private copy of capacity.py and restage that same file before planning.
Confirm new deadlines, empty status, Spot price and budget first. Actual
multi-host readiness, queue receipts, both placement and durability
checks, and reading the recovered native DB still require a live run.
