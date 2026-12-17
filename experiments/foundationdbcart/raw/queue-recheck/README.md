# Queue read passed, configuration acknowledgement timed out

The replacement reached FDB initialization and seeded 65,536 records (`earlythree-seed`).
There is **no measured 512/s comparison**. The recovered log ends at the
second placement sample. There is no admitted workload stage, audit,
latency, k6 or ACK result, valid throughput ratio or recovered DuckDB.
The second configuration was never requested.

## Observer change

The [previous run](../noble-queue/README.md) passed the default 15 s
subprocess timeout to the first queue call. Its uncaught TimeoutExpired
triggered unconditional cleanup. SkyPilot 0.14.3 queue reads job state,
including completed jobs by default. The updated observer keeps matching
the specific job ID and accepts the progress prefix before JSON. It uses
the 60 s queue timeout in #222 (e74ade8, tests/load/skypilot/plan.py),
with at most three attempts and two-second pauses as in 8a67069. Each
attempt is clipped to the same absolute deadline. Only a queue timeout
is retried. Failed jobs, malformed replies, launch and exec errors and
interrupts are not retried. The snapshot and cleanup paths are retained.

The no-network fake-CLI suite reproduced both initial and later queue
timeouts. 62 tests passed before acquisition. The real queue succeeded
on the first try. After this attempt, failure handling was adjusted to
also save a bounded diagnostic tail after an exec timeout without
resubmitting it. All 63 tests then passed, including single submission,
deadline exhaustion, interruption, terminal failure and cleanup.
The post-run change has only been tested offline.

## Timeline on 2026-12-15 UTC

* The clock began at 02:27:16.095 with the previous Ubuntu launch.
  Its termination was verified and refreshed status was empty. The
  deadline remained 02:49:16 for work, 02:52:16 for recovery and
  02:57:16 for removal. At the new request there were 759 s of work
  left for an estimated 655–751 s. See [the registration](PRECOMMIT.md).
* The first launch entry in API history (`requests.json`) is the dry
  run and the second is the single replacement request. SkyPilot
  automatically moved from unavailable eu-west-3c to eu-west-3b.
  Three c7i.xlarge Spot machines with Ubuntu 24.04 containers reached
  UP with 13-minute autodown and all three reported ready.
* The queue request was created at 02:40:42.098 and the subsequent
  main-job log read at 02:41:02.474. These are creation times. The
  API did not return exact request completion times.
* The configure exec request at 02:41:27.574 succeeded on the server.
  Its following log stream at 02:41:57.210 was cancelled. The enclosing
  CLI call exceeded 45 s. The seed confirms the command took effect.
  It was never resubmitted. SkyPilot 0.14.3 exec streams logs unless
  detached. A successful submission alone cannot prove a stop barrier.
* Drain exec at 02:42:12.940 also shows SUCCEEDED followed by a
  cancelled log request. The client timed out before export, so no
  receiver flush or DB integrity claim is possible. A separate read
  of job 1 at 02:42:22.410 recovered the initial placement (`placement.json`)
  and monitor coverage (`monitor.json`). A subsequent sync-down was
  cancelled. No additional control job was submitted.
* Both snapshots showed double ssd-2 and initializing. Storage bytes
  by rank were 32,217,750 / 32,217,750 / 0. The third process was
  present but empty at those instants. Movement counters were absent,
  not zero. No later preflight or key-sample check was recovered.
  Process samples include otelop, the three Collectors and PostgreSQL.
  These are container processes before the workload.
* Targeted down began at 02:42:58.232. Its local 25 s wait timed out,
  but the API recorded success. Refreshed status and cost-report
  verified absence and TERMINATED at 02:43:29.893, 974 s after the
  original request. No further acquisition occurred.

The conservative estimate for this remaining window plus all three
prior groups was USD 0.158736. SkyPilot reported 405 s and USD 0.00972
compute. Adding USD 0.02 per node-hour gives USD 0.01647 for this group,
USD 0.036212 across four groups and USD 0.210380 across 17 rows in the
rolling day. This excludes transfer, taxes and unreported costs.

## Offline restoration

From experiments/foundationdbcart verify the saved evidence and
reconstruct the exact run files without executing the expired plan.

```sh
python3 -IBS lock.py bash capacity-unit.sh
d="$PWD/raw/queue-recheck"
(cd "$d" && shasum -a 256 -c MANIFEST.sha256)
tmp=$(mktemp -d)
cp capacity.py capacity_cli.py capacity.yaml "$tmp/"
(cd "$tmp" && patch -p0 < "$d/runtime.diff" &&
  head -4 "$d/observed.sha256" | tail -3 | shasum -a 256 -c -)
```

The ignored .local/queue-fix directory with a random suffix holds the
test transcripts. Its pair directory contains the private run bundle,
diagnostic-main.log and extracted partial files. Run shasum -a 256 -c
against observed.sha256 there to verify the original data. Machine
paths and raw network addresses are omitted from the archived extracts.
