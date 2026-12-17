# Offline review after the ascent

The [measurement](../ascent/README.md) predates this cleanup. All raw
records remain unchanged. For the previous scripts and instructions
extract a private copy with
`git archive 4c24f34:experiments/foundationdbcart | tar -xf - -C "$copy"`
into an empty directory. Do not launch it. The original pre-mise local
switch fixture is at 7c0dc7a. The shared tests/load tree was untouched.

## Isolated results

Under the same host lock, use
`python3 -IBS lock.py bash capacity-unit.sh`. No cloud CLI, network,
real load, Go build or repository-wide tests were used for this review.
The before (`../ascent/offline.log`) run took 4.729 s for 72 Python tests.
The after (`green.log`) run took 1.667 s for 54, plus three setup fault
cases in the shell. The whole final command took 2.545 s. Python suite
times exclude container setup and shell cases. Single observations only.
The removed three-second sleep in the subprocess fake accounts for most
of the difference. The mocked clock tests still inject consecutive
timeouts, command errors and malformed responses, exercise all read
paths, and prove single submission and capture before cleanup.

Red (`red.log`) showed the hard minimum of six placement reads, the
inability to replay a third-read admission, the post-driver dependency on
subscriber log retrieval and the obsolete USD 0.96 minimum. The first
three trustworthy statuses now count. The model admits at 45 instead
of 90 seconds if immediately stable. It still requires three consecutive
fresh observations at 15-second intervals, up to ten attempts. Movement,
identity changes and stale samples still break the sequence. In the actual
ascent the first two were initializing and the third was moving. This
change would have saved **zero** waits on that input. No new elapsed
deployment time was measured.

## Scope and reasons

* The tracked rotation study required 60 s of low VM pressure after
  memory trouble. An ignored local wrapper called that watch before one
  attempted build (60.44 s quiet interval). Neither the build script nor
  unit command called it. The failed output was unused. Remove its other
  capacity caller, the retired shared-host driver, together with the
  unused local and switch fixtures. They invoked deleted db/app commands
  or pre-mise child handles. Keep the independent rotation study, the
  shared lock, isolated container resource limits and historical logs.
* Remove disabled Paris and pool stubs, their source-shape assertions,
  stored price/order and launch-history assertions, the obsolete reverse
  schedule and four-block reducer. There was no completed such block set.
  Keep the interrupted shared-host reader, previous job-log reader for
  saved intervals, and the actual wrong-owner and three-owner replays.
  Exercise committed errors on the new six-rate record. The checked
  end audit rejects altered SQL, ACK, loss and uncertainty counts.
* Keep the fake executable for command shape, cost planning, one group,
  launch failure, credential controls, encrypted recovery and teardown.
  Merge duplicate log-read and frame tests. Verify private HOME and
  inherited state at the mock mise process instead of matching source.
  Keep teardown retries, orphan, deadline, stale run, signal, missing
  evidence, malformed transfer, original DB and WAL cases. Use the
  actual rolling rows plus ancillary costs. The USD 0.2019 group and
  USD 3 day limits are unchanged. The expired prior could never trip
  the day limit with an allowed group.
* Remove the unrelated kill-plan check from VM startup. The offline
  builder selects five relevant Go checks instead of nine. ID layout,
  ownership, k6 receipts, scheduled timing and durable effects remain.
  Other suites retain their own plan, outage and recovery tests.
  The single-request smoke and context propagation checks are separate
  opt-in integration cases, outside the default unit run.
* Keep the sampler ready marker after the first flushed sample. Drop
  duplicate stdout samples, stage announcements, unused flags and the
  subscriber log fetch. Driver and sampler files carry complete lines
  even on interruption. Flush markers still guard the original receiver.
  Keep bounded readiness and listener ownership, one-second counters,
  10/30/49 s status samples, k6 pacing and request limits, the 10+40 s
  cohorts, drain and audit, the absolute deadline and named teardown.
  The guard's minute interval is budget logging concurrent with work.

The existing ignored bundle still describes the recorded run. Restage
the changed scripts before any separately approved deployment.
