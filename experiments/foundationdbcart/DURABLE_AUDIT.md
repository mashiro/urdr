# Post-load audit on 50e5aea

This report describes the original in-memory run. The current local test
uses [partitioned scratch files](AUDIT_SCALE.md) and retains the same
completion marker, threshold status and fault checks.

## Failure model and acceptance criteria recorded before implementation

[Local commit](LOCAL_COMMIT.md) shows how a successful transaction retried
as a replay skips the gateway increment. SQL can commit before Ack and a
subscriber restart can redeliver. [Arrivals](ARRIVALS.md) also lost evidence
when a failed threshold stopped a run. Preserve the load exit status even
if the audit fails. Never infer delivery from the in-memory counter.

Use a fresh isolated cluster per scenario. Once writers stop, require a
nonempty stable feed with its last stamp acknowledged within a deadline.
Scan all ranges in bounded pages with fresh transactions. Require unique
stamps and stream versions, contiguous versions through each head, identical
feed and history records, one matching successful outcome per event, exact
SQL receipts including quantities, per-SKU totals, and a single progress
row matching count and terminal stamp. Report counter drift separately.
Reject malformed data, incomplete scans, timeouts and equal-count substitutions.

Exercise the existing replay and blocked-Ack restart injection, a short
low-rate run with a deliberately impossible threshold, and isolated negative
checks. Record elapsed post-load time separately. Keep the serial command
path and synchronous durability settings unchanged.

## Local reproduction

From a fresh checkout in `experiments/foundationdbcart`, use a local Docker
Desktop socket, installed Go, buf and Python, cached modules and existing
images urdr-fdb748, postgres:19.0 and grafana/k6:2.4.0. The build uses
`.local` and a network-disabled container. The trials use random internal
networks without published ports, one FDB single SSD process and a fresh
PostgreSQL volume each. The runner checks free space and VM memory pressure
around audits and during load using the read experiment guards.

```sh
set -eu
python3 -B -m unittest discover -p '*_test.py'
bash local-build.sh
docker run --pull=never --rm --network none -v "$PWD/.local/check:/check:ro" \
  urdr-fdb748 /check -test.run='^TestReceiptIdentity$' -test.v
python3 -Bu durable_audit.py fault
rc=0
python3 -Bu durable_audit.py threshold >.local/threshold.log 2>&1 || rc=$?
cat .local/threshold.log
test "$rc" = 99
grep -F "thresholds on metrics 'cycle_starts'" .local/threshold.log
grep -Fx 'durable OK events=200' .local/threshold.log
grep -F 'streams=20 units=180 ' .local/threshold.log
```

The fault runner expects specific audit failures and exits zero only after
checking each. The threshold runner deliberately retains k6 failure. Check
both the exit code and the audit output. For another isolated local stage,
pass `audit_failure=True, post_load=durable_audit.post_load` to
`local_commit.stage` and propagate its return code. This replaces the
counter-based audit for that stage only. All checks are cumulative on
the current database. The audit runs after the API container is removed
for that stage. Existing runners retain their behavior.

## Scope

Only the standalone Go test reads durable data. It pages four FDB ranges
128 keys at a time, resumes strictly after the last key and processes each
page outside the retry callback. SQL rows stream in one read-only repeatable
read transaction. A 15 s Ack deadline, 30 s SQL context and 90 s Go test
timeout bound the work. Success requires both a clean process exit and a
single completion marker. A low gateway counter is diagnostic. An overcount
fails the runner separately.

The feed must be nonempty, append-only and quiescent. Tail and cursor
are checked again at the end. This is no cross-store snapshot. A later
commit or concurrent repair can invalidate the result. Comparison maps
use memory proportional to history and may exhaust the 512 MiB audit
container on large runs. Such a run is inconclusive. Rejections produce
no feed entry and are counted separately. Successful outcomes match by
stamp, stream and version. The feed lacks the request fingerprint and
command ID, so the audit cannot prove request identity or detect a write
absent from every store. A single local process cannot establish replica
failure tolerance, high-load performance or the cause of past counter gaps.
No 1,100/s rerun or repository-wide dependency and service checks were
attempted under the offline constraint.

## Observations

Selected final log lines (`raw/durable-audit.log`) cover two fresh runs.
Post-load wall times include Docker startup, drain, comparison and exit.
They exclude the existing three-second sampling loop, snapshot, API removal
and resource checks. Both runs checked fsync and synchronous_commit on.
Host free space stayed above 25 GiB at sampled boundaries. No guard fired.

| Scenario | Durable result | Audit wall seconds |
| --- | --- | ---: |
| SQL committed, Ack held | Timed out with empty cursor | 15.336 |
| Subscriber killed and restarted, command replayed | Same token, one receipt and unit, gateway zero, undercount one | 0.291 |
| Receipt cart replaced, count unchanged | Receipt mismatch | 0.242 |
| Receipt restored, total doubled | Total mismatch | 0.255 |
| Total restored, progress count zeroed | Progress mismatch | 0.330 |
| Forced threshold, 60 cycles/s for 3 s, four VUs | 200 events, 20 carts, 180 units, no counter drift | 0.269 |

The threshold run completed 180 cycles with zero drops and all 560 request
checks passing. Only the deliberately impossible cycle-start threshold
failed. The runner returned 99 after the successful audit. Feed, history
and outcomes each crossed a page boundary. These are single observations,
not throughput estimates. The offline Python suite passed 43 tests and
the Go receipt test rejected field substitutions and duplicate consumption.
