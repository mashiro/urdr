# AddItem at the second Connect boundary

## Design and acceptance criteria before implementation

Base 1346f5b. The command error policy in docs/API.md treats Aborted and
Unavailable as operational failures. The forwarding section and forward.go
require deliberate adoption of remote errors. Forward also copies messages
and protobuf details. In this trial service.go exposes the FDB error text
on Unavailable and reports a stale head as Aborted. Neither message belongs
in the App response. Connect v2.1.0 connecthttp/error.go scrubs a remote
verdict to Internal unless the handler context has finished.

Keep adoption off by default. Enable it only in a private error overlay.
After the existing AddItem command returns, with a live context, replace
only remote Aborted and Unavailable with fresh local errors of the same
code, fixed public text and no details, metadata or cause. Preserve the
InvalidArgument path and pass through other errors, including lost
responses. Leave the five attempts, backoff, synchronous writes and all
other handlers alone. A 503 cannot establish whether a commit happened.

Require real HTTP 409 and 503 after five stale commits and five injected
lookup failures respectively, versus 500 for both in the original build.
Require 500 after synthetic loss of a committed response, 400 for changed
input and a 504 deadline control. Retain any deadline deviations separately.
Check the pre-replay audit, same-ID App 1 replay, App 0 confirmation,
versions, tokens, SQL effects and both latest reads. Reject duplicate effects
and any upstream detail in the new responses. Run controls only.

## Observations

Baseline (`raw/error-paths/original.log`) used binaries built from 1346f5b.
Opt-in (`raw/error-paths/public.log`) used the modified private overlay.
Both used fresh internal networks, four FDB processes with double
redundancy, one gateway, two Apps and a PostgreSQL subscriber. The driver
checked fsync and synchronous_commit on. No process interruption or load
generator was involved.

|Control|Lookup / commit calls|Baseline HTTP and code|Opt-in HTTP and code|
|---|---:|---|---|
|stale|5 / 5|500 internal|409 aborted|
|offline|5 / 0|500 internal|503 unavailable|
|lost|1 / 1|500 internal|500 internal|
|late|1 / 0|504 deadline_exceeded|504 deadline_exceeded|
|lost with changed quantity after replay|1 / 0|400 invalid_argument|400 invalid_argument|

App 1 advanced the cart before each stale commit. The five gateway version
checks returned Aborted. The offline control injected five typed FDB errors
(1031) through the gateway conversion function. This measures classification
only. The App does not inspect text or count attempts to infer the cause.
It checks the remote code after the existing retry loop. The public JSON
contained only code and message, with “cart version conflict” and “cart
storage unavailable” respectively. The gateway marked response headers and
trailers for those controls. Curl found no marker in the public headers.
Go tests supplied wrapped remote errors with private details and checked
the fresh errors for details and causes. Only conflict and offline failed
before the mapping was added. Cancellation, expired contexts, unknown,
internal, invalid and local errors were covered separately.

In both completed runs the first audit found seven events including
creation, with six one-unit adds (race-1 through race-5 and lost). The
gateway saved the lost token before replacing the real success with
Internal. Replaying all nine IDs on App 1 returned all six existing tokens
without committing, including lost at version 7. Only late, offline and
stale committed, at versions 8, 9 and 10. App 0 returned the same three
versions and tokens without a commit. Both subsequent audits found ten
events, nine units and unchanged feed tail within each run. TestLocalDurable
compared FDB history, heads, outcomes and feed with SQL receipts, progress
and totals after drain. Both Apps read nine units. The changed fingerprint
was rejected on lookup after the final audit. These are snapshot checks,
with no guarantee of atomicity across FDB and SQL. For ambiguous responses,
reuse the same ID and input. No automatic replay was added.

Two earlier baseline attempts are excluded from the paired ledgers.
One reached all three audits but failed the existing strict deadline
assertion. Lookup and App both logged deadline_exceeded while HTTP returned
500 internal. Connect checks its own handler context during serialization.
The traces do not establish its exact state then. Another attempt returned
504 but stopped at the memory pressure guard during the first audit.
The deadline assertion and pressure limits remain unchanged. This trial
does not establish a deterministic deadline response or diagnose past
interruptions.

## Offline reproduction

Run in Bash from experiments/foundationdbcart in a clean checkout with no
.local directory, installed Go and buf, cached modules and the two local
images below. Use a local Unix socket. Start with at least 16 GiB free,
maintain 12 GiB and check VM pressure before each run. Keep assertions on.
The original [control instructions](ERROR_PATHS.md#offline-reproduction)
still select the default behavior. For the exact historic baseline use
1346f5b for the first build and control in a separate clean checkout.
The following compares both modes on this revision.

```bash
set -euo pipefail
test ! -e .local
test -z "${DOCKER_HOST:-}"
[[ $(docker context inspect --format '{{.Endpoints.docker.Host}}') == unix:///* ]]
docker image inspect --format '{{.Id}}' urdr-fdb748 postgres:19.0
export BUF_DISABLE_VERSION_CHECK=1 GOPROXY=off GONOPROXY=none GOSUMDB=off GOTOOLCHAIN=local GOTELEMETRY=off
python3 -B -m unittest error_paths_test live_recovery_test stop_test drain_test partitioned_test online_test durable_audit_test
mkdir .local
for mode in control public; do
  df -h .
  docker run --pull=never --network none --rm urdr-fdb748 sh -ec \
    'grep MemAvailable /proc/meminfo; grep full /proc/pressure/memory'
  expose=False
  if [[ $mode == public ]]; then expose=True; fi
  sed -e 's/import sys, pathlib, gateway_arrivals; gateway_arrivals.instrument/import sys, pathlib, error_overlay; error_overlay.instrument/' \
      -e "/error_overlay.instrument/s/Path(sys.argv\[1\]))/Path(sys.argv[1]), expose=$expose)/" \
      local-build.sh | bash -s -- --gateway | tee ".local/$mode-build"
  build=$(awk '/^Windows build directory: / {print $4}' ".local/$mode-build")
  test -x "$build/check"
  docker run --pull=never --network none --rm -v "$PWD/$build/check:/check:ro" \
    urdr-fdb748 /check -test.run '^TestAddItemErrors$'
  python3 -B -u error_paths.py "$build" "$mode" >"$build/run.log" 2>&1
  grep -E '^(checked public |request |snapshot |latest |verified |durable OK )' "$build/run.log"
done
```

Each control has a 120-second watchdog and removes its own labeled
resources. Check the trial label from the internal line in each run log
against docker ps, volume ls and network ls before deleting only your
private build files. All four label checks here were empty after cleanup.
Host free space sampled around the runs was 24 GiB. All 38 focused Python
tests passed, including the historical control and fault ledgers. The
repository-wide check can fetch dependencies and start unrelated services,
so it was outside this offline experiment.
