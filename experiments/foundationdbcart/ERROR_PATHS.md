# Diagnosing AddItem failures after 355167a

## Predictions and rejection criteria recorded before implementation

The [first recovery run](LIVE_RECOVERY.md) lost three response bodies.
Its 25 conflicts and 23 transaction retries were global. Neither the
three HTTP 500s nor missing receipts identify their internal causes.

* internal/engine/engine.go defaults to five total attempts. In
  cluster_client.go executeRemote and command.patch each identified add
  looks up its decision before folding. Lookup and fold retry unavailable.
  Commit retries aborted or unavailable. Backoff is 30/60/90/120 ms,
  interrupted by context cancellation. Exhaustion returns the last error.
* _trial/service.go checks a recorded outcome before comparing the head.
  A stale version increments conflicts and returns aborted. A direct
  fdb.Error leaving the transaction runner becomes unavailable. Callback
  re-entry is a separate retry within one RPC. The transaction timeout
  is 15 seconds. Context is checked on callback entry, not continuously.
  A stamp future error after commit bypasses that conversion.
* Cached Connect v2.1.0 connecthttp/error.go scrubHandlerError masks a
  remote Connect error as internal unless the handler context is done.
  Plain context errors retain cancellation or deadline, other plain
  errors become unknown. _trial/app.go locally reissues invalid_argument.
  protocol_connect.go maps aborted to 409, unavailable to 503, internal
  and unknown to 500, invalid_argument to 400 and deadline_exceeded to
  504. Curl timeout is a separate client observation.

Predict five real stale commits can yield internal/500. Require five
aborted commits for that ID plus the App verdict and HTTP evidence.
Distinguish five unavailable lookups using injected typed FDB failures,
a short request deadline and a synthetic lost success after durable commit.
Require an audit before replay, one receipt per effect, identical tokens
for committed IDs and one stable new result after retry of absent IDs.
Reject missing evidence or token drift. No production or retry changes.

First use a tiny isolated control, no kill. Only after it passes, permit
one fresh live interruption using the previous gates, limits and ledger.
Never infer the earlier three causes from either trial. Only fixed test
IDs, bounded protocol fields and allowlisted classifications may be retained.

## Control results

Control ledger (`raw/error-paths/control.log`). Both Apps and one gateway
ran against a fresh four-process double cluster and a SQL subscriber.
No process was interrupted. The private Go overlay wraps the two gateway
RPCs and observes the App verdict before the second Connect boundary.
Only reserved control IDs activate injections. The live workload uses
live-N IDs. The instrumentation does not change MaxAttempts.

|Test ID|Lookup / commit RPCs|Gateway evidence|App before serialization|HTTP / Connect|Present before replay|
|---|---:|---|---|---|---|
|stale|5 / 5|5 version conflicts, 5 aborted|aborted|500 internal|No|
|offline|5 / 0|5 injected fdb.Error conversions|unavailable|500 internal|No|
|lost|1 / 1|real commit then synthetic internal|internal|500 internal|Yes|
|late|1 / 0|lookup waited for context expiry|deadline_exceeded|504 deadline_exceeded|No|
|race-1 through race-5|1 / 1 each|successful commits|ok|200|Yes|

For stale the gateway synchronously asked App 1 to add a unit to the same
cart before each real version check. All five intervening commands were
distinct. No fabricated conflict code was needed. For offline a fake
transaction runner returned a typed error with code 1031 to the actual
conversion function. This tests classification, without waiting for a
real FDB timeout. The raw error has no Connect classification (the fdb
marker says unknown). The lookup then returned unavailable. For lost the
probe saved the actual committed token before substituting an internal
error. For late the client supplied a 200 ms Connect timeout. The 5 s curl
limit did not expire.

The first durable audit saw seven events including creation and six
receipts for adds. App 1 replay returned the same stored tokens for all
six and issued no new commits for them. The three absent IDs each made
one successful commit. The second audit saw ten events. App 0 then
returned matching versions and tokens for all three without another
commit. The third audit still saw ten events and both Apps read nine
units. Reusing lost with a different quantity returned 400 invalid_argument
on lookup. This last negative probe followed the final audit.

## Offline reproduction

Run from experiments/foundationdbcart on this commit with the
[original cached prerequisites and safety checks](LIVE_RECOVERY.md#reproduce-offline).
Use a clean checkout with no .local directory and no Docker host override.
The substitution below applies only to the streamed build script. It
adds [the probe](_probe/errors.go) via a private overlay alongside
the existing gateway instrumentation. Keep logs outside tracked files.

```sh
set -o pipefail
python3 -B -m unittest error_paths_test live_recovery_test stop_test drain_test partitioned_test online_test durable_audit_test
sed 's/import sys, pathlib, gateway_arrivals; gateway_arrivals.instrument/import sys, pathlib, error_overlay; error_overlay.instrument/' local-build.sh | BUF_DISABLE_VERSION_CHECK=1 bash -s -- --gateway
control=$(mktemp .local/control-XXXXXXXX)
python3 -B -u error_paths.py .local/windows-* control >"$control" 2>&1
grep -E '^(request |snapshot |latest |verified )' "$control"
```

Only after successful control verification and checking pressure again,
run at most once on a new isolated network.

```sh
fault=$(mktemp .local/fault-XXXXXXXX)
python3 -B -u error_paths.py .local/windows-* fault >"$fault" 2>&1
grep -E '^(kill |restart |recovered |window |snapshot |latest |verified )' "$fault"
```

The control has a 120 s watchdog. The live run inherits the 540 s watchdog,
three-sample health, ownership and placement gates and one same-volume
restart. Keep Python assertions enabled. The saved control predates the
extra immediate reply lines and periodic replay pressure checks added
before the live run. Both retain sanitized request records.

### Reading the ledger

Curl appends the HTTP status without failing on HTTP errors. The driver
consumes the body in memory, retaining only allowlisted codes, bounded
versions and synthetic tokens of the expected shape. It discards messages,
details and stderr. The gateway records callback re-entry as retry and
stale heads as conflict. Lookup counts measure observed attempts for
these identified commands. A transport failure before reaching the
gateway could make that count incomplete. The App event is read from
another container and appended separately. The limit field examines
five retryable RPC errors. Unresolved means no such sequence, including
successes. Use the full verdict and audit to classify each request.

## One additional interruption

Live ledger (`raw/error-paths/fault.log`). Three healthy full samples,
empty queues, both zone tolerances of one, four storage processes and
three unchanged coordinators passed the gate. The sampled version-one
history key of cart 4afcd6e9c8638827a98076ae6f11f459 was on .16 and .4.
The non-coordinator .16 carried storage, log and GRV proxy roles. Its
loss cannot isolate a storage-only effect. The kill request at 7.740767 s
returned at 7.901347 s. The same ID and volume were verified on restart
(request at 27.744255 s, running by 27.963266 s).

live-16 started at 8.010288 s and returned 500 internal at 12.388963 s.
It had five successful decision lookups, five version mismatches, five
aborted commits and an aborted App verdict before Connect serialization.
Two FDB transaction callback retries occurred within its attempts. There
was no terminal unavailable lookup or commit for this ID. These data
resolve this instance as exhaustion of the optimistic conflict retries.
The trace does not prove that the original three failures followed this
path. A read-only sample of the same counters alone would be insufficient.

|Window|Starts|Completions|OK|500 internal|Max success gap (s)|
|---|---:|---:|---:|---:|---:|
|Before kill|16|16|16|0|0.560|
|Kill to restart|40|40|39|1|4.398|
|From restart|44|44|44|0|0.540|

No missed starts, curl timeouts or unclassified replies. At two starts/s
the maximum adjacent success gap includes the 500 ms cadence and Docker
exec overhead. Gaps belong to the window of the later completion. The
third stable recovery sample passed at 86.180 s on the load clock, after
the scheduled load. No App or gateway replacement occurred.

Of 100 initial calls, 93 used one lookup, one used two, one used three,
two used four and three used five. Two of the three with five lookups
succeeded. The ID-level totals matched all 22 gateway conflicts and seven
transaction callback retries.

|64-partition durable audit|Events|Units|Test adds present|
|---|---:|---:|---:|
|Before replay|36,963|32,867|99|
|After App 1 replay of all 100|36,964|32,868|100|
|After App 0 confirmation of live-16|36,964|32,868|100|

Only live-16 was missing before replay. Its App 1 retry committed version
109. App 0 returned that same token and version on lookup with no commit.
The other 99 retries matched the original versions and tokens without
commits. Each test SKU had one receipt of quantity one. Both latest cart
reads matched the expected lines and both totals were 108. This checks
these snapshots and IDs on one VM with surviving storage. It establishes
no general outage bound or atomicity across FDB and SQL.

The minimum live status samples showed 23,419 MiB host free and 1,649 MiB
VM available. Pressure guards are periodic. Both runs removed their own
containers, volumes and internal bridges and subsequent label checks
were empty. The private build directory was removed. All 37 focused tests
passed, including the retained ledgers. The full repository check was
outside the offline scope because it can fetch dependencies and start
unrelated services. Trailing whitespace was trimmed from the saved logs.
