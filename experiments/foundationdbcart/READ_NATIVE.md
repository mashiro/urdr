# Private native dense read check

## Plan frozen before implementation on f05a498

Combine the #48 client and shared range overlay with #49's private generated
service. Mount both services once on the dense Gateway, behind the same
test bearer and Connect body cap. Use generated AddItem and a single HTTP
client per App on loopback for all modes. Only the Gateway and its test
fixture may access FDB. Use one fresh domain and source per mode and one
stream on one shard. Keep the default binary and public protocol intact.

Reject if any mode bypasses authentication or limits, fails to use its
selected read path, changes zero, rejection, mismatch or pinned replay,
commits a canceled pre-decision request, loses a durable result after a
dropped reply, duplicates a racing ID, reads beyond a replay pin, masks a
corrupt required page or lets it override a saved rejection or mismatch.
Compare all persisted outcomes, counts, head, counter, ordered log and
history copies after restoring fixture damage. No performance hypothesis.
Keep #47 stopped. Require the existing host lock and rotation admission
and stop thresholds through cleanup. No pressure retry.

## Reproduction

From this directory on the local arm64 Docker Desktop host, with the
existing shared LOAD_LOCK exported, use the Go 1.27.5, Buf and module
caches from [READ_RPC](READ_RPC.md) and the cached FDB image and Go
binding from [DENSE](DENSE.md). The only database is disposable FDB.
Keep the local socket and lock for the entire run, including cleanup.

```sh
set -eu
export MISE_OFFLINE=1 GOTOOLCHAIN=local GOTELEMETRY=off GOWORK=off
export GOPROXY=off GONOPROXY=none GOSUMDB=off BUF_DISABLE_VERSION_CHECK=1 GOMAXPROCS=2
python3 -B read_contract.py -race
python3 -B read_rpc.py -race
unset DOCKER_CONTEXT
export DOCKER_HOST="unix://$HOME/.docker/run/docker.sock"
test -f "$LOAD_LOCK"
python3 -B lock.py python3 -B read_native.py
```

[read_native.py](read_native.py) uses rotation.watch for up to ten
minutes of admission sampling. Require 60 consecutive sampled seconds
below 1% full memory PSI avg10. Stop at 5%, below 1 GiB VM available,
below 15% host free memory or below 13 GiB free on either disk.
Sampling can miss spikes. Never retry a pressure stop. Both containers
use network none and pull never. The build and single SSD server share
a disposable container capped at two CPUs and 2 GiB. Temporary sources,
private modfile, binaries, cache and database are removed on exit.

The overlay adds the generated service to the concrete Gateway handler
and shares the #49 test bearer, 1 MiB Connect request cap and 1024-byte
compression threshold across both services. The fixed token is a test
fixture. Keep this build isolated. The standalone Gateway is compiled.
The test uses the same handler with a loopback HTTP listener in the test
process. Every command starts a cold App with one HTTP client shared by
urdr.Connect and combinedClient. The App has no FDB handle. Fixture
damage and audits use the Gateway database directly.

## Functional checks and limits

[TestNativeReads](_read/transport/native_fdb_test.go) checks both lookup
paths for HTTP 401 without the bearer and 429 above the shared read cap
on the mounted handler. It observes one Lookup and one History for a
fresh serial or parallel command and one ReadBoth for combined. The
parallel lookup waits at the HTTP client for History to enter. Two Apps
also wait for each other before sending commits for ID 3.

Each mode discards one successful read reply and separately one successful
commit reply. Each command must issue just one commit. A cold replay of
34 after 35 checks History requests after 0 and 32 through 34. Cancellation
occurs at a successful read response before the App receives it. Corrupt
history at 1 and 33 separately. Require DataLoss on a miss and replay of
34, preserve the mismatch, rejection and zero result, and replay 2 past
damage outside its pin. Restore each row before the final FDB transaction
compares keys, event data, positions, byte-identical history and log
copies, hashes, versions, tokens and rejection status.

No separate App process, production credentials, TLS, crash or restart,
interruption of a native future, forced FDB retry exhaustion, independent
snapshot ordering, warm cache eviction, external projection, delivery or
cross-process telemetry check. No load, benchmark, repository-wide check
or adoption claim. The hot head and shard counter still serialize writes.
Speculation can increase shared work. A failed cell still requires recovery
and adding a Gateway does not move data. Changing width still requires a
fenced migration preserving positions and outcome identities.

## Local results

Both offline race checks passed. The first native test build exposed a
name collision between the #48 decision type and the existing Gateway
test helper. Renaming the double's type to memoryDecision fixed it.
Both attempts passed admission and neither triggered a pressure stop.
On the final run the quiet interval was 60.38 seconds with peak full
PSI avg10 of 0.54%. Host disk remained above 21,817,000 KiB and VM
available memory above 3,068,000 KiB in the samples.

The private Gateway and test binary built. All three TestNativeReads
subtests passed against a fresh FDB 7.4.8 database. Each mode ended
with head and counter 35, exactly 35 history and 35 log records, and
37 matching outcomes including the two at version zero. No extra
outcome or event remained after cancellation, corruption, lost replies
or the competing commits. Only the offline checks used the race detector.
