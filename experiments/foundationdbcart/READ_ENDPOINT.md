# One URL after a lost commit response

The [loopback follow-up](#loopback-results) passed for all three read modes
with shared memory. The native FDB build and recovery remain unverified.

## Native plan frozen on ceaaac4

Keep #47 stopped. Reuse the private READ_RECOVERY fixture, native admission
and stop rules, A exit boundary and FDB audit. For each serial, parallel
and combined run seed the two zero outcomes, then call Execute once for
app/1 from one App child using one command, client and URL. Repeat with
B already stopped in an independent domain. Keep FDB healthy throughout.

Expect a real upstream EOF after A commits and exits 42. Return plain HTTP
502 without forwarding again. Quarantine A on transport failure only.
Expect the existing retry loop to look up the saved outcome on B and
read pinned history, returning version 1, state 2 and the original scoped
0:1 token after one retry. With both down expect four retries ending
Unavailable. Reject any extra commit, wrong route, retry count, status,
exit, result, history/log mismatch, gap, duplicate or missing outcome.
Require head and counter 1 and three outcomes even on failure. Record
unexpected results. No load, product change or database HA claim.

## Native FDB decision: inconclusive, stopped on pressure

The guard log (`raw/read-endpoint.log`) shows admission after 119.890 s
with a continuous 61.436 s below 1%. During the guarded run VM full
memory PSI avg10 reached 5.10%. The runner aborted and removed its
container. No retry after pressure. At stop the host had 21,022,592 KiB
free and the VM had 3,306,932 KiB available memory. All five container
IDs from the three logs were absent from Docker after cleanup.

No native test output was recorded before the stop. Neither a green build nor
a passing proxy test was confirmed. Serial, parallel and combined cases
and their negative controls all remain unmeasured. There is no observed
HTTP status, retry count, destination, commit count, returned result
or FDB audit for app/1. The assertions below describe intended checks.

## Why this endpoint

[The cluster test](../../tests/cluster/run.py) stops a replica, observes
successful commits and waits for both destinations after restart.
[Its nginx upstream](../../tests/cluster/nginx.conf) rotates between
two live peers with a one-second failure timeout. That can send requests
to B before A has failed. Its Compose services also live outside the
single network-none loopback namespace used by [#51](READ_RECOVERY.md).

The [test proxy](_read/transport/endpoint_proxy_test.go) starts on A.
Each inbound RPC gets one upstream RoundTrip on a fresh connection.
Only a transport failure with a live request context selects B permanently.
It never reads the command or watches process state. The unit test expects
two 503 replies from A without switching, a 502 when A is unreachable and
a 204 from B on the next request. Red log (`raw/read-endpoint-red.log`)
shows the missing constructor before implementation.

[executeRemote](../../cluster_client.go) retries Unavailable after a
commit error. Connect v2.1.0 maps an unstructured HTTP 502 to that code.
The original five-attempt budget includes the first attempt. Backoff
is 30, 60, 90 and 120 ms. The private overlay changes the initial reads
but leaves this loop intact. A saved success takes remoteResult through
a fold pinned to the saved version. Even combined mode needs that read.
Parallel mode can cancel a speculative history when the lookup finishes.

## Native FDB procedure (still stopped)

From this directory use the verified existing host LOAD_LOCK, local
Docker Desktop already running and the caches in [READ_NATIVE](READ_NATIVE.md).

```sh
set -eu
export MISE_OFFLINE=1 GOTOOLCHAIN=local GOTELEMETRY=off GOWORK=off
export GOPROXY=off GONOPROXY=none GOSUMDB=off BUF_DISABLE_VERSION_CHECK=1 GOMAXPROCS=2
unset DOCKER_CONTEXT
export DOCKER_HOST="unix://$HOME/.docker/run/docker.sock"
test -f "$LOAD_LOCK"
python3 -B lock.py python3 -B read_endpoint.py
```

The shared flock covers admission through cleanup. Require 60 consecutive
seconds of sampled VM full memory PSI avg10 below 1% within ten minutes.
Stop at 5%, below 1 GiB VM available, below 15% host free memory or below
13 GiB free on either disk. No pressure retry. Sampling may miss spikes.
Both private containers use network none and pull never. The test binary
runs the proxy and audit in the parent and starts separate A, B and App
children on loopback. Only Gateways and the auditor open the single SSD
FDB. In controls B is killed and reaped before starting the App. Only A
uses the #51 post-commit exit hook. No repository-wide check because it
may contact external services or fetch dependencies.

## Evidence and limits

The first integration build (`raw/read-endpoint-build.log`) stopped before
starting FDB because the proxy type collided with an existing test helper.
Renamed the type and repeated admission from scratch.

[The test](_read/transport/endpoint_fdb_test.go) counts logical retries
as client LookupDecision or ReadBoth calls for app/1 minus one. Its
client lines record actual response status. Parent lines identify the
upstream and HTTP status or proxy error, with zero for a canceled request.
A parallel history can be canceled before reaching the proxy. Each audit
uses [auditNative](_read/transport/native_fdb_test.go) to check exact
counts, event contents, sequence, byte equality across history and log,
and all saved outcomes including payload digests and scoped positions.

Recovery depends on this endpoint returning a retryable error and routing
the next request to a healthy peer before the budget expires. There is no
client discovery or failback. The proxy itself is a single point of
failure. The design assumes healthy FDB on one host. Both copies are logical keys
on that database. This says nothing about an uncertain database commit,
database or host loss, multi-zone HA, delivery, capacity or latency.
A hot stream head and shared shard counter remain shared. Adding a Gateway
moves no data and cannot restore an unavailable cell.

## Loopback follow-up plan on 4b84a50

Keep the pressure stop in force. No Docker, VM, FDB or load. Reuse the
#49 memory double and private generated bindings with real HTTP servers,
the unchanged #52 proxy and one Execute per case. Expect one 502 after
a committed app/1, then one retry returning state 2, version 1 and the
double's token "1". Reject a second commit, wrong path, missing EOF,
wrong outcome or unpinned replay. With B closed require four retries
and Unavailable. Cancel after receiving 502 and require no retry in all
modes. In parallel force a speculative read to reach B and require its
cancellation on a lookup hit. Check with the race detector.

## Loopback results

The Red control (`raw/read-endpoint-memory-red.log`) ran serial recovery
without a fault. A returned 200, the client made zero retries and the
test rejected the missing EOF, 502 and pinned read. The first green
run (`raw/read-endpoint-memory-first.log`) used the shared exit hook.
After tightening URL, refusal and cancellation checks, the race
run (`raw/read-endpoint-memory-race.log`) and three repetitions (`raw/read-endpoint-memory-repeat.log`)
passed, including TestPassiveSwitch.

| Mode | B after A's EOF and client HTTP 502 | Retries | Both unavailable | Cancel on 502 |
|---|---|---:|---|---|
| Serial | LookupDecision 200, pinned ReadHistory 200 | 1 | 4 retries, Unavailable | 0 retries, Canceled |
| Parallel | LookupDecision 200, speculative history canceled, pinned ReadHistory 200 | 1 | 4 retries, Unavailable | 0 retries, Canceled |
| Combined | ReadBoth 200, pinned ReadHistory 200 | 1 | 4 retries, Unavailable | 0 retries, Canceled |

All recovered version 1, state 2 and the saved token "1". In all nine
cases exactly one CommitDecision went to A and none to B. Each double
recorded one commit call, one app/1 outcome and one version 1 event for
two units of sku. Even Unavailable and Canceled left that decision intact.
The down cases closed B before Execute. Each retry lookup met connection
refusal and returned HTTP 502. The cancel cases canceled the command
context on receipt of the 502 headers, before returning to Connect.
No further RPC followed. For parallel recovery B held the lookup until
its speculative history started. That handler observed cancellation
before server teardown. Status 0 denotes no HTTP response.

[The fixture](_read/transport/endpoint_memory_test.go) uses three loopback
listeners in one process. The real generated AddItem command uses one
urdr.Connect client and URL throughout each Execute. Both authenticated
Gateway handlers share one fresh [memory double](_dense/read_contract_test.go).
After checking the new decision, version and token, the exit hook closes
A's listener and aborts its HTTP handler before encoding. The unchanged
proxy sees EOF, returns 502 and selects B for subsequent traffic without
resending the failed request. The client owns all retries.

This confirms transport behavior for that proxy policy only. No process
was killed and no native FDB code was built or exercised in this follow-up.
The memory token has no source scope. There is no persistence, history/log
copy audit or evidence of database HA. The original 5.10% PSI stop stands.

### Reproduce the loopback check only

Use the existing host LOAD_LOCK and cached #49 tools from this directory.
The [runner](read_endpoint_memory.py) reuses the private overlay and
Go test with -p 1 and read-only modules. No external services are needed.

```sh
set -eu
export MISE_OFFLINE=1 GOTOOLCHAIN=local GOWORK=off GOTELEMETRY=off
export GOPROXY=off GONOPROXY=none GOSUMDB=off GOMAXPROCS=2
export BUF_DISABLE_VERSION_CHECK=1 GOFLAGS="-p=1 -mod=readonly" OTEL_SDK_DISABLED=true
test -f "$LOAD_LOCK"
cases='^(TestMemoryEndpoint|TestPassiveSwitch)$'
python3 -B lock.py python3 -B read_endpoint_memory.py -race -run "$cases" -v
python3 -B lock.py python3 -B read_endpoint_memory.py -race -run "$cases" -count=3
```
