# Private dense read recovery

## Plan and rejection criteria frozen on a533483

Keep #47 stopped. Run one functional sequence per serial, parallel and
combined mode. Use a fresh domain and source per mode on one disposable
single SSD FDB. Launch two loopback Gateway children and separate cold
App processes. Seed empty success and rejection at zero on A. A test-only
CommitDecision wrapper exits A with status 42 only after the real handler
returns a new successful app/1 at version one with the expected token,
before Connect receives its return value. Use no proxy or dropped response.
Record client requests and failures through default retries to A. Require
the exit status and audit durable data before any recovery command.
Explicitly point a new App at B, replay 1, append 2, replay 1 again,
change its input and replay both zero outcomes. Audit again.

Reject a missing or premature exit, successful commit reply to the client,
missing retry, wrong read path, extra commit, incorrect state, token,
version or error, missing or duplicate outcome, wrong head or counter,
or any history/log gap, mismatch or wrong payload. No automatic failover,
HA or performance inference. Reuse READ_NATIVE admission and stop rules,
offline caches, host lock and private overlay only. Never retry pressure.

## Offline reproduction

Use the existing shared LOAD_LOCK and local Docker Desktop socket with
the arm64 caches in [READ_NATIVE](READ_NATIVE.md). From this directory:

```sh
set -eu
export MISE_OFFLINE=1 GOTOOLCHAIN=local GOTELEMETRY=off GOWORK=off
export GOPROXY=off GONOPROXY=none GOSUMDB=off BUF_DISABLE_VERSION_CHECK=1 GOMAXPROCS=2
unset DOCKER_CONTEXT
export DOCKER_HOST="unix://$HOME/.docker/run/docker.sock"
test -f "$LOAD_LOCK"
python3 -B lock.py go test -mod=readonly -p=1 _read/transport/exit*.go
python3 -B lock.py python3 -B read_recovery.py
```

The boundary unit test first failed with undefined exitGateway. It checks
completion before exit and excludes errors, replay and a different ID.
The [runner](read_recovery.py) adds only test files to the native overlay.
It holds the host lock through removal of both private network-none
containers and temporary files. No pulls. Require 60 seconds of sampled
VM full memory PSI avg10 below 1% within ten minutes. Stop at 5%, under
1 GiB VM available, under 15% host memory free or under 13 GiB free on
either disk. Sampling can miss short spikes.

The [test](_read/transport/recovery_fdb_test.go) launches copies of the
Go test executable in a single isolated container. The Gateway children
open the same database and serve real HTTP with the private bearer and
1 MiB limit. The [exit hook](_read/transport/exit_gateway_test.go) runs
outside the FDB transaction and only in A. B is already listening.
Only the parent fixture and Gateways open FDB. Each App child uses
generated AddItem with a fresh urdr.Connect per command. On parallel
writes the lookup waits for History to enter the HTTP client, including
on retries. Counts are client transport calls, including failed calls.
The two audits reuse [auditNative](_read/transport/native_fdb_test.go)
to compare exact key counts, hashes, outcomes, scoped positions, event
contents and byte-identical log and history records in a read transaction.

## Local decision

Pass for manual recovery in all three cases. The run log (`raw/read-recovery.log`)
records the child PIDs, loopback endpoints, transport failures, results
and audit checkpoints. Admission took 60.591 quiet seconds with sampled
peak 0.72%. During the trial the sampled peak was 0.60%, VM available
memory stayed at or above 3,145,688 KiB and host disk at or above
21,270,784 KiB. Both container IDs were absent after cleanup.

For ID 1 on A the single CommitDecision ended in EOF. A exited 42.
The four subsequent attempts all failed to connect to the same endpoint.
Execute returned Unavailable with connection refused. The client did
not know whether the write took effect. Before switching to B, each
audit already found version 1, sequence 1, one matching pair of records
and three saved outcomes.

| Mode | A LookupDecision | A ReadHistory | A ReadBoth | B CommitDecision on both replays of 1 |
|---|---:|---:|---:|---:|
| Serial | 5 | 1 | 0 | 0 |
| Parallel | 5 | 5 | 0 | 0 |
| Combined | 0 | 0 | 5 | 0 |

A counts cover ID 1 only. Three parallel retry histories were canceled
and one saw connection refused. B returned version 1, state 2 and the
original source-scoped 0:1 token both before and after ID 2 returned
version 2, state 4 and scoped 0:2. Changed input gave InvalidArgument.
The saved empty result retained version and state zero and an empty
token. The rejection remained FailedPrecondition with message 0.
Each final audit found exactly two records per copy, head and counter
2 and four matching outcomes. Only ID 2 issued a commit on B.

This exercised a deliberate process exit after confirmed storage success.
FDB stayed up. No test of database commit uncertainty, independent host
loss, automated endpoint selection, delivery, load or capacity. The hot
head and shared shard counter remain. Adding a Gateway moves no data
and cannot recover a failed database. No repository-wide check because
it can fetch dependencies or launch unrelated services.
