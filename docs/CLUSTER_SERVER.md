# Independent cluster server

This design targets one domain and one movable stream type, as in the
storage cluster introduced by #216. A stateless application shares a
Connect endpoint with its peers. It owns the protobuf types, command
decision, fold, query, observer callbacks and external projection. Only
the generic server opens the directory and event databases. A domain can
run several server replicas behind its endpoint.

## Command protocol

LookupDecision checks a command ID and payload before the App loads external
input and after an ambiguous response. A server that supports
`history_after_version` may include the first history page on a miss.
Apply the same read permissions and ownership checks as ReadHistory
before returning history. Zero requests the stream from the start.
Omitting the field requests only the outcome. Pin the upper version
on the first page and return the original event identities on every page.
The application folds the bytes and sends a conditional decision with the
stream ID, expected version, command name, ID, request fingerprint, optional
encoded stream snapshot (when crossing a `SnapshotEvery` boundary), and
either serialized events or a rejection. The server selects the owner and
checks its bucket guard and expected version in the transaction that writes
the events, snapshot, and outcome. Empty decisions and rejections undergo both checks.
No transaction extends across RPCs. On a cold fold (`after_version == 0`) with
`snapshot_state_version`, `ReadHistory` returns the latest matching snapshot
together with a bounded page (up to 256 events) of the tail after it (after a
bucket handoff, `urdr_snapshots` is rebuilt on the next `SnapshotEvery`
commit). On PostgreSQL, `LookupDecision` returns only the recorded outcome and
the client falls back to `ReadHistory`; the FoundationDB client may return the
snapshot and first tail page directly on a `LookupDecision` miss.

The retry identity is scoped to the same logical stream. A matching retry
returns the original result version, rejection or success, and original
token even after handoff. A changed payload fails with InvalidArgument.
There is no cross-stream uniqueness contract. On Aborted the client reads
again and decides again. On transport failure it retries with the original
identity and request. Reading back a successful decision at the recorded
version lets the application reconstruct its typed result. A temporary
failure during reconstruction retries that read at the same version,
using the remaining command attempts. Retries wait 30, 60, 90 and then
120 ms between attempts. Bound calls with a context deadline and retain
the original ID for any retry after exhaustion.

## Subscription protocol

Pull grants a bounded contiguous batch from one source and shard for a
logical subscriber. The server records its start, end, random grant ID
and expiry in PostgreSQL. A new grant replaces an expired one using
database time. RenewGrant extends an active grant before expiry while keeping
the same grant ID so slow handlers do not lose their lease; each renewal call
has a bounded RPC timeout and cancels the batch context if renewal aborts or
fails past the local lease deadline. Ack advances the cursor only under the matching unexpired
grant, in one transaction. ReadStreamPage serves paginated ascending or reverse
stream history with full metadata without affecting the ReadHistory fold path.
CaptureReplay and ReadReplay support bounded stateless rebuilds across live cells
and archived retired members: CaptureReplay fails with `Unavailable` if any
non-detached member is unreachable, ReadReplay fails with `Unavailable` if a live
member goes down mid-replay (continuing seamlessly from `urdr_archive` if a member
detaches mid-replay), and clients restart from the beginning with position-based
deduplication after a crash. App instances share a subscriber name. After
the callback commits its own effects, it acknowledges the batch. A crash
between the two can repeat delivery. The destination commits a receipt
keyed by original position together with its effect. Wait resolves the
token's source and checks that subscriber's durable cursor.

The cluster YAML accepts an optional `outcome_retention` duration (for example
`24h`; `0` or omitted keeps explicit command outcomes indefinitely). The
server opens each member database's store with it
(`postgres.WithOutcomeRetention`), and the service uses the owner store's
value for every command. A dedicated
background task on the PostgreSQL cluster server prunes expired explicit
outcomes (when `outcome_retention > 0`) and ephemeral unkeyed outcomes older
than one hour in bounded batches on startup and every hour thereafter.

The [FoundationDB client](FOUNDATIONDB.md)
uses the same RPC fields. Its scoped local identity contains the two bytes
`v1`, one unsigned shard byte and 12 opaque bytes. Receivers preserve the
entire token for deduplication. Only the originating Gateway orders it.

With `urdr.WithWorkers(n)` each connected App can hold up to n batches
in progress per observer, including handlers waiting on the destination.
A handler can outlive its grant. The server rejects a stale Ack but
cannot cancel a write to another database. Deduplicate even when only
one App is running. During an outage work on a source requires its log
and the shared directory to remain reachable.

## Membership, handoff and retirement

The directory stores stable member names, secret references, desired state,
source identities and monotonically increasing membership generations.
A local CLI with directory credentials serializes changes under an advisory
transaction lock. Every server reads current membership every 500 ms.
A generation is never reused. A permanent tombstone prevents reenrollment.
Local guards enforce routing even on a server with a stale membership view.

1. Request a drain only when every database is enrolled and placement
   has settled. Reject the last member. Under the domain lock mark the
   member draining, select the first surviving name and queue exports.
   Concurrent expansion and another retirement wait for completion.
2. For a return to a previously visited database, stage history under a new
   guard generation. Retain local log coordinates, replace imported
   stream state and scope the activation marker by the hop count.
3. After every guard retires, copy immutable records to the directory in
   pages of 2048. Resume after the last archived shard and sequence.
   Check per-shard counts and maxima against sealed heads. Publish detached
   status in the transaction that verifies the archive. The old database
   may then stop. No SQL drops a database or erases its original log.
4. Cursors and grants live in the directory throughout. An outstanding
   grant remains valid until expiry. An archive uses the same original
   positions, so stale and current readers contend for the same grant.
   Future retirements leave earlier archives in place.

Directory loss pauses changes. Settled owners continue under local guards.
An unavailable member stalls its own buckets and source deliveries.
Recovery reconnects the same durable database and resumes the recorded
phase. Never promote an unverified copy. A hot stream still serializes at
one owner. Placement copies whole buckets and can delay their writers.
The directory stages handoffs and can limit concurrent moves.

## Acceptance

Use disposable PostgreSQL servers on a private Docker network. Put the
two independent App processes on a separate network with the server
endpoint and projection database. Verify both Apps fail direct database
connections. Record their PIDs and configuration hashes across expansion,
retirement, shutdown of the retired database and server restart.

During writes and pulls, establish one member, add a second, verify
physical ownership and writes on both, and drain back to one. Compare a
request ledger with stream versions, command outcomes, positions and
projection receipts. Lose a commit response, resend a mutated payload,
race decisions against a move, disconnect before ACK, submit an expired
ACK, and wait on pre-move tokens after shutdown. Partition the directory
and each member individually and check unaffected streams keep advancing.
Vary App count independently. Use the same offered load and App resources
per membership phase and report throughput, error counts, command p95/p99
and event-to-projection latency. Record measurement intervals and hardware.

## Runbook

From the repository root with mise tools, Python 3 and Docker Compose,
run the isolated demonstration. It builds the Linux server and App
separately, creates a disposable Compose project, prints the results
and removes only that project's containers and volumes.

```sh
mise exec -- python3 tests/cluster/run.py
mise exec -- python3 tests/cluster/run.py --retire-founder
```

Both Apps use `http://gateway:8080`. Nginx distributes requests across
two servers. The driver counts successful CommitDecision responses by
upstream address, stops one replica during writes and requires progress
on the survivor. To interrupt each move deterministically, it locks the
transfer table in the disposable directory, waits for pending routes,
kills both servers and releases the lock after restart. Allow bounded
retries for the resulting downtime. Never take that lock in production.

The default run retires the added database, returning buckets to their
first owner. The second run retires the original database while it is
still listed in the mounted YAML. Both runs stop the retired database,
restart both server replicas and compare membership generations, states
and bucket counts before and after startup. During the directory outage
the second App reads the first App's newly committed version. The test
checks that its projection row is absent, restores the directory, waits
for that command's token and checks for exactly one matching row.

The [Compose file](../tests/cluster/compose.yaml) uses disposable
credentials and plaintext HTTP for the local test. It places only
servers on both networks. The [cart App](../examples/cart/cmd/cluster/main.go)
gets one storage URL and its own projection URL. The latter belongs to
the application. Its projection stores one row per original position,
with a second unique constraint on the cart and version. Delivery may
arrive out of version order across sources. For a noncommutative model,
buffer gaps or enforce per-stream versions at the destination.

For deployment, provision a dedicated PostgreSQL 19 directory and empty
event databases. Back up the directory including archives, grants and
transfer tables as sensitively as the event logs. Use a fresh domain.
Supply DSNs with verified server certificates through the server secret
manager. Place the same named secrets on each replica before enrollment.
The CLI needs directory access.
Run status with the member environment variables to probe live databases.
Reload processes after changing environment values. Never point an enrolled name at a replacement database.

```yaml
listen: ":8443"
domain: carts
stream_type: cart
buckets: 1024
cert: /run/tls/server.crt
key: /run/tls/server.key
token: ${URDR_TOKEN}
directory:
  dsn: ${DIRECTORY_URL}
databases:
  - name: db-1
    dsn: ${DATABASE_1_URL}
```

```sh
mise run build
bin/urdr server --config urdr.yaml
# In a second shell with the same secrets and configuration
export URDR_CONFIG="$PWD/urdr.yaml"
bin/urdr cluster status
bin/urdr cluster add db-2 --dsn-env DATABASE_2_URL
bin/urdr cluster status
# Repeat status until both show health=ok, rebalance=false and moving=0
bin/urdr cluster remove db-2
bin/urdr cluster status
```

Save exactly one YAML document. Use environment variable references for
DSNs and the bearer token. A literal DSN fails validation. The directory
pins domain, stream type and bucket count. Both the CLI and server reject
a different layout. Resolve mismatches by restoring the matching file.
After the first initialization, start each replica with the same file.
Restart replicas one at a time and check readiness and status after each.

Use HTTPS with a trusted CA. Pass an HTTP client that sets the
`Authorization: Bearer …` header to `urdr.Connect`. Given a configured
client and the load balancer URL, connect before starting the application workers.

```go
app := urdr.Connect(os.Getenv("URDR_URL"), client)
if err := app.Check(ctx); err != nil {
    return err
}
// Register streams, commands and observers as in the cart example.
go app.Run(ctx)
```

Restrict network access to trusted App processes. All authenticated Apps can propose
arbitrary decisions and consume all events in this domain. The application
must authorize its end users. Rotate credentials in a controlled restart.
Use `insecure: true` only on an isolated development network.

A successful add records desired membership. Check that bucket counts
converge and moving reaches zero. A missing secret or unreachable member
prevents enrollment. Restore the named secret or network and let the
server retry. Retrying the same name and reference is safe. A successful
remove queues handoff. Keep the old database running until status shows
`detached`. Repeat status after a restart. Initial YAML never resets the
registry. Keep backups and tombstones even after stopping the old database.

Check authenticated `GET /readyz` on every replica. This checks that
at least one member is reachable. Check individual owners separately.
A failed directory blocks cold start, delivery, waits and placement.
Existing owners keep serving locally. Restore connectivity to the same
directory and members. Never reset guards or enroll an empty replacement
to recover a failed owner. For a disaster restore, quiesce all processes,
restore a consistent set of directory and attached member backups, verify
identities and resume the saved phases before admitting writes. Reconcile
external projections independently.

Read `bin/urdr cluster status` repeatedly during changes. For example,

```text
db-1 active generation=1 buckets=6 moving=0 health=ok rebalance=false export=0 import=0 activate=0 archived=0 head=52
  subscriber="lines" lag=2 ack=50 in_flight=1 expired=0
```

- `active` is desired membership. `pending` means enrollment has not
  published a source yet. Check the server environment and database
  permissions. `missing-env`, `invalid-config` and `unavailable` describe
  the operator's local probe (two seconds per live member). Verify the
  same settings on each replica. Stop and check the original database
  if you see `identity-mismatch`.
- `rebalance` flags unscheduled redistribution. The phase counts show
  exports at the old owner and imports and activation at the new owner.
  After a drain, compare archived events with the sealed head. Only
  `detached` permits shutdown. Archived heads come from the directory.
- Lag counts events awaiting durable acknowledgement across the source's
  shards. Samples of the head and cursor can race with writes. An unknown
  head gives unknown lag. Subscribers appear after their first grant
  anywhere in the domain. Check that the expected name appears and that
  its ack advances as the head grows. An absent subscriber has no recorded
  grant. A zero lag does not verify the application's external effects.

Each grant has a ten-second lease; while a handler runs, the client
automatically extends it via `RenewGrant` up to the five-minute maximum grant
age (configurable via `WithMaxGrantAge`), after which renewal returns
`Aborted` and the client cancels the batch context. An expired
grant allows another App to repeat the work while the first is still
running. Repeated expiry warrants investigating destination latency and
handler failures. The directory is shared by all grants and archives.
Provision storage for retained history and monitor write load there.
Each server maintains a pool and background workers per attached member.
Removing a member moves its buckets to one survivor. Plan capacity there
before draining. Apps cache immutable event bytes and still
fold the entire stream locally. Cold reads, evictions, historical reads
and oversized tails can require multiple pages of 256. A hot stream
remains serialized at one owner. Adding a server increases the number
of pools on every member and cannot split that stream.

See [the independent server scaling experiment](CLUSTER_SCALING.md)
for one, two and four event databases at fixed per-member and fixed
total resource limits.

## Recovery results

On 2026-12-13 both retirement runs completed on Docker Desktop arm64
with eight CPUs, 7.75 GiB, PostgreSQL 19.0 and Nginx 1.29. Each run
matched all 1,207 unique commands to projection receipts by version and
original position, with zero failed commands. The two Apps retained their
PIDs, start times and environment hashes. Both were unable to reach the
private database IPs. A third App joined and left before retirement.

Each phase offered 240 commands at 40/s over 24 carts. With two live
members, successful commits split 129/111 across servers when retiring
the added member and 121/119 when retiring the founder. Both runs
recovered a lost reply, rejected changed payloads and stale writes, fenced
an expired grant and resolved old tokens after the detached database
stopped. The deliberately abandoned subscriber retained a backlog while
the projection subscriber reached zero lag.

These are recovery tests on a shared host. During an interrupted expansion
in the founder run, p99 reached 5,955 ms and throughput including recovery
fell to 21.27/s. An outage can outlast a caller's retry budget. The
following performance comparison runs separately from fault injection.

## Reproduce the history comparison

Run sequentially on an idle host. To sample client RPCs with a local
OTLP HTTP receiver on Docker Desktop, first export
`OTEL_EXPORTER_OTLP_ENDPOINT=http://host.docker.internal:4318`.
Otherwise leave the variable unset.

```sh
URDR_DISABLE_CACHE=1 OTEL_SERVICE_NAME=urdr-full mise exec -- python3 tests/cluster/run.py --benchmark
URDR_DISABLE_CACHE=0 OTEL_SERVICE_NAME=urdr-tail mise exec -- python3 tests/cluster/run.py --benchmark
```

Each run uses fresh databases. Each window schedules 2,700 commands at
60/s over 45 seconds with 12 client threads. The short window spreads
three commands per cart over 900 carts. The long window adds 1,536
events to each of six of those carts before timing another 450 commands
per cart. Wait for all seed receipts before timing. The gateway counts
ReadHistory response body bytes after compression, excluding HTTP headers.
Command latency covers the HTTP call to the App. Delivery measures event
recording to projection insertion. The App samples 10% of requests as
OTel spans ending at response headers when a collector is configured.

### Local history results

On 2026-12-13 the same Docker Desktop host ran the full-read control
first, then the default cache, with the same binaries, two Apps, two
servers, one active member, a directory and a separate projection database.
Both used the sampler above. No moves or failures were injected.

| History | Cache | Completed/s | p95 ms | p99 ms | Errors | Delivery p95 ms | History RPCs | Body bytes |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Short | Off | 60.01 | 6.23 | 8.91 | 0 | 30.89 | 2,700 | 249,271 |
| Short | On | 60.00 | 4.94 | 6.65 | 0 | 30.93 | 2,700 | 241,840 |
| Long | Off | 60.00 | 15.55 | 21.50 | 0 | 30.75 | 20,076 | 25,555,255 |
| Long | On | 60.01 | 6.07 | 8.44 | 0 | 30.98 | 2,736 | 393,726 |

Repeated paging dominated remote history traffic. On long streams, the
cache cut response bytes by 98.5% and command p95 by 61%. In otelop,
the long windows had 1,980 and 258 sampled ReadHistory spans respectively.
Median time to response headers was 0.543 and 0.438 ms per RPC. Samples
can omit the last export batch at container shutdown. The table uses
gateway counts and client timings for all requests.

Both runs sustained the offered rate. These single paired windows do
not establish maximum throughput or a delivery improvement. The carts
reuse one SKU, event payloads compress well and each cart has one writer
during each window. Larger payloads, competing writers, cache pressure
and different network latency can change the result.
