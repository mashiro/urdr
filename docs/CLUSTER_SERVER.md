# Independent cluster server

This design targets one domain and one movable stream type, as in the
storage cluster introduced by #216. A stateless application shares a
Connect endpoint with its peers. It owns the protobuf types, command
decision, fold, query, observer callbacks and external projection. Only
the generic server opens the directory and event databases. A domain can
run several server replicas behind its endpoint.

## Command protocol

LookupDecision checks a command ID and payload before the App loads external
input and after an ambiguous response. Read a page of the logical stream
in version order. Pin the upper version
on the first page and return the original event identities on every page.
The application folds the bytes and sends a conditional decision with the
stream ID, expected version, command name, ID, request fingerprint, and
either serialized events or a rejection. The server selects the owner and
checks its bucket guard and expected version in the transaction that writes
the events and outcome. Empty decisions and rejections undergo both checks.
No transaction extends across RPCs.

The retry identity is scoped to the same logical stream. A matching retry
returns the original result version, rejection or success, and original
token even after handoff. A changed payload fails with InvalidArgument.
There is no cross-stream uniqueness contract. On Aborted the client reads
again and decides again. On transport failure it retries with the original
identity and request. Reading back a successful decision at the recorded
version lets the application reconstruct its typed result.

## Subscription protocol

Pull grants a bounded contiguous batch from one source and shard for a
logical subscriber. The server records its start, end, random grant ID
and expiry in PostgreSQL. A new grant replaces an expired one using
database time. Ack advances the cursor only under the matching unexpired
grant, in one transaction. App instances share a subscriber name. After
the callback commits its own effects, it acknowledges the batch. A crash
between the two can repeat delivery. The destination commits a receipt
keyed by original position together with its effect. Wait resolves the
token's source and checks that subscriber's durable cursor.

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
The CLI needs directory access. Reload processes after changing environment
values. Never point an enrolled name at a replacement database.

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
# In a local operator shell with URDR_CONFIG pointing to that file
bin/urdr cluster status
bin/urdr cluster add db-2 --dsn-env DATABASE_2_URL
bin/urdr cluster status
bin/urdr cluster remove db-2
bin/urdr cluster status
```

Use HTTPS with a trusted CA. Pass an HTTP client that sets the
`Authorization: Bearer …` header to `urdr.Connect`. Restrict network
access to trusted App processes. All authenticated Apps can propose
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

Monitor placement and unacknowledged grants on the directory.

```sql
SELECT cell, target, phase, count(*) FROM urdr_routes GROUP BY 1,2,3;
SELECT subscriber, source, shard, ack, last_seq, expires
FROM urdr_grants WHERE grant_id IS NOT NULL ORDER BY expires;
SELECT source, shard, max(seq) FROM urdr_archive GROUP BY 1,2;
```

For each active source read `SELECT shard, seq FROM urdr_shards` on its
event database. Subtract the matching subscriber's ack (zero for a
missing row) from each live or archived head. A handler must commit and
acknowledge its batch of up to 128 records within ten seconds. An expired
grant allows another App to repeat the work while the first is still
running. Repeated expiry warrants investigating destination latency and
handler failures. The directory is shared by all grants and archives.
Provision storage for retained history and monitor write load there.
Each server maintains a pool and background workers per attached member.
Removing a member moves its buckets to one survivor. Plan capacity there
before draining. Current command reads fold full histories in pages of
256 and may become expensive on long streams.

## Local acceptance results

On 2026-12-13, Docker on arm64 with eight CPUs and 7.75 GiB ran
PostgreSQL 19.0, two server replicas, two cart Apps, a directory and
a separate projection database. Both Apps used the same server address.
The second server independently followed placement and handled the
redelivery probe. Both Apps failed TCP probes to the private database
IPs and retained their PIDs (84169 and 84030), start times and environment
hashes. A third App joined and left outside the measurement windows.

Each window scheduled 240 POSTs across 24 carts at 40/s for six seconds
with up to 12 concurrent requests. HTTP timings include App decisions and
storage calls. Delivery measures event recording to projection row insertion.
The run checks service continuity at this offered rate. It does not measure
saturation or establish a capacity gain.

| Phase | Completed/s | Command p95 ms | Command p99 ms | Errors | Delivery p95 ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| One member | 40.11 | 5.34 | 9.91 | 0 | 30.65 |
| Adding | 40.08 | 5.25 | 34.89 | 0 | 30.08 |
| Two members | 40.14 | 5.02 | 6.99 | 0 | 31.44 |
| Draining | 40.14 | 6.79 | 126.04 | 0 | 30.93 |
| Retired member stopped | 40.14 | 4.79 | 6.45 | 0 | 30.79 |

The first database regained all 12 buckets after both held six active
guards and local writes. All 1,207 unique outcomes matched receipt counts,
projected quantities and folded versions. Both original tokens passed
after shutdown and restart. The test also rejected a stale decision,
a changed request and a late Ack, recovered a discarded response and
redelivered the unacknowledged position on the other replica. Stopping
either member failed reads for that owner while the other accepted a
write. A settled owner accepted a write while the directory was offline.
