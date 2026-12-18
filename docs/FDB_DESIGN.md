# urdr on one logical FoundationDB cluster

Historical design notes. For the current layout and supported operations,
see [FoundationDB](FOUNDATIONDB.md).

Design proposal against `94be2d5`. PostgreSQL remains the built-in store.
Start with the independent server protocol and preserve dense shard positions.
Evaluate sparse positions separately. See the subsequent
[storage comparison](https://github.com/mashiro/urdr/blob/7452ca518cced4dba8b722252f0e8945cb459bfa/experiments/fdbpositions/OWNED.md) and
[proposed delivery trust boundaries](FDB_DELIVERY.md). The latter
requires a separate decision about delayed detection of missing rows.

## Boundary and baseline

```text
typed Apps A, B, ...  -- lookup / history / decision -->  Gateway replicas
observer replicas     -- Pull / Ack / Passed --------->  G1, G2, ...
       |                                                    |
       +-- receipts + effects in App SQL                    v
                                               one FDB cluster per cell
                                               streams, log, delivery state
```

Any Gateway can serve any call through a redundant endpoint. Apps own
protobuf decisions, folds, external inputs and destination credentials.
Only Gateways access FDB. Bind the endpoint to an immutable domain and
verify its durable source ID and layout on startup. No Directory lookup,
leader App, global progress row or singleton consumer on the request path.
The cell shares capacity and failure risk across all its Apps.

| Baseline | Constraint on this proposal |
| --- | --- |
| [README](../README.md), [SPEC](SPEC.md), [API](API.md), [Store](../store/store.go), [positions](../store/token.go) | Local Append allocates consecutive sequences from 1 per shard, default 64. Stream version and shard sequence differ. EventKey, cursor vectors, exact lag and progress use the latter. |
| [Cluster server](CLUSTER_SERVER.md), [decisions](../cluster/service.go), [delivery](../cluster/delivery.go) | Today the server resolves a fenced owner, calls Append or Reject and uses PostgreSQL Directory grants per subscriber, source and shard with database time. Keep pinned reads, replay and range grants. The remote API covers one stream type and single-stream commands including empty success. Local NewCommand2, Unique and inline callbacks are outside that API. |
| [Trial service](https://github.com/mashiro/urdr/blob/7452ca518cced4dba8b722252f0e8945cb459bfa/experiments/foundationdbcart/_trial/service.go), [App patch](https://github.com/mashiro/urdr/blob/7452ca518cced4dba8b722252f0e8945cb459bfa/experiments/foundationdbcart/command.patch), [SQL](https://github.com/mashiro/urdr/blob/7452ca518cced4dba8b722252f0e8945cb459bfa/experiments/foundationdbcart/_trial/main.go) | The trial accepts one event or rejection. It writes h/e/o and one L + ten-byte stamp key per success. It encodes the stamp as source and stream version as seq. Pull reads up to 512 after one progress key. Ack takes a maximum using the last stamp as grant ID. Two consumers can advance each other's progress, and there is no proof of an unbroken acknowledged prefix. Keep combined lookup with first history page, serial paging and synchronous commit as experimental controls. |

## Layout A — keep the contract

Use ordered tuples under a domain and durable source S. Persist the shard
count and [store.Shard](../store/token.go) mapping. Adding a process changes
neither. Let R be (stream type, ID), j its shard, v its stream version,
q a sequence and P the original (S,j,q). Use separate prefixes for these keys.

```text
guard[bucket]              active, ownership generation
head[R]                    version, deleted
history[R,v]               event bytes, case, metadata, P
counter[j]                 last allocated q (absent = 0)
log[j,q]                   R,v and immutable delivery envelope
outcome[primary R,id]      command, request digest, ordered refs and versions,
                           rejection or success, original token
claim[namespace,value]     owning R
snapshot[R,schema,v]       state
subscription[name]         start policy, registration epoch
lane[name,epoch,j]         checkpoint, generation, grant, failure, pause
skip[name,epoch,j,q]       reason, actor, time
```

Keep routing and retry scope stable. The server requires a command ID.
An App-generated ID covers internal retries only. Supply it across calls.
Match command, canonical payload fingerprint excluding the ID, and ordered
targets. A changed request on the same key is InvalidArgument. A changed
primary stream selects another key, so clients must retain the route too.
Keep outcomes indefinitely as on the server. Never use a freshly generated
ID to resolve uncertainty.

```text
CommitDecision(input) in one retryable FDB transaction
  validate shape, encoded sizes, distinct targets and one-cell scope
  require all bucket guards active at requested generation
  read all heads and reject tombstones
  read outcome, including absence
  if present return matching saved decision or fail mismatch
  require every head.version == expected, otherwise Aborted
  if rejection
    require no events or other mutations
    store outcome at checked versions with rejection and empty token
    return rejection as committed data
  validate claim ownership, releases and acquisitions
  group events by shard preserving command order within each group
  for each touched shard j
    base[j] = get(counter[j])
    set counter[j] = checked_add(base[j], count[j])
  for each event in command order
    increment its stream version and its shard's local offset
    P = (S,j,base[j] + offset[j])
    set history[R,v], log[j,P.q] and head[R]
  apply claims, snapshots and supported inline mutations
  save success with final versions and last P per written shard
  return records in command order and saved decision after commit
```

All guards, expectations, counters, uniqueness checks and absent-key checks
use ordinary conflict-tracked reads. An atomic increment alone cannot supply
the allocated positions inside this transaction. Abort rolls back every
reservation. Empty success still checks versions and records its result
without moving a counter. Bound transaction bytes, values, keys, duration
and integer ranges before admitting a command. Reject oversized atomic work
without splitting it. A hot stream serializes at its head. Unrelated streams
in the same shard also conflict on the counter. Multiple shards in one
decision increase the retry surface. Bound retries with jitter and deadlines.

FDB may rerun the transaction body. Keep external calls outside it.
On stale expectations the App reloads and decides again. On lost response
or `commit_unknown_result`, look up the same key and fingerprint through
any replica. Replay the original token and reconstruct state at the saved
versions. Absence alone cannot rule out an in-flight commit. Resubmit under
the same identity and resolve races in the transaction. Report unresolved
status on exhaustion. Pin the first history page's upper version and guard
generation across short reads. Restart on movement or missing history.

The extra mutations above specify a future local contract. Extending the
wire requires typed multi-target decisions and claim operations. Reject
cross-cell atomicity up front. Scope uniqueness to a cell. Arbitrary
[SQL Tx](../store/sql.go) callbacks cannot run in FDB. A future typed
transaction interface could run retry-safe urdr mutations with confirmed
sequences before commit. Reject unsupported callbacks explicitly. No App
SQL participates. Full Store parity also requires reactor steps, timers,
controls, replay, notices and admin operations.

## Layout B — experiment with sparse positions

[Record Layer, pp. 8–9](https://www.foundationdb.org/files/record-layer-paper.pdf#page=8)
describes a VERSION index and CloudKit change tracking. Adopt commit-time
ordering to avoid a contended update counter in this variant. Index every
immutable event, since indexing only the latest record loses history.
Use `log[j,transactionStamp,ordinal]` with the ten-byte FDB stamp and a
bounded, big-endian two-byte ordinal in command order. Reject overflow.
Use versionstamped keys and values for the log and history pointers.
Store one stamp placeholder plus per-shard final ordinals in the outcome.
Resolve the stamp after commit or read the outcome on retry. A shared stamp
alone would overwrite siblings. Find the tail by reverse prefix scan.
Avoid recreating the counter conflict with a read-modify-write tail.

Stream CAS and claim conflicts remain. Prefix order suffices for seeking
strictly after a position. Never subtract stamps or require successor +1.
Version the wire tokens, cursors and receipt codecs. Replace numeric
EventKey, steps, failure references, admin lookup, follower CAS and
sequence-based tests. Validate membership for wait targets. Exact count
lag needs a separate counting design or a documented weaker metric.
Inline code cannot observe final stamps before commit. A dense secondary
mapping allocated on append would restore the contention under study.
Keep A unless controlled tests isolate counter conflicts and B improves
the agreed service budget enough to justify these breaking changes.

## Delivery and fairness

[QuiCK, pp. 4–6](https://www.foundationdb.org/files/QuiCK.pdf#page=4)
indexes nonempty zones with top-level pointers, leases a zone temporarily
and can lease individual items. Its [evaluation, p. 11](https://www.foundationdb.org/files/QuiCK.pdf#page=11)
illustrates amortizing pointer work across a batch. Adopt bounded turns,
expiring ownership and batched work. Independent item completion and
destructive dequeue would break ordered replay for other subscribers.

Register a fresh name from the beginning by default. Missing lanes start
at zero. An explicit future tail-only mode must capture all initial heads
atomically with registration and retain that baseline. Fence name reuse
with a new epoch. Replicas sharing a name compete for one lane per
(S,j). Different names advance independently.

```text
Pull(name) for a candidate lane, in one transaction
  read registration and lane, reject paused, cooling or live grant
  c = checkpoint
  read a bounded ordered prefix of log[j] strictly after c
  if empty return no work for this lane
  verify first q = c + 1 and consecutive q in A, fail on any gap
  in B use the complete ordered prefix, without numeric gap checks
  increment generation and store grant(epoch,generation,nonce,c,end,expiry)
  return records and opaque lane-bound grant after commit

Ack(name,grant) in one transaction
  read registration and lane
  require current epoch, generation, nonce, source, shard and live expiry
  require checkpoint == grant.c and exact stored range match
  set checkpoint = stored end and clear grant and resolved failure
```

Authorize the subscriber and bind the opaque grant to its stored nonce.
Use a stable read version for the batch. Bound the log range read to the
returned prefix where possible so new tail writes need not invalidate it.
An expired grant can be replaced from the same checkpoint. Reject stale,
forged, partial and out-of-order ACKs. After an ambiguous ACK check durable
progress or pull again. Renew only the matching live grant. Unlike the
PostgreSQL clock, Gateway clocks need an explicit skew budget. Check time
on every transaction attempt, stop accepting ACKs early and permit takeover
late by that budget. Fence by transaction conflicts and generation even
if time jumps. This does not guarantee a wall-clock deadline at commit.

The App commits receipts keyed by (projection, original P) and effects
for fresh inserts in one SQL transaction before ACK. Check stream/version
and payload on duplicates. A crash after SQL commit repeats delivery.
A stale worker can still reach SQL, so enforce version preconditions for
ordered effects and use idempotency keys for external calls. Never advance
on a failed batch. Fence failure reports like ACK, back off that lane,
shrink to isolate the first failure and pause on exhaustion. Resume from
the checkpoint. An authorized skip atomically verifies the next failed
record, audits it, revokes the grant and advances one record. Await checks
all token components against that subscriber's original source checkpoints.
Skip or a tail baseline can satisfy it without effects. Fail unknown
positions and honor cancellation while paused.

At 64 shards rotate fairly with randomized starting offsets, bounded
per-lane records, bytes and time, and periodic full head reconciliation.
Cap in-flight bytes and concurrent pulls per subscriber and globally.
Reduce grants on SQL saturation and reserve turns for cold lanes.
Notifications only shorten polling. Measure empty probes, dispatch delay
and starvation as sources and subscriber counts grow.

If scans exhaust the polling budget or miss the dispatch SLO, trial a
partitioned top level of dirty (S,j) pointers over log ranges. Append
writes a fresh marker in the same transaction, independent of subscriber
count. Lease a pointer briefly to schedule bounded subscriber turns.
Use a separate lease key so append cannot erase ownership.
Keep the lane grant as the only ACK authority. Clear only the observed
marker by ordinary read and compare in a transaction after scheduling.
Compare a unique marker nonce, never a reusable boolean. A concurrent
replacement conflicts or survives. Use distinct change
markers if a shared key becomes hot. A crash, lagging subscriber or new
registration can miss a hint, so retain periodic reconciliation and
independent retries. Never wait for the slowest consumer to clear a hint.

## Failure boundaries and movement

Losing one Gateway should cost an in-flight attempt. Losing all endpoints,
shared credentials, network access or FDB write availability can stop the
cell. Replicate ingress and distribute coordinators, transaction roles,
logs and storage across failure domains under a tested replication policy.
Separate log and storage hosts and disks to isolate sync stalls. Proxies,
resolvers, logs and hot storage ranges remain shared. A failed projection
should stall only its lanes, but accumulated history can exhaust shared
space. Alert on retention, lag and disk headroom and throttle admissions
before exhaustion. Independent cells require separate infrastructure.

Adding storage inside FDB leaves S and j unchanged. Verify actual range
placement and evacuation before removing capacity. Changing shard count
requires migration. For a future move between clusters, follow the
[distribution boundary](DISTRIBUTION.md) and Record Layer's incarnation
idea. Cluster stamps are incomparable. Fence the old bucket by committing
a higher generation that disables writes before final copy. Drain in-flight
work through conflict checks, seal the cut, copy history, outcomes, claims,
snapshots and tombstones, and verify counts and identities. Move coupled
streams and claim scopes together or refuse the move. Activate the target
once under a new incarnation and source, then publish routing. Keep the
old fence permanent. Resume interrupted moves from durable phase markers
and fail closed when ownership is uncertain.

Preserve old positions and tokens. Keep sealed logs, grants and checkpoints
servable at their original source until a verified archive can take over
with the old grant authority fenced. Imported history must never enqueue
again. Use per-stream versions and predecessor barriers across incarnations
for ordered projections. No global version or cross-cluster transaction.
Restore a source with its data and reconcile external receipts before
reopening. Never run two writable clones of one source.

Disable deletion initially. Local Delete atomically checks named followers,
removes events, snapshots, steps and claims and tombstones the stream.
Large histories may exceed one transaction. Paged cleanup would need a
different contract covering logical visibility, retired positions, new
subscriptions, outstanding grants, replay and retained outcome reconstruction.
Never silently interpret a missing record as acknowledged.

## Decision gates for future work

1. **Protocol first.** Write failing contract tests against the
   [wire](../proto/urdr/v1/cluster.proto) and local Store expectations
   before implementing A. Race matching and mismatched retries through
   different Gateways, force lost replies, stale rejections and empty
   decisions, and abort multi-event writes. Require one durable outcome,
   original token replay, dense per-shard order and zero partial writes.
   Gate multi-stream extensions separately on same- and different-shard
   races, duplicate claims and inline rollback.
2. **Delivery.** Kill workers before SQL, after SQL and during ACK.
   Race expiry, renewal, skip, registration and concurrent marker removal.
   Disable notifications and strand one subscriber. Require no prefix
   jumps, eventual catch-up after recovery, bounded cold-lane wait under
   admitted load and uninterrupted progress for healthy subscribers.
   After drain compare every receipt, identity, history row, outcome,
   aggregate and checkpoint. Require zero unexplained differences.
3. **Compare A and B.** Predeclare latency, throughput, error, dispatch
   and recovery budgets and a minimum meaningful improvement. Alternate
   repeated runs with identical App binaries where possible, real cart
   create/add/latest reads and asynchronous SQL, matched offered arrivals,
   dataset age, durability, CPU and subscriber load. Separate fixed-VU
   runs. Compare uniform streams, distinct streams forced onto one shard,
   one hot cart and multi-event batches. Record completed adds, drops,
   retries by conflict key, p95/p99, lag and aligned proxy/log/disk waits
   with sampled traces and uninstrumented controls. Reject B on audit
   failure, unresolved API requirements or gains within run variation.
4. **Isolation.** Vary Gateway count and role/disk placement independently.
   Verify movement before scoring added capacity. Test process, host and
   zone loss separately, including stale routes and interrupted cutover.
   Require one writer authority and reconciled recovery within budget.
   No HA claim beyond the tested topology.

These controls follow [LOCAL_FINDINGS](https://github.com/mashiro/urdr/blob/7452ca518cced4dba8b722252f0e8945cb459bfa/experiments/foundationdbcart/LOCAL_FINDINGS.md).
The local 200 adds/s split increased read cost in both orders. Earlier
paired gains bundled several changes. Log push covered 38–52% of pending
time in the local timing study with shared resources. Recruitment did
not imply movement, exit 143 did not prove graceful shutdown, and one
loss run lacked final checks. A lost committed response could surface as
HTTP 500. Gateway counters and retry counts cannot replace durable audits.
None of these observations establishes a production bottleneck or a speedup
for either layout.
