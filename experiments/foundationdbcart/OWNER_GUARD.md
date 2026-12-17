# Single-cell dense ownership experiment

## Design and rejection criteria recorded before implementation

Use the [design](../../docs/FDB_DESIGN.md) and [offline model](owner_model/README.md)
at 2c64228. Opt in with a separate guarded layout. Bind an immutable route
to each Gateway before serving. Derive a stable bucket from type and ID
independently of log width. Pin the expected source incarnation and
generation outside the retry loop. Check exact active bytes by ordinary
transactional Get before every decision, lookup or history page. Preflight
the entire group before staging anything. Reject the group on any fence.
Keep existing member semantics after successful preflight. Only test
fixtures may create an absent guard or permanently freeze the exact owner.

Reject on any mutation after a freeze ordered first, stale or missing
authority accepted, attempt that skips a guard or upgrades its route,
leaked tentative answer, partial reservation, changed payload replay,
second effect or token drift after a lost reply. Require a writer ordered
first to remain in the sealed data. Test append, empty success and rejection
from missing keys, both commit orders, unknown outcomes and mixed buckets.
Keep defaults and wire intact. No claim about cross-cell movement or HA.

## Contract and setup

Use a fresh domain and unique durable source incarnation. Add
`-owner-generation 7` to the dense Gateway arguments for this example.
The allowed range is 1 through 2^63−2. Omitting the flag keeps layout 1
and the existing unguarded behavior. Layout 2 records the fixed bucket
count and rejects unguarded opens, and vice versa. A generation is a
routing expectation, so opening another guarded Gateway does not change
any bucket. Readiness says nothing about bucket ownership.

The trusted route here is a dedicated endpoint with one fixed source and
one generation for all requests. Use store.Shard(type and stream ID, 4096)
for the bucket even on a one-shard log. Pin this triple before entering
Transact. The batcher clones the request at enqueue and uses the same
immutable Gateway when draining. A retry never learns a new generation
from storage. There is no client route field. Never transparently repoint
an old endpoint to a new incarnation. The unchanged wire cannot identify
an old caller sent to a different Gateway.

Only the test binary has provisioning operations. In a fixture, call
`g.register(g.route(id))` once per distinct fresh bucket. Registration
requires absence. Freeze with `g.freeze(g.route(id))` on a second Gateway
with identical routing. This compares exact active bytes and writes the
next generation inactive. Neither operation clears a key or reactivates
a bucket. After an ambiguous administrative response inspect durable
state before proceeding. Assume trusted provisioning, no key deletion
or metadata rollback and no source reuse. Restoring identical old bytes
would defeat this check. The separate [sealed copy test](SEALED_COPY.md) reserves a move during
retirement. Neither fixture activates a target.

1. Existing RPC shape checks and queue admission precede the transaction.
   Before head or outcome processing, require the exact canonical tuple
   (bucket, source, generation, true) at the domain/source guard key for
   that bucket. Missing, malformed, inactive and mismatched guards all
   yield FailedPrecondition. A group fence fails every member, including
   matching replays, with no answers or mutations from that attempt.
2. With authority established and a valid head, a saved stream/ID wins
   over expected version. Compare command and payload digest. A mismatch
   yields InvalidArgument. Otherwise replay the original result and token.
   A fresh ID requires the current version (zero on a missing head) or
   gets Aborted. Empty success and rejection save only the outcome.
   Only fresh successful appends consume shard positions. Existing member
   errors stay local within an authorized group.
3. On conflict discard all tentative replies. A lost commit response may
   leave an entire attempt durable or absent. Retry the same identity and
   content. If fenced, resolve externally on the authoritative route.
   Failure after retry does not prove that the first attempt was absent.
   A read-only replay, lookup or history page can linearize before freeze
   and return later. Delivery and old log positions are unchanged.

## Offline evidence

From this directory with local Go tools, Python 3 and cached modules run

```sh
bash owner-test.sh -race -vet=all
python3 -IB -m unittest discover -s owner_model
```

The script copies the pinned Go tuple codec into a temporary module and
substitutes [_ownerfake](_ownerfake/fdb.go) for the native binding. It
runs the actual direct and queued Gateway methods, grouped callback,
layout binding, protobuf and tuple encoding. The second pass also compiles
the readcontract overlay and native test against the double, skipping
native execution. The double compares changed point values at commit,
panics on snapshot use and injects retries with and without durable
writes. It does not simulate FDB conflict ranges, equal-value rewrites,
native retry policy, transport, crash recovery or persistence. Only
bounded forward range reads over fixed data are modeled.

Before wiring the checks, an unregistered append and a writer resumed
after freeze both committed. Both offline passes now pass, including
the 36 direct/queued order cases and mixed groups. All nine Python model
tests pass. Native compilation here stopped at missing foundationdb/fdb_c.h.

## Native acceptance still required

On an empty disposable durable cluster with the matching native client,
cluster file at /tmp/fdb.cluster and the experiment's pinned binding in
a temporary module file, run from this directory

```sh
go test -modfile="$MODFILE" -tags ownernative -run '^TestOwnerNative$' -count=1 ./_dense
```

This smoke test interleaves a second Gateway freeze before commit.
Require a real conflict and retry, no leaked success and position one
for the unaffected bucket. Also reverse the order and audit the sealed
data independently. Repeat across processes for every decision kind,
mixed groups and both branches of real unknown commits. Require exact
outcomes, histories, heads, counters and logs, no post-freeze writes
and no missing or duplicate positions. Exercise stale endpoints, wrong
incarnations and restart with persistent fences.

A frozen bucket can stall unrelated members of its group. Hot streams
and shard counters remain shared, and sequential guard reads can add
latency. Adding Gateways does not split a head. Loss of ingress or cell
quorum can still stop all writes. Adding storage in one cluster leaves
routes fixed. Moving data across cells still needs the sealed copy,
verification, activation, publication and fault tests in the
[model](owner_model/README.md). No throughput, failover or isolation
claim follows from these tests.
