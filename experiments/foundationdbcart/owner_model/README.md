# Bucket ownership during a dense cell move

## Hypotheses and rejection criteria recorded before implementation

Model one bucket with one stream and one dense shard per source. Assume
durable local atomic commits, unique source incarnations, trusted movers
and no rollback of committed metadata. There is no common database clock
or atomic operation spanning cells.

* Pause a new decision after reading the active guard. Freeze by changing
  only the guard and recording the destination. With a cached or snapshot
  guard and unchanged data keys, expect a late commit even after activation.
  Reject the demonstration if the control cannot produce a divergent cut.
* With an ordinary guard read on **every** attempt, require the writer to
  serialize before freeze and enter the copy, or conflict and fail closed
  on retry. Reject any late mutation including empty success or rejection.
* At every interruption allow at most one active writer. Refuse a different
  destination, partial or corrupted copy, stale generation or delayed
  activation. Repeating a completed step must preserve newer writes.
* Resolve either branch of an unknown commit by the original command ID
  and content. Reject any changed command or payload, missing outcome,
  new token on replay, gap, reordered event, double enqueue or duplicate
  effect. Preserve stream versions across fresh source-local sequences.
* Expect a write outage between freeze and activation. A disconnected
  source cannot authorize takeover by silence. An independent healthy
  cell should still commit under the model's independence assumption.

## Reproduce offline

From the repository root with Python 3.10+ and only its standard library:

```sh
cd experiments/foundationdbcart/owner_model
python3 -IB -m unittest discover -s . -v
```

All nine tests pass, including the deliberately unsafe control. Setting
the default of `Cell.begin` to `snapshot=True` made the three conflict
assertions for append, empty success and rejection fail. The control
commits version 1 as x on A and z on B. A's late outcome is absent on B.
This is a counterexample under the model's assumptions. No native FDB,
transport, persistence, crash recovery, timing or capacity was measured.

## How the fence works

[Dense CommitDecision](../_dense/gateway.go) and the optional
[batch path](../_dense/batch.go) read heads, outcomes and applicable
counters. None must change when a mover freezes a bucket. A startup
check, route cache, delivery grant or snapshot guard alone therefore
leaves that race open. The PostgreSQL [owner lock](../../../store/postgres/schema.go)
and [conflicting retirement](../../../store/postgres/buckets.go) provide a
reference for the serialization requirement.

For [layout A](../../../docs/FDB_DESIGN.md), bind the requested source
incarnation to the local store and carry the requested bucket generation
unchanged into every transaction callback. Before consulting saved results
or deciding, issue ordinary Gets of every affected guard in that transaction,
including every batch member. Require active and exact generation.
On conflict discard tentative answers and repeat all reads. On fencing,
refresh the route outside the transaction and retry the same logical stream,
ID, command and canonical payload. Never silently upgrade a stale request.
Apply the same authority check to lookup and pinned reads. A read-only
replay can linearize at its read version and reply after freeze.

The model represents a route by a Cell object and generation. The commit
step validates the observed guard, head, absent outcome and optional
counter against monotone values. The head and counter are list lengths.
One immutable record carries stream version, (source, shard, sequence)
and value. Requests are prevalidated. Raw canonical bytes stand in for
their digest. Events and expected version are decision inputs, outside
the saved request identity. A saved result wins over a stale expectation.

## Recoverable move

1. In the source alone, conditionally retire the exact active generation,
   increment it and bind one fresh target incarnation. A writer ordered
   before this step is included. A conflicting writer must retry. On an
   unknown result read back the source marker before proceeding. Never
   infer retirement from a timeout. Keep the retired guard permanently.
2. The immutable Cut represents the sealed source plus a verified manifest.
   In practice scan the stable data after retirement in bounded pages.
   Persist source, target, generation, bucket, counts and content digests.
   Copy chunks idempotently into a non-serving namespace, checking the
   exact move and staging state on every write. Include outcome-only keys.
   The model uses two chunks and compares full values. It assumes a trusted
   transfer of the cut and unique destination namespace per move.
3. Verify completeness and identities, seal staging against further edits
   and conditionally activate locally. A large copy needs a durable verified
   marker bound to immutable chunks before the final local transaction.
   Recover lost replies from that marker and guard. Publish the route only
   after activation, monotonically by generation. A delayed publisher must
   never roll back the route. A return to address A uses A2 with generation
   3. Old requests and old activation messages stay fenced.

Tests drop replies and repeat steps with retained cell state. Stale routing
is injected directly. The model has no directory implementation. Imported
history retains positions without populating the new log. Keep original
logs, grants and checkpoints available at their sources. The example
consumer commits receipt and effect together and requires the next stream
version before accepting a new position. Missing predecessors block ordered
effects. Old tokens still depend on old progress or verified archival
handoff. A successful wait requires acknowledged progress, and a crash
before ACK can redeliver.

## Availability and native acceptance gates

Freeze through activation deliberately stops writes for the bucket.
Missing proof, a failed mover or a failed route publisher can extend the
outage. A lone endpoint, Gateway, directory on cache miss, shared network
or unavailable FDB quorum can still stop service. D's progress in the test
follows from disjoint state. It establishes no production isolation.
Additional Gateways share hot heads, shard counters and FDB transaction
roles. Moving a bucket can shift load but cannot parallelize a single head.

Before considering adoption, use separate durable clusters and redundant
ingress with an independent command ledger. Predeclare recovery, catch-up
and unaffected-cell latency/error budgets per fault. Require all of:

* Pause real direct and grouped callbacks after guard reads, commit freeze
  on another Gateway, then resume. Capture conflict and fresh guard reads on
  retry. Reverse the order too. Include mixed buckets, first writes, empty
  results, rejections, duplicate IDs and changed content. Require zero late
  writes and no partial reservations. Exercise real unknown commits during
  partitions and audit both committed and absent outcomes.
* Kill the mover before and after each local commit, during paged copy and
  around publication. Restart from persistent markers. Race competing
  targets, stale caches and A to B to A2. Require at most one active owner,
  no promotion without evidence, exact heads, history, outcomes and tokens,
  and contiguous source-local logs. Move coupled streams, claims, snapshots
  and tombstones consistently or refuse unsupported moves.
* Delay old grants and ACKs, lose replies after SQL commit, and deliver new
  versions early. Audit original token waits, grant authority, checkpoints,
  SQL receipts and effects. Require zero missing or duplicate effects, zero
  imported enqueues and ordered application across the cut.
* Lose ingress, Gateway, database process, host and zone independently.
  Measure outage, errors, retries, queue age, catch-up and cold-cell progress
  against the budgets. Follow [distribution tests](../../../docs/DISTRIBUTION.md)
  for one, two and four cells at matched and fixed-total resources.
  Separately add storage **inside one FDB cluster**. Verify range movement
  and evacuation against a no-add control with unchanged source, shard and
  generation. This physical redistribution needs no inter-cell cutover.
