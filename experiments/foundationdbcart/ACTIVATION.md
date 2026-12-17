# Offline activation of one frozen bucket

## Design and rejection criteria recorded before implementation

Start at 69da32f with the two independent doubles and real dense Gateway.
Require the exact permanent sealed cut and verified import from
[sealed copy](SEALED_COPY.md). One trusted move only. In bounded local
transactions, translate staged keys to insert-only destination keys,
then independently scan the destination families filtered by bucket,
normalizing keys to the original source for the manifest comparison.
Persist cursor and inventory with each page. Keep the destination fenced
until a separate local compare-and-set records activation and its origin
with the next guard. No distributed transaction or source reactivation.
Reject another hop. Keep staging immutable as evidence for guarded history
reads. Use its per-stream head as the boundary and require exact original
records below or at it. Above it require local positions.

Reject if an incomplete, changed, foreign or stale move can serve, a
competing operation can overwrite progress, or a lost reply in either
branch or restart can lose data or reset a newer append. Require exact
replay including headless outcomes, changed-input refusal, pinned pages
across the cut, continuous versions and fresh dense local positions.
Reject any historical enqueue. Do not publish for real traffic without
a proven predecessor barrier across old and new delivery.

## Reproduce offline

From this directory with the pinned Go modules already cached, run

```sh
bash owner-test.sh -race -vet=all
python3 -IB -m unittest discover -s owner_model
```

The [fixture](_dense/activation_fake_test.go) uses separate maps and
actual Gateway methods. Both the regular and readcontract builds use
the local double. Native execution is skipped. No wire, default layout,
route publisher or administrative endpoint changes. The mover exists
only in test binaries.

## Procedure and recovery

1. Follow [sealed copy](SEALED_COPY.md) through verified. Supply exactly
   the original move inputs on restart. Keep the source inactive forever.
   The mover reads its sealed checkpoint independently before each call.
   Only trusted, permanent retirement makes that evidence reusable.
2. Repeat [install(limit)](_dense/activation_test.go) with 1–32 rows
   until ready. Each callback reads the inactive guard and exact import
   binding. Copy only heads, history and outcomes from staging, changing
   the key namespace while preserving values. Refuse occupied keys.
   Commit progress, counts and digest with each page. At end require the
   sealed inventory, then enter audit. A committed retry can advance
   another page. The bound applies to each transaction attempt.
3. Audit scans all three ordinary destination families by physical key,
   including other buckets. Compare selected values with staging and
   recompute the sealed inventory under source keys. At 32 rows this
   reads up to 2 MiB of ordinary values plus 2 MiB of staged values,
   excluding keys and metadata. Empty and filtered pages still advance.
   A mismatch leaves a fenced, possibly partial installation. Stop and
   investigate. There is no cleanup, retargeting or automatic repair.
4. Call activate separately. Require the exact ready checkpoint, sealed
   inventory, absent origin and inactive next generation. A single
   destination transaction records active, the original source and shard
   width bound to the new guard, and the active guard itself. Retry an
   ambiguous activation with the same inputs. An already active match
   returns without touching stream state. A later retirement fences it.
   Never infer success from silence. No step commits across cells.
5. Exercise only the test Gateway. Guarded reads check local origin
   metadata in the page transaction. Keep staging permanently. Each
   imported stream uses its staged head and exact staged record bytes
   plus the old shard function. Headless streams start at zero. New
   events use only the destination shard and counter. Reads after
   activation need no live source connection. Original tokens still
   depend on source acknowledgements.

## Evidence and limits

Both offline Go passes and all nine Python model tests passed locally.
Before the history change all three recovery cases failed with DataLoss
on the mixed page. An initial audit of ordinary keys alone missed a
deleted staged record after installation. Checking both copies caught
it. Tests restart from retained keys, inject absent and committed retries,
append during a lost activation reply, pause a page until after activation
and append, and reject another move from the imported bucket. They check
version-zero success and rejection, changed commands and payloads, the
original token at sequence 6, versions 1–35 across two pinned pages,
and an existing destination log with a different shard width.

Assume valid source state at retirement, persistent trusted metadata,
exclusive protocol writes, unique incarnations and no rollback. A digest
cannot detect out-of-band edits behind a completed audit cursor. Staging
doubles retained data and adds point reads to history. Unrelated writes
can delay the domain scan. Loss of either cell or the mover can prolong
the write outage. More cells can redistribute buckets but cannot split
a hot head. Shard counters, transaction roles and ingress remain shared
within their scope. The double models neither native range conflicts
nor durability, network faults, availability or performance.

## Publication blocked pending native acceptance

**Do not publish this route for real traffic.** The [offline delivery
barrier](PREDECESSOR.md) exists only in tests. Require every ordered
subscriber to drain predecessors or
durably gate each new stream version on its predecessor across sources.
Retain old logs, grants and progress. A crash after an external effect
before ACK can redeliver. Commit receipts with effects and deduplicate
by original position. A successful wait requires acknowledged progress
at the token's source. Activation alone proves no such progress.

On independent durable FDB clusters repeat the [guard](OWNER_GUARD.md)
and [copy](SEALED_COPY.md) gates with a separate command ledger. Kill
and restart movers around every commit, force both unknown outcomes,
race stale routes and movers with direct and grouped writes, and audit
every installed byte, version, outcome, token, log and counter. Require
one writer at most, no imported enqueue and monotone route publication
only after activation. Delay old delivery, crash after effect commit,
and send new events early. Require zero gaps, overtakes or duplicate
effects and correct waits. Reject unsupported coupled state and further
hops. Measure transaction size and age, scan cost, outage, catch-up and
unaffected-cell latency and errors under independent ingress, process,
host and zone losses against budgets declared before testing.
