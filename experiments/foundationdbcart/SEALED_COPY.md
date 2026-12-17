# Offline sealed bucket copy

## Design and rejection criteria recorded before implementation

Extend the [guard experiment](OWNER_GUARD.md) in test code only. Use
two independent databases and trusted immutable layout bindings. In one
source transaction retire the exact active guard and reserve the move
(bucket, old incarnation and generation, domain, type, move ID and fresh
destination incarnation). Never retarget it. Scan head, history and
outcome separately, filtering by the existing bucket hash. Persist a
cursor, counts and an ordered SHA-256 chain over framed raw keys and values
on the source. Only the completed manifest authorizes transfer.

Reserve the destination with an inactive guard. Re-scan the frozen source
in bounded pages. Atomically advance destination progress with insert-only
staging writes under a separate prefix. Compare progress on retry. Seal
against further writes before independently scanning the entire staging
prefix and comparing with the source manifest. Stop at verified. A separate [activation fixture](ACTIVATION.md) starts there. No live
import, activation, routing, log append or counter allocation.

Reject any stale authority or competing target accepted, partial page
commit, progress rollback, publication, writable target, omitted result,
cross-bucket row, duplicate, byte or token change, or verification despite
a mismatch. Require restart from stored state after interruption and both
branches of unknown commits, including pages containing no selected rows.
Assume intact source data at retirement and trusted, persistent metadata.

## Offline procedure and evidence

From this directory with the pinned modules already cached, run

```sh
bash owner-test.sh -race -vet=all
python3 -IB -m unittest discover -s owner_model
```

Both Go passes and nine Python tests passed locally. The Go script uses
the actual tuple codec and two maps behind separate transaction doubles.
The range double sorts matching map keys in memory and returns at most
the requested number. It models neither range conflicts nor FDB costs.
No persistence, transport, native transaction or HA result follows.

[Tests](_dense/sealed_copy_fake_test.go) use real CommitDecision writes.
One unrelated stream consumes positions 1–3. The selected bucket has
one head, three history records at 4–6 and three outcomes including empty
success and rejection on two headless streams. Compare all seven raw rows,
decode positions and token, and require exactly two more target keys
(guard and checkpoint). Exercise limits 1, 2, 3 and 32, rebuilding the
databases from retained keys after each call. Inject lost responses with
and without committed writes. Race a second destination, an occupied
target, a rival source and a late page. Substitute an equal-valued foreign
head, omit a rejection, repeat an outcome under another key, change a
value, preinsert a collision or remove a source row after sealing.
An early resume implementation could freeze an unrelated active bucket.
Separating explicit retirement from resume closed that failure.

## Protocol

Use [move](_dense/sealed_copy_test.go) only with trusted guarded layout 2
Gateways on independent stores. Use unique, never reused incarnations,
a fresh empty target bucket, the same domain and stream type, and a
unique externally assigned move ID. The cut and import keys each occupy
one slot per bucket under their local domain and source. Both bind the
same tuple including both shard counts and the old and next generations.

1. Call `begin()` explicitly on the chosen move. It compares the active
   guard and atomically writes the inactive next generation and cut
   checkpoint. On ambiguity repeat exactly that call. A bare freeze
   without a bound cut cannot be adopted. Retirement is permanent.
2. Repeat `step(limit)` with those immutable inputs until `verified`.
   Resume requires a matching cut. The manifest pass reads ordinary
   ranges in family order. Each cursor is the last physical key, even
   on a page filtered to zero. Resume from that key plus a zero byte.
   Exact multiples require an extra empty read. With 1–32 rows and the
   dense 64 KiB value ceiling each page has at most 2 MiB of values,
   plus bounded keys and metadata. A zero-initialized digest chains the
   tuple of previous digest, full source key and raw value for each
   selected row. Persist counts by family and the digest with progress.
3. After sealing, reserve the target only on absent guard and import
   marker. A conflict leaves the old bucket retired. For each page read
   target progress, fetch a source page separately, then compare exact
   progress and inactive guard in the target write transaction. Insert
   original key/value pairs with the key prefixed by the local stage
   namespace. A changed checkpoint yields `retry`. Discard that page
   and call step again. Stop on errors and inspect both stores. Never
   infer ownership from timeouts or change the destination to recover.
4. Require the second source digest and counts to match before switching
   to verification. No mover writes rows in this phase. Read the entire
   staging prefix in order, strip it and recompute the inventory. Only
   an exact match records verified. Both guards stay inactive. No normal
   head, outcome, history, counter, log or route is installed at the
   target. Retain old logs, grants and progress for old tokens.

## Limits and native acceptance

Head, history and outcome keys start with stream ID after the family.
There is no bucket index. Each pass scans all three families across the
source domain, twice in total, then verification scans the staged bucket.
Each page has its own read version. Only the selected bucket must be
immutable across pages. Every writer must honor the same ordinary guard
read. Other buckets can cause range conflicts during manifest updates,
and sustained churn ahead of the cursor can delay completion. The proof
assumes valid source rows at freeze, exclusive protocol writes, no
out-of-band stage edits, metadata rollback, deletion or clone reuse.
A digest cannot discover damage predating the manifest or later edits
behind a verification cursor. There is no repair or garbage collection.

Freeze stops bucket service indefinitely here. Loss of either cell or the
mover stalls progress. Adding another Gateway cannot split a hot head or
remove shared transaction roles. A destination adds no serving capacity
until a separate activation and routing protocol exists. Coupled streams,
claims, snapshots, tombstones and previous imports are outside this trial.

Before adoption repeat on independent durable FDB clusters with native
clients and an independent command ledger. Require real guard conflicts
and retry reads on direct and grouped paths, both commit orders, concurrent
unrelated traffic and bounded transaction sizes and age. Kill and restart
movers around every local commit, isolate either cell, force unknown
outcomes and race competing bindings. Audit complete source and target
ranges, positions, tokens, unchanged target log and counters, persistent
fences, zero visibility and zero discrepancies after recovery. Measure
scan amplification, retries, outage and unaffected-cell latency against
predeclared budgets. Require separate [activation, delivery and failure
tests](owner_model/README.md) before serving any imported data.
