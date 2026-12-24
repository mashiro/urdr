# Trust boundaries for FoundationDB delivery

Historical design notes. For the current layout and supported operations,
see [FoundationDB](FOUNDATIONDB.md).

Design and [opt-in local trial](https://github.com/mashiro/urdr/blob/7452ca518cced4dba8b722252f0e8945cb459bfa/experiments/foundationdbcart/STAMPED.md) for the experimental FDB Gateway. The historical
[dense Gateway](https://github.com/mashiro/urdr/blob/7452ca518cced4dba8b722252f0e8945cb459bfa/experiments/foundationdbcart/DENSE.md#delivery)
keeps its synchronous checks. PostgreSQL and existing numeric positions
retain their delivery and wait semantics.

## Decision

Use a database commit position for ordering, a subscriber checkpoint
for recovery and event counts for lag. Trust FDB and the sole authorized
writer to create an immutable, complete delivery log. Under that
assumption, read the next bounded page and acknowledge the stored grant.
Move cross-copy reconciliation to a separate audit. Keep the dense
path wherever the service must detect a missing row before it advances.

This is a choice of failure semantics. Suppose B is deleted from A, B,
C after a successful commit. A sparse scan can deliver A and C, and the
consumer can acknowledge C before an audit finds the loss. A wait for
C can succeed even though B never reached the projection. A membership
check for B still fails. If this outcome is unacceptable, **do not enable
the proposed path**. No performance result can authorize that change.

## What to borrow from Oracle

Oracle uses a [system change number](https://docs.oracle.com/en/database/oracle/oracle-database/19/cncpt/transactions.html)
as logical database time. Multiple changes can share a number.
[Consistent reads](https://docs.oracle.com/en/database/oracle/oracle-database/19/cncpt/data-concurrency-and-consistency.html)
observe a committed view at a particular point.
[GoldenGate Data Streams](https://docs.oracle.com/en/database/goldengate/core/26/coredoc/ds-checkpointing.html)
separates commit metadata from the opaque record position used to resume.
Borrow that separation. Do not implement an application clock or a
cell-wide counter.

| Question | Authority in this design |
| --- | --- |
| Which stream state did the command decide on? | Contiguous version of that stream, checked at commit |
| Which commits are visible to this read? | FDB transaction read version, local to the read |
| Which event is this? | Immutable source incarnation, shard, full commit stamp and event ordinal |
| Where does delivery resume? | Last event acknowledged by that subscriber in that source and shard |
| How far behind is it? | Committed event count minus acknowledged event count in one consistent read |
| What has been independently checked? | Audit coverage through a recorded cut, with its observation time |

The [FDB versionstamp](https://apple.github.io/foundationdb/api-c.html#c.fdb_transaction_get_versionstamp)
has eight bytes of commit version and two bytes ordering transactions
within that version. Keep all ten. Append a big-endian uint16 event
ordinal unique across the transaction, including any grouped commands.
Do not subtract stamps, infer holes from their spacing or compare them
across clusters. Return a versioned opaque token to Apps. Only the
Gateway decodes and compares positions within a lane.

Example: a transaction starts first and stalls. Another commits events
at (V, 3, 0) and (V, 3, 1). After acknowledging the first, resume
strictly after that full key so the sibling is still delivered. The
stalled transaction commits later at a greater stamp. Its earlier start
time cannot put an event behind either checkpoint. This depends on
writing the log in the original transaction. Asynchronous backfill into
a live log under old positions would break the argument.

## Trust and enforcement

| Boundary | Trust | Enforce |
| --- | --- | --- |
| FDB | Atomic durable commit, consistent ordered range reads, commit stamps | Resolve ambiguous commits by stored outcome and stable request identity |
| Gateway writers | Every event gets one log entry and matching history in the same transaction | Restrict writes to the Gateway, validate layout and incarnation at startup, fence owner changes, forbid in-place repair, deletion and backfill |
| Network and workers | Requests may be delayed, repeated or lost | Authenticate, bind grants to subscriber and lane, reject stale generations and changed requests |
| Subscriber | A successful ACK asserts that all effects in the grant are durable | Commit receipts with SQL effects before ACK, reject conflicting duplicates, use idempotency keys for external calls |
| Operators and migrations | Restore or software bugs can violate the writer invariant | Audit independently, halt affected lanes on evidence of damage and reconcile before resuming |

These are deployment prerequisites. The experimental Gateway currently
lacks production access controls. A client with arbitrary FDB write
access can violate the model. Neither a grant nor a checkpoint proves
an external application actually performed its work.

## Request path

1. **Append.** In one transaction check the owner fence and prior
   command outcome before accepting the expected stream version. Store
   the new head, history with stamped pointers, versionstamped log keys
   with complete delivery envelopes, and replayable outcome. Atomically
   add the number of new events per affected shard to its event total,
   without reading that key for allocation. Empty decisions, rejections
   and replays add zero. Bound the counter lifetime to prevent overflow.
   Resolve stamps after commit. Retry a lost reply with the same ID and
   digest. Never mint a replacement position for a replay.
2. **Pull.** Probe for work using hints with periodic fair scans. In
   one transaction read the authoritative registration and lane with
   conflict tracking. Check epoch, pause, expiry and generation. Seek
   strictly after the checkpoint within that source and shard, in key
   order, subject to a byte limit. The default is at most 32 events.
   The [local wide Pull trial](https://github.com/mashiro/urdr/blob/7452ca518cced4dba8b722252f0e8945cb459bfa/experiments/foundationdbcart/STORAGE.md)
   allows up to 256 for stamped delivery. Never skip an
   undecodable row. Verify key scope, order, envelope and stream routing.
   Keep required predecessor checks across moves. Store one grant with
   source, shard, subscriber, epoch, generation, nonce, previous position,
   end, actual count and expiry. Return it only after commit. No history
   join or scan of the remaining backlog. If a same-version total proves
   that an exhausted range is short, stop immediately. A truncated page
   alone cannot establish completeness.
   For example, with 20 pending, a complete scan returning 19 is
   inconsistent. With 4,096 pending, seeing the first 32 tells us
   nothing about a missing interior key. A byte-limited page does
   not indicate exhaustion.
3. **Apply and ACK.** Process the entire grant in order. On a crash
   after SQL commit, allow redelivery and deduplicate by original event
   identity. In one FDB transaction verify the live registration, exact
   stored grant, generation, expiry with clock skew allowance, and
   unchanged starting checkpoint. Advance to the stored end, increment
   the lane's acknowledged count by the stored count and clear the grant
   atomically. Ignore client-supplied progress. No reread of the log or
   history. A lost ACK response cannot increment the count twice. Reject
   partial ACKs. A failed or expired grant leaves the checkpoint intact.
4. **Passed.** For every token component validate the codec, source,
   shard and actual log key, then compare with the matching subscriber
   checkpoint at the same read version. Retain the exact history-copy
   check for that target. Reject missing, malformed or foreign positions,
   even below the checkpoint. An existing event ahead of progress returns
   false. This is a point check, not proof about unrelated earlier rows.
5. **Lag.** Read totals and acknowledged counts at one read version.
   Start both lane fields at zero for a new subscriber. Treat a negative
   difference, a missing established total or an impossible checkpoint
   as an error. Exact lag assumes the writer invariant. A count alone
   cannot locate a missing event. Keep totals off the ACK write path.
   The shared atomic add still costs writes and can become hot.

## Audit, repair and rollout

Capture an immutable per-shard upper key and total in the same read.
Periodic client renewal runs incrementally in parallel across shards from
each shard's recorded `audit_cut` watermark (bounded to newly appended
events) and renews proactively in the background with singleflight
coalescing before the audit window expires so `Pull`, `RenewGrant`, and
`Passed` do not block on history size. Call `foundationdb.Audit(ctx, client)`
for an on-demand full scan from offset 0 to catch damage below an earlier
cut. Both paths check shard counts, log row digests, log-to-history links,
stream versions, and paginated subscriber `lane` checkpoints (`outcome` keys
and unreferenced orphan heads are not scanned). Audit expiry updates
monotonically (compare-and-max) so slower clients cannot roll back a fresher
expiry. If audit renewal falls behind the 90-second window, delivery RPCs
return retryable `Unavailable` until renewal completes. Use the original
positions to reconcile application receipts through an independently captured
acknowledged cut. The application owns SQL access. An audit over multiple
reads assumes immutability and cannot promise instant detection.

On a shard log or directory mismatch, write `"halt"` to the cell's audit key
and a stop mark to the control record of every shard in the same transaction,
so `Check()` (`/readyz`), `CommitDecision`, `Pull`, `RenewGrant`, `Ack`,
`Passed`, `CaptureReplay`, and `ReadReplay` all fail with `DataLoss`, and
retain evidence. A corrupt subscriber `lane` marks only that subscriber lane
`Halted` (returning `DataLoss` for that subscriber's delivery RPCs) without
halting cell writes or healthy subscribers. A halted cell does not report
healthy. Reconcile from a verified source, rebuild affected projections
and account for irreversible external effects before reopening (see
[OPERATIONS.md](OPERATIONS.md#foundationdb-audit-and-recovery)). Never
silently adjust a count or skip a row. A lost cell can still stop all
its lanes. Hot streams still serialize on their heads. Adding Gateways
does not change shard mapping or existing positions.

Start on a fresh isolated source. For a future cutover, fence old writes,
seal and drain each old lane, preserve old token resolution and receipts,
then open a new incarnation. Never reinterpret dense tokens as sparse
or compare stamps across restores. Rollback after new writes requires
another fenced transition and reconciliation. Reverting code alone
cannot recover those writes.

The [existing trial criteria](https://github.com/mashiro/urdr/blob/7452ca518cced4dba8b722252f0e8945cb459bfa/experiments/fdbpositions/README.md#decision-rule-fixed-before-implementation)
still apply. The sparse append experiment did not pass them. This
isolated App trial explores the cost of a different trust boundary. Before any switch, obtain
explicit acceptance of delayed corruption detection and the repair
procedure. A future authorized trial should compare the current dense path and
the proposed bounded path with identical workload, durability, telemetry
and background audit load. Include hot streams, uneven shards, a deep
backlog, same-name consumers, stale grants, lost replies, delayed commits,
cache loss and crashes on both sides of SQL commit. Inject deletion before
Pull and after grant. Demonstrate which faults stop immediately and which
require audit, including an audit outage. Measure HTTP and ACK throughput,
p95/p99, outstanding events, audit age, errors and final reconciliation.

The [December 16 probe](https://github.com/mashiro/urdr/blob/7452ca518cced4dba8b722252f0e8945cb459bfa/experiments/fdbpositions/OWNED.md#delivery-results)
measured a full unread-range count for sparse positions. Its 2.849 ms
median at 4,096 pending events does not measure this proposed path.
