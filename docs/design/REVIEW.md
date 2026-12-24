# Review record for the third edition

[Design](README.md) · [Evidence and acceptance tests](EVIDENCE.md) ·
[Quint models](../../proofs/README.md)

**Final decision on 2026-12-24.** All three reviewers reported no
outstanding findings in round six. They reviewed the design and the
acceptance criteria together. The review did not establish correctness
of the implementation or performance under load.

Each round used a fixed pair of documents and three independent reviews.
The first three rounds each had a different set of reviewers. The third
set reviewed the remaining revisions, checking earlier fixes as well as
new counterexamples and consistency between the two documents.

The identifiers below are SHA-256 prefixes of the original Japanese
documents. The English edition in this directory preserves their section
numbers. Its wording, links and implementation status differ from the
originals, so its files have different digests.

| Round | Design | Evidence | Outcome |
| --- | --- | --- | --- |
| 1 | `ad009b4db1e3` | `a07053eac716` | All three reviewers found issues. Both documents changed. |
| 2 | `243b4f66d99b` | `7e8c5082b5af` | All three reviewers found issues. Both documents changed. |
| 3 | `dbaecc81dce2` | `db98ed0d5e76` | All three reviewers found issues. Both documents changed. |
| 4 | `9c8dd1b7ef27` | `7160e5ec8515` | Earlier findings were resolved. Two reviewers found two further issues. |
| 5 | `dec1a64b8948` | `2475c6aced5e` | One reviewer found an inconsistency in the evidence. Only that document changed. |
| 6 | `dec1a64b8948` | `9009efe374e5` | All three reviewers reported no further findings. |

## Round 1

- **Commands and FoundationDB.** Derive the possible target types
  conservatively from the stored type. Avoid applying the same conversion
  twice. Connect an audit stop for corruption to conflict checks across
  all shards. Revalidate a result obtained at a stale read version even
  when replay makes no writes.
- **Delivery.** Distinguish a Connect code from a durable decision. Account
  for a delayed first send, a rejection arriving first and divergent
  requests after reconstruction. Specify authority to reconcile without
  sending. Prevent skips from discarding unresolved sends.
- **Views and erasure.** Reject dependencies on evidence that cannot be
  produced outside the start range or after retirement. Distinguish a
  concurrent commit of an old batch from a new delivery. Record preparation
  in an external ledger before deciding irreversibly to erase data.
- **Timers and handoff.** Give direct schedules a reservation ID and a
  generation. Test late cancellations, scheduling again after restore,
  and reading and collecting a Step after its owner changes.
- **Measurements.** Count additional reads in `CommitDecision`. Separate
  the submitted batch size from the actual transaction size. Record use
  of a read hint for each attempt.

## Round 2

- **Loss of the published View.** An Action that no worker has claimed
  can still depend on publication. Allow an isolated rebuild of the same
  View contract, independent validation and publication, followed by
  transfer of the dependency.
- **Sends and skips.** Revoke the grant in the transaction that checks
  for unresolved sends. Reject a late reservation. Separate recovery of
  lost attempts and divergent histories from reconciliation of attempts
  still present.
- **Handoff and measurements.** Define the range a wait can query when
  `FromReactor` copies parked work. Count attempts that got replies
  separately from operations with a committed decision.

## Round 3

- **Reconciliation and retry.** Store how the targets were selected.
  If another Cell might erase a target, retain evidence for reconciliation
  alone or defer erasure until resolution is confirmed.
- **Views.** Specify which applications a baseline can prove. Before
  erasing an order, check other orders that depend on the same View.
  Include generations retained solely for evidence in the erasure plan.
- **Restore and reservations.** Reconcile cancellations, replacements
  and operational decisions to give up that occurred after the recovery
  point. Show operators which committed reservations survive a skip.
- **Measurements and tests.** Separate command tokens from event
  positions. Measure `Unique` conflicts with the rule actually registered.
  Correct the treatment of missing parking counts and external sends
  authorized before a stop.

## Round 4

- **Restoring both databases after a View skip.** Keep the preparation
  and result of an operator decision in a ledger that survives rollback.
  Restore the prohibition before reusing a generation. Keep the generation
  closed while the outcome is unknown.
- **Stronger publication requirements.** A delayed first send may still
  arrive under the previous contract. Apply a stronger requirement only
  where prior exposure can be ruled out.

## Round 5

The evidence suggested that only Actions requiring publication had to
declare the generation they depended on. The corrected criteria require a
generation even when an Action waits only for application. Publication adds
a further condition. Both issues from round four were resolved.

## Round 6

All three reviewers confirmed that the dependency rule agreed with
sections 7.2, 7.3 and 8.1. They reported no remaining issues with the
design or its acceptance criteria.

## Small ordering checks

After the first two rounds, the review enumerated the orders permitted by
the dependencies in four small scenarios. Each row shows a failure possible
with a guard removed and the number of orders examined with the guard in
place. None of the corrected orders reached the failure.

| Guard | Failing order without the guard | Orders checked |
| --- | --- | ---: |
| View prohibition | Forbid the update, release later work, cancel the order, then let a late creation restore it. | 4 |
| Cancellation by reservation ID | Retry schedule A, cancel A, schedule B, then let a delayed cancellation of A remove B. | 8 |
| Recoverable erasure intent | Decide to erase in the Cell, then restore an earlier backup before recording the decision externally. The intent disappears. | 4 |
| Operator skip and effect reservation | Commit a skip, then let a worker that already reacquired the event reserve its first send. | 3 |

The first three scenarios used four operations each and the last used
three. Each commit was atomic. The restore check tracked only whether a
record existed at each stage. These checks did not model the network,
database isolation, progress or the full system state space.

## Source revisions

The sixth review and the subsequent design model checks used the same
source pair. The full SHA-256 digests identify the reviewed originals.

```text
dec1a64b89487f2aedae461e4a34f0f94d975d5a3918bb0bb24ab0b920a3c225  urdr-next-v3.md
9009efe374e5a0e3a25179e27bb123e9d5fc8c072aeddde2416783fd1495a4e2  urdr-next-v3-evidence.md
```

The original review checked references against Git history and experiment
records, checked section links and table widths, and parsed the Go examples.
See the [model assumptions](../../proofs/README.md) for the scope of the
subsequent formal checks and the [acceptance criteria](EVIDENCE.md#reviews)
for scenarios to test on the implementation.
