# Implementation of the third edition

The [design](README.md) defines the target. The [specification](../SPEC.md)
describes what applications can rely on. This checklist starts at `9e6124ce`.
An open box can include existing behavior. The text identifies the missing
work. Close a box with links to the implementation and the tests that
demonstrate the corresponding [acceptance conditions](EVIDENCE.md#reviews).
The [Quint models](../../proofs/README.md) check separate assumptions.

## 1. Commands, identity and writes

- [x] §§1–2. Run generated commands, queries, an independent notification
  Action and a batch View in [one App](../../examples/cart/cart.go).
  The example logs the notification key. [Redelivery](../../tests/group_test.go)
  exercises key stability after a lost acknowledgement.
- [x] §3.1. [Command queues](../../tests/command_turns_test.go) bound
  contention per target. [Prepared requests](../../resend.go) preserve
  targets across deployments and distinguish a rejected command from an
  unrecorded conflict. [Resend tests](../../tests/resend_test.go) cover
  decisions on two streams and [Connect tests](../../tests/command_service_test.go)
  cover authorization and a change of destination. [Erasure](../../celltest/token.go)
  and the [decision proof](../../internal/cellatomic/proof.go) permit
  reconciliation after collection of ordinary outcomes. [Lost replies](../../tests/work_evidence_test.go)
  are reconciled under the original command ID, including after a restore.
- [x] §3.2. Sign the [command ranges](../../internal/commandtoken/token.go).
  Check all written streams, subscription boundaries and inherited parked
  work in [Passed](../../internal/cellstate/passed.go).
  [Cell tests](../../celltest/token.go) include tampering and deletion.
- [x] §3.2. Keep position keys opaque to the [shared code](../../internal/logposition/log.go).
  The [adapter contract tests](../../celltest/celltest.go) check that the
  Cell validates keys, including those on shards outside a subscription.
  [Tail tests](../../internal/celltail/tail_test.go) cover a missing or
  shortened log. [API checks](../../internal/checkapi/main.go) keep storage
  types out of application signatures, including the
  [owner of a unique claim](../../tests/unique_test.go).
- [x] §§3.2, 8.1. [Cell recovery](../../recovery/recovery.go) preserves the
  IDs of retained events and invalidates old connections, grants, tokens and
  cursors. [Restore tests](../../celltest/restore.go) cover two restores of
  one backup with distinct epochs. [Application tests](../../tests/restore_test.go)
  compare delivery, replay and subscription IDs. The [external epoch
  registry](../../recovery/epochs.go) blocks reuse of a name and reopening
  of an isolated backup. [Concurrent claims](../../recovery/epochs_test.go)
  check both operations.
- [x] §§3.2, 4.2. [Tracked Views](../../tracked.go) now claim positions
  in the same transaction as the projection. [Applied](../../applied.go)
  reads evidence for each target. [Cell scenarios](../../tests/tracked_test.go)
  and [database tests](../../receipts/postgres/views_test.go) exercise
  rollback, redelivery and snapshot reads. [Restore and expiry tests](../../tests/tracked_restore_test.go)
  cover a query that is waiting when its evidence becomes invalid. The
  generation also records the [conversion version](../../tests/tracked_test.go).
- [x] §§3.2–3.3. [Emission checks](../../internal/emission/check.go) cover
  new decisions, including rejections, and [changes](../../emission_change.go)
  can rebuild claims. [Cell tests](../../celltest/emission.go) and
  [packet tests](../../store/foundationdb/emission_test.go) exercise stale
  writers, audit halts and mixed packets. [Handovers](../../internal/emission/handover.go)
  move required processing to new owners, and leave its events closed when the
  new registration drops it ([rollback](../../celltest/handover.go)).
  [View waits](../../internal/emission/handover_waits.go) follow the processing
  ID through a [change of owner](../../celltest/handover_waits.go).

## 2. Delivery, deployment and external effects

- [x] §5.1. Register [fixed groups](../../group.go) and reject mismatched
  workers. Cover concurrent ownership, lost contracts and late starts in
  [Cell tests](../../celltest/groups.go).
- [x] §4.1. [Relays](../../cell_reaction.go) with parking disabled wait for
  [each acceptance](../../tests/relay_test.go) before the next send on the
  shard. [Parking tests](../../tests/parked_test.go) exercise isolation and
  the full lane. [Destination limits](../../destination.go) bound calls
  in each process. [Tests](../../destination_test.go) check the sliding
  window and gradual recovery. [Relay tests](../../tests/relay_test.go)
  cover an outage and a rejected batch across rate windows. The
  [Cell contract](../../celltest/park.go) covers grant release.
- [x] §§4.3, 5.1. The [application store](../../receipts/postgres/views.go)
  can record an omission. [Concurrent transactions](../../receipts/postgres/views_test.go)
  show that a late update cannot undo it. [Operator skips](../../omission.go) reserve the
  failure, revoke the grant and record the winner [outside the backup](../../recovery/skips.go)
  before releasing work. [Tests](../../tests/view_skip_test.go) cover lost
  replies, interrupted cancellation, pending dependencies and restarts. The [reservation](../../internal/emission/view.go) excludes
  generation changes and checks dependent Actions. [Registration](../../view_recovery.go)
  restores exclusions [after rollback](../../tests/view_recovery_test.go).
  [Copied starts](../../tests/start_test.go) keep the source's parked work
  and skips even when [only one lane needs a copy](../../celltest/lostcopy.go).
  [Optional handlers](../../tests/group_test.go)
  can decline their own work even when another handler is required.
  [Operator skips and automatic give-up](../../internal/cellstate/request.go)
  check every matching handler and [exclude pending sends](../../celltest/effect.go).
  [Action skip recovery](../../action_skip.go) preserves prohibitions by
  processing ID [across a rollback](../../tests/action_skip_test.go). Contracts
  [fix the identity of the skip ledger](../../celltest/views.go) for restarts,
  replacements, splits and generations. A backup from before the ledger was
  adopted cannot name it.
- [x] §§5.2–5.4. [Replace and split](../../internal/emission/handover.go)
  groups on all three Cells, as stages of an [emission
  change](../../emission_change.go). [Cell tests](../../celltest/handover.go)
  stop at every stage and cover late workers and calls, parked streams across
  pages, rollback with closed events and a restore in between. Steps, timers
  and effects stay with their processing ID.
  [Further tests](../../celltest/handover_rules.go) refuse a split of a shared
  timer, make the former owner finish pending skips and sends, and turn
  optional work into required work and back. [Application
  tests](../../tests/handover_test.go) run both releases side by side. The
  [model](../../proofs/protocol/Handover.qnt) has a counterexample for each
  check. [Waits for a View](../../internal/emission/handover_waits.go) move
  with their handler ([tests](../../celltest/handover_waits.go),
  [model](../../proofs/protocol/Dependencies.qnt)). A split cannot be joined
  again.
- [x] §§6.1–6.2. [Tracked Action sends](../../effect.go) record a prepared
  command and [fence attempts](../../internal/cellstate/effect.go) with the
  delivery grant. The [pending index](../../internal/cellstate/pending.go)
  protects the source event from Ack and deletion until resolution.
  [Cell tests](../../celltest/effect.go) race senders and
  [application tests](../../tests/effect_test.go) lose both kinds of reply.
  [Action steps](../../action_step.go) preserve a typed choice under the
  processing ID. [Recovery tests](../../step_recovery_test.go) cover lost Ack.
  [Fixed sends](../../fixed_send.go) write nothing before a send. Each lane
  keeps the end of its grants, and [settlements](../../internal/cellstate/fixed.go)
  protect delivered events from a skip and a deletion.
  [Cell tests](../../celltest/fixed.go) end grants in every way, and
  [application tests](../../tests/fixed_send_test.go) lose replies and
  reconcile a paused Action. A [handover](../../internal/emission/handover.go)
  keeps the end and the settlements, and ends a handler only after its former
  owner has passed what it was given
  ([tests](../../celltest/handover_fixed.go)).
  An operator can [reconcile a recorded send](../../internal/cellstate/reconcile.go)
  of a paused Action, also [after a restore](../../celltest/reconcile.go).
  [External evidence](../../recovery/restore_work.go) can restore the choice
  and result together or [confirm a lost reply](../../tests/work_evidence_test.go).
  [Recovery across a split](../../proofs/protocol/MovedWork.qnt) checks
  the contract of each owner against the same processing ID.
  After a restore, a [fixed send](../../internal/logposition/log.go) counts as
  delivered for every event that the log kept and is only looked up
  ([Cell test](../../celltest/fixed.go),
  [application test](../../tests/fixed_send_test.go)). An erasure of the source
  stream waits for their settlement, and no worker gets the events after its
  decision ([Cell tests](../../celltest/fixed.go),
  [races](../../store/foundationdb/delete_race_test.go)). At the destination, [an authorized lookup](../../tests/resend_test.go)
  can still confirm a decision after either stream was erased.
- [x] §6.3. [One transaction](../../internal/cellstate/timer.go) orders the
  changes of a timer by the versions of one stream and commits its firing.
  Actions own timers by [processing ID](../../group.go), and
  [reservations](../../timer.go) keep their identity after a restore.
  [Cell tests](../../celltest/timer.go) race firing, cancellation and
  replacement, and changes with a skip of their event, and [application tests](../../tests/timer_owner_test.go) lose
  replies and rebook after a restore.

## 3. Publication, erasure and recovery

- [x] §§7.1–7.3. [Actions wait](../../view_wait.go) for a View without holding a
  worker, a grant or a connection, which
  [one worker and one connection](../../tests/view_wait_test.go) show.
  [Switches](../../view_switch.go) find a common cut, compare, publish, go back
  and replace a lost generation. [Cell tests](../../celltest/views.go) cover the
  stages and [application tests](../../tests/view_switch_test.go) stop the
  operation after every step, race the comparison and restore the Cell.
  [Switches](../../proofs/protocol/Switches.qnt) and
  [Reservations](../../proofs/protocol/Reservations.qnt) model the order.
- [x] §7.4. An [erasure](../../erasure.go) fixes the Views that take part,
  excludes registrations and switches, and can be aborted until the
  [Cell decides](../../internal/emission/erasure.go).
  [Cell tests](../../celltest/erasures.go) cover other orders that need the View,
  a participant that joins and a busy stream. The decision also waits for the
  [scheduled commands](../../internal/cellstate/timed.go) of the stream, which
  [ErasureTimers](../../proofs/protocol/ErasureTimers.qnt) models and
  [Cell tests](../../celltest/erasure_timers.go) race with new reservations.
  [Application tests](../../tests/erasure_test.go) stop the operation after every
  step. [Erasures](../../proofs/protocol/Erasures.qnt) and
  [ErasureDependents](../../proofs/protocol/ErasureDependents.qnt) model the
  order.
- [x] §8.1. A [ledger outside the backup](../../recovery/timers.go) has every
  reservation, cancellation, firing and rebooking of a timer.
  [Resume](../../recovery/timer_review.go) refuses a ledger that is missing or
  contradicts the Cell. [Cell tests](../../celltest/timer_ledger.go) restore one
  backup again and again and lose writes and replies, and a
  [model](../../proofs/protocol/TimerLedger.qnt) interleaves the epochs.
  [Reconcile](../../internal/emission/reconcile.go) takes the erasures of another
  [ledger](../../recovery/erasures.go) into the Cell, and each View takes them in
  before it registers. No worker runs on a Cell that missed this.
  [ErasureLedger](../../proofs/protocol/ErasureLedger.qnt) models the order,
  [ErasureCopies](../../proofs/protocol/ErasureCopies.qnt) how an old copy of the
  ledger is found, and tests restore [the Cell](../../celltest/restore_erasures.go) and
  [either database or both](../../tests/viewtest/erasures.go).
  [RestoreWork](../../recovery/restore_work.go) restores a branch and the
  destination's [decision](../../tests/work_evidence_test.go) before reopening.
  [Verdicts](../../recovery/work_review.go) account for events and Actions that
  the backup does not have. A [model](../../proofs/protocol/WorkGaps.qnt) and
  [Cell tests](../../celltest/restore_work.go) cover them.
  Registration checks [operator skips and automatic give-ups](../../tests/action_skip_test.go)
  and [View omissions](../../tests/view_recovery_test.go) before delivery.
  The [Cell tests](../../celltest/restore.go) also exercise stale grants,
  subscriptions and interrupted administration. Recovery depends on the
  operator preserving evidence outside the backups and fencing old processes.
- [x] §§8.2, 9.1. [List pending sends](../../internal/cellstate/outstanding.go)
  by shard and key. The [status](../../internal/cellstate/standing.go) has the
  oldest unresolved event, full parking, waits for a View, unknown sends, passed
  operator skips, the [age and damage of the audit](../../store/foundationdb/operator.go)
  and the stage of [running operations](../../internal/emission/operations.go)
  with handovers. It also tells whether the
  [ledgers](../../internal/adminsvc/ledgers.go) that the Cell requires answer.
  The [history](../../internal/cellstate/request.go) pages by target, time and
  operation ID. It records emission changes, handovers, View switches and
  [erasures](../../tests/erasure_test.go) at each stage.
  The console shows these operations and their history. [Cell tests](../../celltest/outstanding.go)
  run on all three Cells, with [handovers](../../celltest/handover_status.go).
  [Destination limits](../../destination.go) slow attempts during outages and
  [restore concurrency in stages](../../destination_test.go). Fixed sends
  [probe with a lookup](../../proofs/protocol/SendProbe.qnt) after an outage.
  [Ledger checks](../../tests/ledger_status_test.go) compare the IDs of work,
  skip and timer ledgers. They do not scan the contents. The count of unknown
  sends covers tracked sends. [Fixed sends](../../tests/fixed_send_test.go)
  require a lookup to tell which decisions are still missing.
  Extensions by `App.Migrate` and retired Views are outside the operation history.

## 4. Measurement and acceptance

- [x] [Measurement §4.1](EVIDENCE.md#41-fix-the-load-generator-first). The
  [driver](../../tools/fleet/fdbload/drive.go) records attempts separately
  from decisions, checks the delivery cut on each shard and
  [compares events with business updates](../../tools/fleet/fdbload/audit.go).
  [Native tests](../../tools/fleet/fdbload/native_test.go) include a hot cart
  and a lost answer. A request without a decision stays unconfirmed.
- [ ] [Measurement §4.2](EVIDENCE.md#42-what-to-change-one-at-a-time).
  [Unique trials](../../tools/fleet/README.md#foundationdb-workload)
  count conflicts and [verify ownership](../../tools/fleet/fdbload/audit.go)
  after each run. [Native tests](../../tools/fleet/fdbload/native_test.go)
  check competing carts. Before adopting any optimization, compare control
  reads, delivery strategies, hot targets, unique claims,
  outage recovery and capacity changes independently. Record limits,
  unresolved work and the decision for each experiment.
- [x] [Verification §5](EVIDENCE.md#5-order-of-verification-during-implementation).
  The [Cell contracts](../../celltest/) exercise direct and HTTP calls on all
  three Cells. The [restore tests](../../tests/tracked_restore_test.go) stop an
  old update before it claims an event. The [erasure tests](../../celltest/erasures.go)
  distinguish targets that share a name when joined with a hyphen.
  The [Quint checks](../../proofs/README.md), [Cell matrix](../../scripts/test-cells),
  [offline Fleet tests](../../mise-tasks/test/fleet) and
  [dependency checks](../../scripts/check-database-deps) cover the integrated
  implementation. The decision to introduce parallelism within a grant
  depends on the comparisons in §4.2.
