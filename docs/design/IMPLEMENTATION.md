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
- [ ] §3.1. [Command queues](../../tests/command_turns_test.go) bound
  contention per target. [Prepared requests](../../resend.go) preserve
  targets across deployments and distinguish a rejected command from an
  unrecorded conflict. [Resend tests](../../tests/resend_test.go) cover
  decisions on two streams and [Connect tests](../../tests/command_service_test.go)
  cover authorization and a change of destination. [Erasure](../../celltest/token.go)
  permits reconciliation while the matching outcome remains. Durable proof
  beyond its retention and recovery of interrupted sends still need §6.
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
- [ ] §§3.2, 4.2. [Tracked Views](../../tracked.go) now claim positions
  in the same transaction as the projection. [Applied](../../applied.go)
  reads evidence for each target. [Cell scenarios](../../tests/tracked_test.go)
  and [database tests](../../receipts/postgres/views_test.go) exercise
  rollback, redelivery and snapshot reads. [Restore and expiry tests](../../tests/tracked_restore_test.go)
  cover a query that is waiting when its evidence becomes invalid. The
  generation also records the [conversion version](../../tests/tracked_test.go).
- [ ] §§3.2–3.3. [Emission checks](../../internal/emission/check.go) cover
  new decisions, including rejections, and [changes](../../emission_change.go)
  can rebuild claims. [Cell tests](../../celltest/emission.go) and
  [packet tests](../../store/foundationdb/emission_test.go) exercise stale
  writers, audit halts and mixed packets. [Handovers](../../internal/emission/handover.go)
  move required processing to new owners, and leave its events closed when the
  new registration drops it ([rollback](../../celltest/handover.go)).
  Dependencies in the contract still need §7.2.

## 2. Delivery, deployment and external effects

- [x] §5.1. Register [fixed groups](../../group.go) and reject mismatched
  workers. Cover concurrent ownership, lost contracts and late starts in
  [Cell tests](../../celltest/groups.go).
- [ ] §4.1. [Relays](../../cell_reaction.go) with parking disabled wait for
  [each acceptance](../../tests/relay_test.go) before the next send on the
  shard. [Parking tests](../../tests/parked_test.go) exercise isolation and
  the full lane. Still bound attempts per destination and verify recovery
  during a total outage.
- [ ] §§4.3, 5.1. The [application store](../../receipts/postgres/views.go)
  can record an omission. [Concurrent transactions](../../receipts/postgres/views_test.go)
  show that a late update cannot undo it. Operator skips still need Cell
  reservations, checks on dependent work, a record outside the backup and
  reconciliation of subscriber progress. Verify copied starts and mixed obligations.
- [ ] §§5.2–5.4. [Replace and split](../../internal/emission/handover.go)
  groups on all three Cells, as stages of an [emission
  change](../../emission_change.go). [Cell tests](../../celltest/handover.go)
  stop at every stage and cover late workers and calls, parked streams across
  pages, unresolved effects, rollback with closed events and a restore in
  between. [Steps and timers](../../celltest/work.go) of a delivered event
  check its grant, also on another shard. [Application
  tests](../../tests/handover_test.go) run both releases side by side. The
  [model](../../proofs/protocol/Handover.qnt) has a counterexample for each
  check. Still move dependency waits, which need §7.2, refuse a split of a
  shared timer, which needs its owner from §6.3, and carry steps of Actions
  over, which have no API yet. A split cannot be joined again. A View gets
  another [generation](../../tracked.go) only through §7.3.
- [ ] §§6.1–6.2. [Tracked Action sends](../../effect.go) record a prepared
  command and [fence attempts](../../internal/cellstate/effect.go) with the
  delivery grant. [Cell tests](../../celltest/effect.go) race senders and
  [application tests](../../tests/effect_test.go) lose both kinds of reply.
  Still cover the unacknowledged range for sends without a prior write,
  administrative reconciliation, destination erasure and recovery of lost
  evidence from outside the backup.
- [ ] §6.3. Enforce one timer owner. Race direct reservations, firing,
  cancellation and replacement. Reconcile their identities after restore.

## 3. Publication, erasure and recovery

- [ ] §§7.1–7.3. Check dependencies with one execution slot, verify a
  common cut, publish and roll back generations, and recover a lost View.
- [ ] §7.4. Coordinate erasure with dependencies and publication. Include
  other orders, a participant joining during erasure and interrupted work.
- [ ] §8.1. Reconcile surviving evidence before reopening. Restore both
  stores after a skip, pending deletion, lost branch, cancellation or
  give-up. Check old grants, reservations and unfinished administration.
- [ ] §§8.2, 9.1. Expose outstanding work, stops and recovery procedures.
  Bound history reads and account for retained evidence and contention.

## 4. Measurement and acceptance

- [ ] [Measurement §4.1](EVIDENCE.md#measurement). Reconcile each attempt,
  decision, log event and external receipt. Check every shard and unresolved
  park through the final cut. Test repeated writes to the same cart.
- [ ] [Measurement §4.2](EVIDENCE.md#42-what-to-change-one-at-a-time).
  Compare control reads, delivery strategies, hot targets, unique claims,
  outage recovery and capacity changes independently. Record limits,
  unresolved work and the decision for each experiment.
- [ ] [Verification §5](EVIDENCE.md#5-order-of-verification-during-implementation).
  Run the integrated checks, including direct and HTTP behavior on all
  three Cells. Review the integrated changes and repeat the failing
  scenarios after fixes. Keep experimental behavior off by default.
