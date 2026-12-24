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
- [ ] §3.1. Bound contention per target. Reproduce both targets on retry
  even when the deployment changes. Expose matching committed decisions
  through Go and Connect, including rejections. Distinguish an unrecorded
  conflict from a recorded rejection with the same code.
- [x] §3.2. Sign the [command ranges](../../internal/commandtoken/token.go).
  Check all written streams, subscription boundaries and inherited parked
  work in [Passed](../../internal/cellstate/passed.go).
  [Cell tests](../../celltest/token.go) include tampering and deletion.
- [ ] §§3.2, 8.1. Preserve each event's original epoch, expire queries,
  invalidate old authority and distinguish two restores of the same backup.
- [ ] §§3.2, 4.2. [Tracked Views](../../tracked.go) now claim positions
  in the same transaction as the projection. [Applied](../../applied.go)
  reads evidence for each target. [Cell scenarios](../../tests/tracked_test.go)
  and [database tests](../../receipts/postgres/views_test.go) exercise
  rollback, redelivery and snapshot reads. Still verify changes to the
  conversion version, query expiry and restores with the integrated Cell.
  Reading an omission does not yet let an operator record one.
- [ ] §§3.2–3.3. Check emission rights and conversion rules for single,
  grouped, rejected and two-target decisions. Rebuild changed claims.
  Test an old read hint, replay-only and mixed packets, splits and an
  audit stop racing writes.

## 2. Delivery, deployment and external effects

- [x] §5.1. Register [fixed groups](../../group.go) and reject mismatched
  workers. Cover concurrent ownership, lost contracts and late starts in
  [Cell tests](../../celltest/groups.go).
- [ ] §4.1. Bound attempts per destination. Verify strict shard order,
  stream isolation and recovery at, below and above the parking limit.
- [ ] §§4.3, 5.1. Keep late work from undoing a skip. Verify copied
  starts, mixed obligations, reservations and recorded prohibitions.
- [ ] §§5.2–5.4. Replace and split owners with a durable boundary. Test
  paused transfers, delayed releases, outstanding grants, parked work,
  rollback with old writers and changes in dependencies.
- [ ] §§6.1–6.2. Reconcile ambiguous deliveries including delayed first
  sends, duplicate-only replies, divergent requests, altered responses,
  erasure at a destination and loss of the latest attempts.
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
