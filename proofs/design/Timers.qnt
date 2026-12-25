// One name in either of two disjoint namespaces.
// Direct clients use reservation IDs A=1 and B=2. Two reaction streams
// compete to own the name. Each has versions 1 (schedule A), 2 (cancel)
// and 3 (schedule B). A and B stand for distinct immutable requests with
// absolute deadlines. Every reservation can become due immediately.
//
// Assume atomic Cell transactions, stable operation IDs, authorization,
// and a local destination retaining decisions. Duplicate calls returning
// stored results, rejected requests, crashes and lost replies can stutter.
// We check changes to durable state, not API reply values or liveness.
// One rollback focuses on A, with one possible successor C=3 under a new
// epoch. Other outstanding work remains isolated during this recovery.
module Timers {
  type State = {
    fault: str, direct: bool, phase: str,
    active: int, due: int, generation: int,
    owner: int, last: int, highest: int,
    book: int -> str, queued: Set[int], accepted: Set[int],
    wrongOwner: bool, staleGeneration: bool, lateCleanup: bool, retired: Set[int]
  }
  var t: State

  // book records the fate of each ID independently of the name. During
  // restore it represents non-rollback history, not the backup's contents.
  // highest, wrongOwner, staleGeneration, lateCleanup and retired are monitors.
  action start(direct: bool, fault: str): bool = t' = {
    fault: fault, direct: direct, phase: "Live",
    active: 0, due: 0, generation: 0,
    owner: 0, last: 0, highest: 0,
    book: Map(1 -> "Unused", 2 -> "Unused", 3 -> "Unused"),
    queued: Set(), accepted: Set(), wrongOwner: false, staleGeneration: false,
    lateCleanup: false, retired: Set()
  }
  action init = any { start(true, ""), start(false, "") }
  // An old cancellation targets the current occupant by name alone.
  action initFaultName = start(true, "name")
  // Reuse an empty slot without checking the client's expected generation.
  action initFaultGeneration = start(true, "generation")
  // Forget the last change when a cancellation leaves the name empty.
  action initFaultVersion = start(false, "version")
  // Let a different logical stream advance this timer's version.
  action initFaultOwner = start(false, "owner")
  // Clear the name while finishing a previous, independent firing.
  action initFaultCleanup = start(false, "cleanup")
  // Use the backup as proof that A still exists, ignoring later cancellation.
  action initFaultRebook = start(true, "rebook")

  val live = t.phase == "Live"
  val running = live or t.phase == "Rebooked"

  // A canceled-before-registration ID cannot be registered. Replays of a
  // successful ScheduleAt also cannot cause a second state change.
  action schedule(id: int, expected: int): bool = all {
    live, t.direct, t.book.get(id) == "Unused", t.active == 0,
    expected == t.generation or t.fault == "generation",
    t' = { ...t, active: id, due: id, generation: t.generation + 1,
      book: t.book.set(id, "Active"), staleGeneration: expected != t.generation }
  }

  action cancel(id: int): bool = {
    val first = t.book.get(id) == "Unused"
    val remove = t.active == id or
      (t.fault == "name" and t.book.get(id) == "Canceled" and t.active != 0)
    all {
      live, t.direct, first or remove,
      t' = { ...t, active: if (remove) 0 else t.active, due: if (remove) 0 else t.due,
        generation: if (remove) t.generation + 1 else t.generation,
        book: t.book.set(id, if (remove) "Canceled" else "Blocked"),
        retired: t.retired.union(Set(id)) }
    }
  }

  // The first mutation binds the source even if it is a cancellation.
  // A newer change retires only an unclaimed reservation. The mutation
  // version doubles as the immutable change fingerprint in this model.
  action change(source: int, version: int): bool = {
    val foreign = t.owner != 0 and t.owner != source
    val id = if (version == 1) 1 else if (version == 2) 0 else 2
    val retired = if (t.active == 0) t.book
      else t.book.set(t.active, if (id == 0) "Canceled" else "Replaced")
    all {
      live, not(t.direct), not(foreign) or t.fault == "owner",
      version > t.last or (t.fault == "version" and t.last == 2 and version == 1),
      t' = { ...t, active: id, due: id, owner: source, last: version,
        highest: if (version > t.highest) version else t.highest,
        wrongOwner: foreign,
        retired: if (t.active == 0) t.retired else t.retired.union(Set(t.active)),
        book: if (id == 0) retired else retired.set(id, "Active") }
    }
  }

  // A worker may have observed either due entry. A unique reservation ID
  // identifies its generation. Recheck it and detach the firing atomically.
  action claim(id: int): bool = all {
    running, t.active == id, t.due == id,
    t' = { ...t, active: 0, due: 0,
      generation: if (t.direct) t.generation + 1 else t.generation,
      retired: t.retired.union(Set(id)),
      book: t.book.set(id, "Claimed"), queued: t.queued.union(Set(id)) }
  }

  // A later cancellation or replacement must not retract this request.
  // Deduplication at the receiver is assumed, using the reservation ID.
  action accept(id: int): bool = all {
    running, t.queued.contains(id),
    t' = t.with("accepted", t.accepted.union(Set(id)))
  }

  action cleanup(id: int): bool = all {
    running, t.queued.contains(id), t.accepted.contains(id),
    t' = { ...t, queued: t.queued.exclude(Set(id)),
      lateCleanup: t.lateCleanup or (id == 1 and t.active == 2),
      active: if (t.fault == "cleanup") 0 else t.active,
      due: if (t.fault == "cleanup") 0 else t.due }
  }

  // The backup shows active A. Old execution stays closed. Evidence may
  // never become available. Checking includes a complete history of later
  // changes and a destination fence against future acceptance of old IDs.
  action rollback = all {
    live, t.book.get(1) != "Unused", t.book.get(1) != "Blocked",
    t' = { ...t, phase: "Isolated", active: 1, due: 1, queued: Set() }
  }
  action checkEvidence = all {
    t.phase == "Isolated",
    t' = t.with("phase", "Checked")
  }
  action linkResult = all {
    t.phase == "Checked", t.accepted.contains(1),
    t' = { ...t, phase: "Linked", active: 0, due: 0 }
  }

  // C is the sole recovery mapping A -> C. A's original fate is preserved.
  // A claimed before a later cancel remains an independent obligation.
  // Defer rebooking if another booking needs separate reconciliation.
  val owed = t.book.get(1) == "Active" or t.book.get(1) == "Claimed"
  action rebook = all {
    t.phase == "Checked", not(t.accepted.contains(1)),
    t.book.get(2) == "Unused" or t.book.get(2) == "Blocked",
    owed or t.fault == "rebook",
    t' = { ...t, phase: "Rebooked", active: 3, due: 3,
      book: t.book.set(3, "Active") }
  }

  action step = any {
    { nondet id = Set(1, 2).oneOf()
      nondet expected = Set(0, 2).oneOf()
      schedule(id, expected) },
    cancel(1), cancel(2),
    { nondet source = Set(1, 2).oneOf()
      nondet version = Set(1, 2, 3).oneOf()
      change(source, version) },
    { nondet id = Set(1, 2, 3).oneOf()
      any { claim(id), accept(id), cleanup(id) } },
    rollback, checkEvidence, linkResult, rebook,
    t' = t
  }

  // Every durable booking retains its due entry. No cleanup or cancellation
  // for another ID can erase it. No queued or accepted unclaimed firing.
  val indexed = t.active == t.due and
    (live implies Set(1, 2).forall(id =>
      (t.book.get(id) == "Active") == (t.active == id)))
  val detached = Set(1, 2, 3).forall(id =>
    ((t.queued.contains(id) or t.accepted.contains(id)) implies t.book.get(id) == "Claimed") and
    ((running and (live or id == 3) and t.book.get(id) == "Claimed")
      implies (t.queued.contains(id) or t.accepted.contains(id))))
  // Only one reaction source advances the high-water mark. A stale
  // direct registration cannot win just because the slot became empty.
  val ordered = t.highest == t.last and not(t.wrongOwner) and not(t.staleGeneration)
  // Resolve accepted A under its old ID. Do not rebook a retired or
  // accepted obligation, and do not recover an old queue under a new ID.
  val restored = and {
    (t.phase == "Linked") implies t.accepted.contains(1),
    (t.phase == "Rebooked") implies and {
      owed, not(t.accepted.contains(1)), not(t.queued.contains(1)),
      (t.active == 3) == (t.book.get(3) == "Active")
    }
  }
  // A canceled, replaced or claimed ID never becomes eligible again.
  val notRevived = running implies not(t.retired.contains(t.active))
  val safety = indexed and detached and ordered and restored and notRevived

  // Reachable: A finishes after B has taken the name and B remains due.
  val noWitness = not(live and t.lateCleanup and t.accepted.contains(1) and
    not(t.queued.contains(1)) and t.active == 2)

  run cancelFirstTest = start(true, "").then(cancel(1)).then(schedule(2, 0))
    .expect(safety and t.book.get(1) == "Blocked" and t.active == 2)
  run nameTest = initFaultName.then(schedule(1, 0)).then(cancel(1))
    .then(schedule(2, 2)).then(cancel(1)).expect(not(indexed))
  run generationTest = initFaultGeneration.then(schedule(1, 0)).then(claim(1))
    .then(schedule(2, 0)).expect(not(ordered))
  run versionTest = initFaultVersion.then(change(1, 2)).then(change(1, 1))
    .expect(not(ordered) and t.active == 1)
  run ownerTest = initFaultOwner.then(change(1, 2)).then(change(2, 3))
    .expect(not(ordered))
  run cleanupTest = initFaultCleanup.then(change(1, 1)).then(claim(1))
    .then(change(1, 3)).then(accept(1)).then(cleanup(1)).expect(not(indexed))
  run lateCleanupTest = start(false, "").then(change(1, 1)).then(claim(1))
    .then(change(1, 2)).then(change(1, 3)).then(accept(1)).then(cleanup(1))
    .expect(safety and not(noWitness))
  run rebookTest = initFaultRebook.then(schedule(1, 0)).then(cancel(1))
    .then(rollback).then(checkEvidence).then(rebook).then(claim(3)).then(accept(3))
    .expect(not(restored))
  run recoverClaimTest = start(false, "").then(change(1, 1)).then(claim(1))
    .then(change(1, 2)).then(rollback).then(checkEvidence).then(rebook)
    .then(claim(3)).then(accept(3)).expect(safety and t.accepted == Set(3))
}
