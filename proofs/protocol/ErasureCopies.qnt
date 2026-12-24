// An operator can give a restored Cell an old copy of the ledger of its
// erasures. The Cell keeps the names of some that have ended. A copy that has
// these has every other one too.
//
// The ledger only grows, and a copy is what it was at one time. An erasure is
// prepared there after it began in the Cell, and decided there before it ends
// in the Cell. Several can run beside each other.
module ErasureCopies {
  // The checker replaces this line to inject a fault.
  pure val fault = "normal"

  pure val operations = Set(1, 2, 3)

  type State = {
    stage: int -> str,
    ledger: Set[int],
    copy: Set[int],
    // What the Cell keeps: the names, and for each erasure those that it has
    // seen when it began.
    names: Set[int],
    after: int -> Set[int]
  }
  var s: State

  action init = s' = {
    stage: operations.mapBy(_ => "none"), ledger: Set(), copy: Set(), names: Set(), after: operations.mapBy(_ => Set())
  }

  action begin(o) = all {
    s.stage.get(o) == "none",
    s' = { ...s, stage: s.stage.set(o, "running"), after: s.after.set(o, s.names) }
  }

  action record(o) = all {
    s.stage.get(o) == "running",
    s' = { ...s, stage: s.stage.set(o, "recorded"), ledger: s.ledger.union(Set(o)) }
  }

  // An erasure that began after another one had ended is later in the ledger, so
  // its name stands for both.
  action finish(o) = all {
    s.stage.get(o) == "recorded",
    val known = if (fault == "last") s.names else if (fault == "none") operations else s.after.get(o)
    s' = {
      ...s, stage: s.stage.set(o, "ended"),
      names: s.names.exclude(known).union(if (fault == "none") Set() else Set(o))
    }
  }

  action take = s' = { ...s, copy: s.ledger }

  action step = {
    nondet o = oneOf(operations)
    any { begin(o), record(o), finish(o), take, s' = s }
  }

  val accepted = s.names.subseteq(s.copy)
  // A copy that the Cell accepts has every erasure that it has finished.
  val whole = accepted implies operations.forall(o => s.stage.get(o) == "ended" implies s.copy.contains(o))
  // The ledger itself always passes.
  val fits = s.names.subseteq(s.ledger)
  val safety = whole and fits
}
