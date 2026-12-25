// An operation changes the contract of an Action that waits for a View. It
// splits the waiting handler off, ends its work, or makes another handler wait
// too. Meanwhile an operator omits the update of a stored event, and the View
// moves to another generation. Both ask the Actions that the Cell knows as
// dependents.
//
// Handover has the late workers, pages and calls of an operation, and
// Reservations and Switches the steps of the other two.
module Dependencies {
  // The checker replaces this line to inject a fault.
  pure val fault = "normal"

  pure val plans = Set("split", "end", "add")

  type State = {
    // The operation, and what it does.
    stage: str,
    plan: str,
    count: int,
    // Which group has the waiting handler, or nobody.
    owner: str,
    // Whether the other handler waits. It stays in the former group.
    added: bool,
    // The names that the Cell keeps for the View.
    dependents: Set[str],
    // An event of the waiting handler, and whether the View has applied it.
    event: str,
    applied: bool,
    omission: str,
    // An event of the other handler. It is old if it was stored while that one
    // did not wait, because it can have run without the condition.
    other: str,
    old: bool,
    // A switch asks the dependents that it found.
    switching: bool,
    asked: Set[str],
    // What the invariants remember.
    evident: bool
  }
  var s: State

  action init = s' = {
    stage: "open", plan: "split", count: 0, owner: "former", added: false, dependents: Set("former"),
    event: "none", applied: false, omission: "none", other: "none", old: false,
    switching: false, asked: Set(), evident: true
  }

  val running = Set("closed", "frozen").contains(s.stage)
  // The Cell knows how far a group is, and not which handler left an event.
  def done(name: str): bool = s.owner != name or s.event != "stored"
  // An unfinished event for which a handler waits.
  val waits = s.owner != "nobody" and s.event == "stored"

  action store = all {
    s.event == "none",
    not(s.switching),
    s' = { ...s, event: "stored" }
  }
  action apply = all {
    s.event != "none", s.omission != "omitted", not(s.applied),
    s' = { ...s, applied: true }
  }
  action handle = all {
    s.event == "stored", s.applied, s.owner != "nobody", s.stage != "frozen",
    s' = { ...s, event: "done" }
  }

  // The other handler's events are closed before its condition begins.
  action storeOther = all {
    s.other != "stored",
    not(running and s.plan == "add") or fault == "open",
    s' = { ...s, other: "stored", old: not(s.added) }
  }
  action handleOther = all {
    s.other == "stored", s.stage != "frozen",
    s' = { ...s, other: "done" }
  }

  action begin(plan) = all {
    not(running), s.count < 2,
    s.owner == "former", not(s.added),
    not(s.switching) or fault == "beside",
    s' = { ...s, stage: "closed", plan: plan, count: s.count + 1,
      dependents: if (fault == "early" and plan != "add") Set() else s.dependents }
  }
  // The former owner finishes what the new condition does not cover.
  action freeze = all {
    s.stage == "closed",
    s.plan != "add" or s.other != "stored" or fault == "drain",
    s' = { ...s, stage: "frozen" }
  }
  // One transaction changes the contracts and the names.
  action activate = {
    val owner = if (s.plan == "split") "new" else if (s.plan == "end") "nobody" else s.owner
    val names = if (owner == "nobody") Set() else Set(owner)
    all {
      s.stage == "frozen",
      s' = { ...s, stage: "activated", owner: owner, added: s.plan == "add",
        dependents: if (fault == "names" and s.plan == "split" or fault == "keep" and s.plan == "end") s.dependents else names }
    }
  }
  action abort = all {
    running,
    s' = { ...s, stage: "aborted" }
  }

  action reserve = all {
    s.omission == "none", s.event != "none",
    not(s.switching),
    s.dependents.forall(n => done(n)),
    s' = { ...s, omission: "reserved" }
  }
  // The application's database decides between the update and the omission.
  action omit = all {
    s.omission == "reserved",
    s' = { ...s, omission: if (s.applied) "applied" else "omitted" }
  }

  action beginSwitch = all {
    not(s.switching), s.omission != "reserved",
    not(running) or fault == "during",
    s' = { ...s, switching: true, asked: s.dependents }
  }
  // The former generation loses its place, and its evidence can go.
  action publish = all {
    s.switching,
    s.asked.forall(n => done(n)),
    s' = { ...s, switching: false, asked: Set(), evident: s.evident and not(waits) }
  }

  action step = any {
    store, apply, handle, storeOther, handleOther,
    { nondet plan = plans.oneOf() begin(plan) },
    freeze, activate, abort,
    reserve, omit, beginSwitch, publish,
    s' = s
  }

  // Nobody waits for an update that never comes.
  val needed = not(s.omission == "omitted" and waits)
  // Nobody waits for the evidence of a generation that has lost its place.
  val served = s.evident
  // A new condition does not cover what can have run without it.
  val fresh = not(s.added and s.other == "stored" and s.old)
  // The Cell knows exactly the groups that wait.
  val exact = not(running) implies s.dependents == (if (s.owner == "nobody") Set() else Set(s.owner))
  val safety = needed and served and fresh and exact
}
