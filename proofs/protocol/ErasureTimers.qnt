// An erasure and the scheduled commands of its stream. Each of them is indexed
// under the stream from the reservation to its decision, and the erasure reads
// that index in the transaction that decides.
//
// A caller reserves "direct", and the reaction to an event of the stream itself
// reserves "own". The transaction of a reservation reads the mark of the stream
// first and commits later. The Cell can go back to an earlier backup once, and
// a ledger outside knows of the decision.
module ErasureTimers {
  // The checker replaces this line to inject a fault.
  pure val fault = "normal"

  pure val timers = Set("direct", "own")

  type Cell = {
    mark: str,
    // Each command is "none", "waiting", "firing" once the right to fire is
    // committed, "tried" while nobody knows what an attempt did, or "ended".
    state: str -> str,
    index: Set[str],
    // The subscriber is done with the event that reserves "own".
    handled: bool
  }

  type State = {
    now: Cell,
    backup: Cell,
    // The mark that an open transaction has read, or "".
    seen: str -> str,
    ledger: bool,
    online: bool,
    restored: bool,
    // A command ran, or was reserved, after the decision.
    late: bool
  }
  var s: State

  pure val fresh = { mark: "open", state: timers.mapBy(_ => "none"), index: Set(), handled: false }

  action init = s' = {
    now: fresh, backup: fresh, seen: timers.mapBy(_ => ""), ledger: false, online: true, restored: false, late: false
  }

  pure def moved(c: Cell, t: str, after: str): Cell = {
    ...c, state: c.state.set(t, after), index: if (after == "ended") c.index.exclude(Set(t)) else c.index
  }

  action look(t) = all {
    s.online, s.seen.get(t) == "", s.now.state.get(t) == "none",
    t == "own" implies not(s.now.handled),
    s' = { ...s, seen: s.seen.set(t, s.now.mark) }
  }

  // A closed stream takes no reservation, except from its own event, for which
  // the decision waits. A change of the mark makes the transaction start over.
  action book(t) = all {
    s.online, s.seen.get(t) != "",
    val valid = s.seen.get(t) == s.now.mark or fault == "unguarded"
    val takes = s.seen.get(t) == "open" or t == "own" and s.seen.get(t) == "closed"
    if (valid and takes) s' = {
      ...s, seen: s.seen.set(t, ""), late: s.late or s.now.mark == "erased",
      now: {
        ...s.now, state: s.now.state.set(t, "waiting"), index: s.now.index.union(Set(t)),
        handled: s.now.handled or t == "own"
      }
    } else s' = { ...s, seen: s.seen.set(t, "") }
  }

  action pass = all { s.online, s' = { ...s, now: { ...s.now, handled: true } } }

  action claim(t) = all {
    s.online, not(s.restored), s.now.state.get(t) == "waiting",
    val fired = moved(s.now, t, "firing")
    s' = { ...s, now: if (fault == "moved") { ...fired, index: fired.index.exclude(Set(t)) } else fired }
  }

  action attempt(t) = all {
    s.online, not(s.restored), s.now.state.get(t) == "firing",
    s' = { ...s, now: moved(s.now, t, "tried"), late: s.late or s.now.mark == "erased" }
  }

  // A closed stream refuses the command, which is then tried again.
  action settle(t) = all {
    s.online, not(s.restored), s.now.state.get(t) == "tried",
    s' = { ...s, now: moved(s.now, t, if (s.now.mark == "closed") "firing" else "ended") }
  }

  // An operator cancels a command, or gives up on its firing.
  action stop(t) = all {
    s.online, s.now.state.get(t).in(Set("waiting", "firing", "tried")),
    s' = { ...s, now: moved(s.now, t, "ended") }
  }

  action begin = all { s.online, s.now.mark == "open", s' = { ...s, now: { ...s.now, mark: "closed" } } }

  action abort = all { s.online, s.now.mark == "closed", s' = { ...s, now: { ...s.now, mark: "open" } } }

  action decide = all {
    s.online, s.now.mark == "closed", s.now.handled,
    s.now.index.forall(t => or {
      fault == "waiting" and s.now.state.get(t) == "waiting",
      fault == "firing" and s.now.state.get(t) == "firing",
      fault == "tried" and s.now.state.get(t) == "tried"
    }),
    s' = { ...s, now: { ...s.now, mark: "erased" }, ledger: true }
  }

  action save = s' = { ...s, backup: s.now }

  action restore = all {
    not(s.restored),
    s' = { ...s, now: s.backup, seen: timers.mapBy(_ => ""), online: false, restored: true }
  }

  // Each of these commands had ended when the erasure was decided.
  action resume = all {
    not(s.online),
    s' = {
      ...s, online: true,
      now: if (not(s.ledger) or s.now.mark == "erased") s.now else {
        ...s.now, mark: "erased",
        state: if (fault == "kept") s.now.state else timers.mapBy(t => if (s.now.index.contains(t)) "ended" else s.now.state.get(t)),
        index: Set()
      }
    }
  }

  action step = any {
    { nondet t = oneOf(timers) any { look(t), book(t), claim(t), attempt(t), settle(t), stop(t) } },
    pass, begin, abort, decide, save, restore, resume, s' = s
  }

  // Nothing of an erased stream waits, fires or has an unknown end.
  val settled = (s.online and s.now.mark == "erased") implies
    timers.forall(t => s.now.state.get(t).in(Set("none", "ended")))
  // Nothing begins after the decision.
  val quiet = not(s.late)
  // The index has exactly the commands that are not decided.
  val indexed = s.online implies
    timers.forall(t => s.now.index.contains(t) == s.now.state.get(t).in(Set("waiting", "firing", "tried")))
  val safety = settled and quiet and indexed
}
