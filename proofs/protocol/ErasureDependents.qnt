// The erasure of an order A from a View whose tables are of no use without a
// rebuild. An Action needs the public generation of that View for an event of
// another order B. The operation closes such events, fixes the ends of the log
// in a later transaction, waits for the Action and only then decides. The
// decision makes every generation void, and a rebuild makes another one public.
//
// A command on B can have read the contract before the closure and commit late.
// Storage lets it through only before the closure commits, unless the checks of
// a transaction are wrong.
//
// Another erasure, of an order C, can begin before the rebuild. The View has no
// public generation then, so nobody could handle the events that need one. The
// operation closes none and waits for none, except for those of C itself, which
// it would take away. The rebuild can be aborted and begin again.
module ErasureDependents {
  // The checker replaces this line to inject a fault.
  pure val fault = "normal"

  type State = {
    stage: str,
    closed: bool,
    // The end of the log, how far the operation has to wait, and where the events
    // are that need the public generation.
    log: int,
    drain: int,
    waiting: Set[int],
    // A command that has read an open contract and not committed yet.
    writer: bool,
    public: str,
    // The erasures that began, and the events of C.
    round: int,
    own: Set[int],
    // The events are still closed after the decision.
    owed: bool,
    // The former generation gets no events.
    held: bool,
    // What the invariants remember.
    stuck: bool,
    stale: bool,
    lost: bool,
    ended: bool
  }
  var s: State

  action init = s' = {
    stage: "none", closed: false, log: 0, drain: -1, waiting: Set(), writer: false, public: "old",
    round: 0, own: Set(), owed: false, held: false, stuck: false, stale: false, lost: false, ended: false
  }

  action prepare = all { not(s.writer), not(s.closed), s.log < 3, s' = { ...s, writer: true } }

  // The closure waits for the writers that have locked the contract. So the
  // writer is over when the closure commits.
  action write = {
    nondet own = Set(true, false).oneOf()
    all {
      s.writer,
      not(s.closed) or fault == "writer",
      own implies s.round < 2,
      s' = { ...s, writer: false, log: s.log + 1, waiting: s.waiting.union(Set(s.log + 1)),
        own: if (own) s.own.union(Set(s.log + 1)) else s.own }
    }
  }

  action refused = all { s.writer, s.closed, s' = { ...s, writer: false } }

  // Without a public generation there is nothing to wait for. One operation at a
  // time closes events.
  val useless = s.public == "none" and fault != "again"

  action close = all {
    s.stage == "none" or s.stage == "decided" and s.round < 2,
    not(s.ended),
    useless or not(s.owed),
    s' = { ...s, stage: "closed", round: s.round + 1, closed: if (useless) s.closed else fault != "unclosed",
      drain: if (fault == "cut") 0 else -1 }
  }

  action ends = all {
    s.stage == "closed",
    not(useless),
    s.drain < 0,
    s' = { ...s, drain: s.log }
  }

  // The Action finishes an event with the evidence of the public generation.
  action handle = {
    nondet e = oneOf(s.waiting)
    all {
      s.public != "none",
      s' = { ...s, waiting: s.waiting.exclude(Set(e)), stale: s.stale or s.stage == "decided" and s.public == "old" }
    }
  }

  // The decision takes the events of its own stream away, so it always waits for
  // whoever has not handled them.
  val mine = if (s.round == 2) s.waiting.intersect(s.own) else Set()

  action decide = all {
    s.stage == "closed",
    useless or s.drain >= 0,
    useless or s.waiting.forall(e => e > s.drain) or fault == "other",
    mine == Set() or fault == "own",
    s' = { ...s, stage: "decided", public: if (fault == "void") "old" else "none", held: true,
      owed: s.closed, stuck: s.stuck or s.public != "none" and s.waiting != Set(), lost: s.lost or mine != Set() }
  }

  // The events open again in a transaction of their own.
  action open = all { s.owed, s' = { ...s, closed: false, owed: false } }

  action rebuild = all { s.stage == "decided", not(s.owed), s' = { ...s, stage: "rebuilding" } }

  action publish = all { s.stage == "rebuilding", s' = { ...s, public: "new", stage: "rebuilt" } }

  // The former generation stays useless.
  action giveUp = all { s.stage == "rebuilding", s' = { ...s, stage: "decided", held: fault != "reopen" } }

  action abort = all {
    s.stage == "closed",
    s' = { ...s, stage: if (s.public == "none") "decided" else "none", closed: useless and s.closed, drain: -1, ended: true }
  }

  action step = any { prepare, write, refused, close, ends, handle, decide, open, rebuild, publish, giveUp, abort, s' = s }

  // Every event from before the decision that made the View useless was handled
  // with the evidence of that time. A rebuild can have another answer for it.
  val drained = not(s.stuck)
  // Nobody relies on a generation that the erasure has made void.
  val void = not(s.stale)
  // No operation closes events and waits for work that only a rebuild after its
  // end lets go on.
  val able = not(s.stage == "closed" and s.closed and not(s.owed) and s.public == "none")
  // No event was taken away from an Action that had not handled it.
  val kept = not(s.lost)
  // A useless generation gets no events.
  val quiet = s.public == "none" implies s.held
  val safety = drained and void and able and kept and quiet
}
