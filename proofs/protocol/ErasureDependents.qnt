// The erasure of an order A from a View whose tables are of no use without a
// rebuild. An Action needs the public generation of that View for an event of
// another order B. The operation closes such events, fixes the ends of the log
// in a later transaction, waits for the Action and only then decides. The
// decision makes every generation void, and a rebuild makes another one public.
//
// A command on B can have read the contract before the closure and commit late.
// Storage lets it through only before the closure commits, unless the checks of
// a transaction are wrong.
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
    // What the invariants remember.
    stuck: bool,
    stale: bool,
    ended: bool
  }
  var s: State

  action init = s' = {
    stage: "none", closed: false, log: 0, drain: -1, waiting: Set(), writer: false, public: "old", stuck: false, stale: false, ended: false
  }

  action prepare = all { not(s.writer), not(s.closed), s.log < 3, s' = { ...s, writer: true } }

  // The closure waits for the writers that have locked the contract. So the
  // writer is over when the closure commits.
  action write = all {
    s.writer,
    not(s.closed) or fault == "writer",
    s' = { ...s, writer: false, log: s.log + 1, waiting: s.waiting.union(Set(s.log + 1)) }
  }

  action refused = all { s.writer, s.closed, s' = { ...s, writer: false } }

  action close = all {
    s.stage == "none",
    not(s.ended),
    s' = { ...s, stage: "closed", closed: fault != "unclosed", drain: if (fault == "cut") 0 else -1 }
  }

  action ends = all {
    s.stage == "closed",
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

  action decide = all {
    s.stage == "closed",
    s.drain >= 0,
    s.waiting.forall(e => e > s.drain) or fault == "other",
    s' = { ...s, stage: "decided", public: if (fault == "void") "old" else "none", stuck: s.stuck or s.waiting != Set() }
  }

  // The events open again in a transaction of their own.
  action open = all { s.stage == "decided" or s.stage == "rebuilt", s' = { ...s, closed: false } }

  action rebuild = all { s.stage == "decided", s' = { ...s, public: "new", stage: "rebuilt" } }

  action abort = all { s.stage == "closed", s' = { ...s, stage: "none", closed: false, drain: -1, ended: true } }

  action step = any { prepare, write, refused, close, ends, handle, decide, open, rebuild, abort, s' = s }

  // Every event from before the decision was handled with the evidence of that
  // time. A rebuild can have another answer for it.
  val drained = not(s.stuck)
  // Nobody relies on a generation that the erasure has made void.
  val void = not(s.stale)
  val safety = drained and void
}
