// One name of direct reservations on one shard. Reservations A=1 and B=2 use
// it one after the other. Two processes race for each attempt, stop at any time
// and go on with what they read before. The lease only makes a second attempt
// rare, so the model lets every attempt start at once.
//
// Assume that the Cell keeps the decision of a firing under its operation ID.
// design/Timers covers the timers of events, their versions and a restore.
module Timers {
  pure val fault = "normal"

  type State = {
    active: int, book: int -> str, firing: int -> int, version: int -> int,
    seen: int -> { op: int, version: int, claimed: bool },
    recorded: Set[int], runs: int -> int, told: Set[int], revived: bool
  }
  var s: State

  // book is what the Cell says about a reservation. firing is the version of
  // the waiting request, or 0, and version is the last one that it had.
  // runs, told and revived are monitors: how often the command took effect,
  // which cancellations the Cell confirmed, and a firing that came back.
  action init = s' = {
    active: 0, book: Map(1 -> "unused", 2 -> "unused"),
    firing: Map(1 -> 0, 2 -> 0), version: Map(1 -> 0, 2 -> 0),
    seen: Set(1, 2).mapBy(_ => { op: 0, version: 0, claimed: false }),
    recorded: Set(), runs: Map(1 -> 0, 2 -> 0), told: Set(), revived: false
  }

  action schedule(op: int): bool = all {
    s.active == 0,
    s.book.get(op) == "unused" or (fault == "reuse" and s.book.get(op) == "canceled"),
    s' = { ...s, active: op, book: s.book.set(op, "scheduled") }
  }

  // A cancellation reports a committed firing instead of stopping it. Before
  // the schedule it blocks the ID.
  action cancel(op: int): bool = all {
    s.book.get(op).in(Set("unused", "scheduled")) or (fault == "late" and s.book.get(op) == "firing"),
    s' = { ...s, active: if (s.active == op) 0 else s.active,
      book: s.book.set(op, "canceled"), told: s.told.union(Set(op)) }
  }

  // A process reads the due index. The entry can change before the claim.
  action look(p: int, op: int): bool = all {
    s.active == op or s.firing.get(op) > 0,
    s' = { ...s, seen: s.seen.set(p, { op: op, version: s.firing.get(op), claimed: false }) }
  }

  action claim(p: int): bool = {
    val at = s.seen.get(p)
    val first = at.version == 0
    all {
      at.op > 0, not(at.claimed), s.version.get(at.op) < 3,
      or {
        first and s.active == at.op,
        not(first) and s.firing.get(at.op) == at.version,
        fault == "claim"
      },
      val later = s.version.get(at.op) + 1
      s' = { ...s, active: if (s.active == at.op) 0 else s.active,
        book: s.book.set(at.op, "firing"), firing: s.firing.set(at.op, later), version: s.version.set(at.op, later),
        seen: s.seen.set(p, { op: at.op, version: later, claimed: true }) }
    }
  }

  // The command runs in its own transaction. An attempt that lost its lease can
  // still get here, also after another one ended the firing.
  action execute(p: int): bool = {
    val op = s.seen.get(p).op
    all {
      s.seen.get(p).claimed, not(s.recorded.contains(op)), s.runs.get(op) < 2,
      s' = { ...s, recorded: s.recorded.union(Set(op)), runs: s.runs.setBy(op, n => n + 1) }
    }
  }

  // Only the attempt with the current version ends the firing, once the
  // decision is recorded, or puts it off.
  action settle(p: int, done: bool): bool = {
    val at = s.seen.get(p)
    val later = s.version.get(at.op) + 1
    all {
      at.claimed, later <= 3 or done,
      s.firing.get(at.op) == at.version or fault == "stale",
      done implies (s.recorded.contains(at.op) or fault == "blind"),
      s' = { ...s, active: if (done and fault == "clear") 0 else s.active,
        book: if (done) s.book.set(at.op, "fired") else s.book,
        firing: s.firing.set(at.op, if (done) 0 else later),
        version: if (done) s.version else s.version.set(at.op, later),
        revived: s.revived or (not(done) and s.firing.get(at.op) == 0),
        seen: s.seen.set(p, { op: 0, version: 0, claimed: false }) }
    }
  }

  action giveUp(op: int): bool = all {
    s.firing.get(op) > 0,
    s' = { ...s, book: s.book.set(op, "given up"), firing: s.firing.set(op, 0) }
  }

  // The retention of outcomes would end while an attempt can still run.
  action forget = all { fault == "forget", s' = { ...s, recorded: Set() } }

  action step = any {
    { nondet op = Set(1, 2).oneOf()
      any { schedule(op), cancel(op), giveUp(op) } },
    { nondet p = Set(1, 2).oneOf()
      nondet op = Set(1, 2).oneOf()
      nondet done = Set(true, false).oneOf()
      any { look(p, op), claim(p), execute(p), settle(p, done) } },
    forget, s' = s
  }

  val ops = Set(1, 2)
  // However many attempts there are, the command takes effect once.
  val once = ops.forall(op => s.runs.get(op) <= 1)
  // A confirmed cancellation means that the command never runs.
  val canceled = s.told.forall(op => s.runs.get(op) == 0 and s.book.get(op) == "canceled")
  // A firing ends with a decision, unless an operator gives up on it.
  val ended = ops.forall(op => s.book.get(op) == "fired" implies s.recorded.contains(op))
  // Neither the end of a firing nor a cancellation touches the successor.
  val holds = ops.forall(op => (s.book.get(op) == "scheduled") == (s.active == op))
  // The record of a firing and its request come and go together.
  val apart = not(s.revived) and ops.forall(op => (s.book.get(op) == "firing") == (s.firing.get(op) > 0))
  val safety = once and canceled and ended and holds and apart
}
