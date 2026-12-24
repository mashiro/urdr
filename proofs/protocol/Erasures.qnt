// The erasure of one stream from a Cell and from the tables of a tracked View.
// The operation closes the stream, waits until every reader is done, decides in
// the Cell, erases in the application's database and then sweeps the Cell.
//
// The requests of the operator arrive late, again and in another order. A
// command, a new generation and a worker with an old grant run beside them.
// Generation "v1" is there from the start, and "v2" can start at any time.
module Erasures {
  // The checker replaces this line to inject a fault.
  pure val fault = "normal"

  pure val generations = Set("v1", "v2")
  pure val events = 1.to(2)

  type State = {
    // The Cell: the stage of the operation, how many events the stream has or
    // had, and how many of them each generation has acknowledged.
    stage: str,
    written: int,
    read: str -> int,
    started: Set[str],
    // Who takes part, fixed by the first request.
    participants: Set[str],
    // An abort was sent. Requests stay under way for good.
    quit: bool,
    // The application's database: the events that the tables hold and the
    // evidence, which says "applied" or "erased".
    rows: str -> Set[int],
    evidence: str -> (int -> str),
    wiped: bool,
    // A worker that lost its grant still has these events.
    late: str -> Set[int],
    // What the invariants remember.
    ends: Set[str],
    lost: bool
  }
  var s: State

  action init = s' = {
    stage: "none", written: 0, read: generations.mapBy(_ => 0), started: Set("v1"), participants: Set(), quit: false,
    rows: generations.mapBy(_ => Set()), evidence: generations.mapBy(_ => events.mapBy(_ => "none")), wiped: false,
    late: generations.mapBy(_ => Set()), ends: Set(), lost: false
  }

  val closed = s.stage == "preparing" or s.stage == "aborting"
  val decided = s.stage == "decided" or s.stage == "erased"

  // The decision checks every reader at once, so only what it ruled out has to
  // stay out. The closure before it lets the readers catch up at all.
  action command = all {
    s.written < 2,
    not(closed),
    not(decided) or fault == "open",
    s' = { ...s, written: s.written + 1 }
  }

  // A generation that starts from the first event would get those of the stream.
  action start = all {
    not(s.started.contains("v2")),
    not(closed) and s.stage != "decided" or fault == "join",
    s' = { ...s, started: s.started.union(Set("v2")), read: s.read.set("v2", if (s.stage == "erased") s.written else 0) }
  }

  // Claim commits the update with its evidence, or finds the evidence there.
  pure def claim(state: State, g: str, e: int): State =
    if (state.evidence.get(g).get(e) != "none") state else {
      ...state,
      rows: state.rows.set(g, state.rows.get(g).union(Set(e))),
      evidence: state.evidence.set(g, state.evidence.get(g).set(e, "applied"))
    }

  // The worker acknowledges after the commit. Another one can have pulled the
  // same event before, with a grant that ended.
  action work = {
    nondet g = oneOf(generations)
    all {
      s.started.contains(g),
      s.stage != "erased",
      s.read.get(g) < s.written,
      val e = s.read.get(g) + 1
      any {
        s' = { ...claim(s, g, e), read: s.read.set(g, e) },
        s' = { ...s, late: s.late.set(g, s.late.get(g).union(Set(e))) }
      }
    }
  }

  action lateWork = {
    nondet g = oneOf(generations)
    nondet e = oneOf(events)
    all { s.late.get(g).contains(e), s' = claim(s, g, e) }
  }

  action begin = all {
    s.stage == "none" or s.stage == "aborted" and fault == "again",
    s' = { ...s, stage: "preparing", participants: s.started }
  }

  action decide = all {
    s.stage == "preparing",
    s.participants.forall(g => s.read.get(g) == s.written) or fault == "undrained",
    s' = { ...s, stage: "decided", ends: s.ends.union(Set("decided")),
           lost: s.lost or s.started.exists(g => s.read.get(g) < s.written) }
  }

  // The application erases what every generation has, and leaves a mark on the
  // evidence of all events.
  action wipe = all {
    decided or s.stage == "preparing" and fault == "early",
    val gone = if (fault == "old") Set("v1") else s.participants
    s' = {
      ...s, wiped: true,
      rows: generations.mapBy(g => if (gone.contains(g)) Set() else s.rows.get(g)),
      evidence: generations.mapBy(g => if (not(gone.contains(g))) s.evidence.get(g)
        else events.mapBy(e => if (e > s.written) s.evidence.get(g).get(e) else if (fault == "evidence") "none" else "erased"))
    }
  }

  action sweep = all {
    s.stage == "decided",
    s.wiped or fault == "finish",
    s' = { ...s, stage: "erased" }
  }

  // The request to abort can arrive at any time after it was sent.
  action quit = s' = { ...s, quit: true }

  action abort = all {
    s.quit,
    s.stage == "preparing" or s.stage == "decided" and fault == "late",
    s' = { ...s, stage: "aborting" }
  }

  action release = all {
    s.stage == "aborting",
    s' = { ...s, stage: "aborted", ends: s.ends.union(Set("aborted")) }
  }

  action step = any {
    command, start, work, lateWork, begin, decide, wipe, sweep, quit, abort, release, s' = s
  }

  // No table has a row of the stream once the operation has ended, and none
  // comes back.
  val erased = s.stage == "erased" implies s.started.forall(g => s.rows.get(g) == Set())
  // The decision left no reader behind, and nobody writes after it.
  val drained = not(s.lost) and (decided implies s.started.forall(g => s.read.get(g) == s.written))
  // The operation ends one way, and only the decision erases anything.
  val once = and {
    s.ends.size() < 2,
    s.wiped implies decided
  }
  val safety = erased and drained and once
}
