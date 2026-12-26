// The erasure of one stream from a Cell and from the tables of a tracked View.
// The operation closes the stream, waits until every reader is done, decides in
// the Cell, erases in the application's database and then sweeps the Cell.
//
// The requests of the operator arrive late, again and in another order. A
// command, a new generation and a worker with an old grant run beside them.
// Generation "v1" is there from the start, and "v2" can start at any time and
// then replace it. A retired generation gets no more events, but its tables keep
// what it has. So does the retired generation "w1" of another View, which does not
// apply the stream. Others read the log without a grant.
//
// Two more commands write nothing to the stream. One reads it, which only an
// open stream allows, and the other reads its row in a list, which is there until
// the decision. They commit later than they read.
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
    retired: Set[str],
    // An abort was sent. Requests stay under way for good.
    quit: bool,
    // The application's database: the events that the tables hold and the
    // evidence, which says "applied" or "erased".
    rows: str -> Set[int],
    evidence: str -> (int -> str),
    wiped: bool,
    // A worker that lost its grant still has these events.
    late: str -> Set[int],
    // How often the operation has changed the mark that such a command compares
    // when it commits, and what each of the two saw, or -1.
    mark: int,
    seen: str -> int,
    // What the invariants remember.
    ends: Set[str],
    lost: bool,
    shown: bool,
    outlived: bool
  }
  var s: State

  action init = s' = {
    stage: "none", written: 0, read: generations.mapBy(_ => 0), started: Set("v1"), participants: Set(), retired: Set(), quit: false,
    rows: generations.mapBy(_ => Set()), evidence: generations.mapBy(_ => events.mapBy(_ => "none")), wiped: false,
    late: generations.mapBy(_ => Set()), ends: Set(), lost: false, shown: false,
    mark: 0, seen: Set("stream", "row").mapBy(_ => -1), outlived: false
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

  action look = {
    nondet what = oneOf(Set("stream", "row"))
    all {
      s.seen.get(what) == -1,
      s.written > 0,
      not(decided),
      not(closed) or what == "row",
      s' = { ...s, seen: s.seen.set(what, s.mark) }
    }
  }

  // The commit takes place at once with the comparison. Otherwise the command
  // starts over.
  action store = {
    nondet what = oneOf(Set("stream", "row"))
    val seen = s.seen.get(what)
    all {
      seen != -1,
      val stores = seen == s.mark or fault == "unseen"
      s' = { ...s, seen: s.seen.set(what, -1),
        outlived: s.outlived or stores and (decided or closed and what == "stream") }
    }
  }

  // A generation that starts from the first event would get those of the stream.
  action start = all {
    not(s.started.contains("v2")),
    not(closed) and s.stage != "decided" or fault == "join",
    s' = { ...s, started: s.started.union(Set("v2")), read: s.read.set("v2", if (s.stage == "erased") s.written else 0) }
  }

  // Not while an operation runs that lists the generations.
  action retire = all {
    s.started.contains("v2"),
    not(closed) and s.stage != "decided",
    s' = { ...s, retired: Set("v1") }
  }

  // A replay, a subscription or an operator reads the log. The events are there
  // until the sweep.
  action replay = all {
    s.written > 0,
    s.stage != "erased",
    not(decided) or fault == "replay",
    s' = { ...s, shown: s.shown or decided }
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
      not(s.retired.contains(g)),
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
    s' = { ...s, stage: "preparing", participants: s.started,
      mark: if (fault == "closing") s.mark else s.mark + 1 }
  }

  // The readers that are behind. One that is retired never catches up. The erasure
  // covers its tables if its View applies the stream.
  val behind = s.started.filter(g => s.read.get(g) < s.written and not(s.retired.contains(g)))
  val waits = behind.union(if (s.written == 0) Set()
    else if (fault == "foreign") Set("w1") else if (fault == "retired") s.retired else Set())

  action decide = all {
    s.stage == "preparing",
    waits == Set() or fault == "undrained",
    s' = { ...s, stage: "decided", mark: if (fault == "deciding") s.mark else s.mark + 1, ends: s.ends.union(Set("decided")),
           lost: s.lost or behind != Set() }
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
    command, look, store, start, retire, replay, work, lateWork, begin, decide, wipe, sweep, quit, abort, release, s' = s
  }

  // No table has a row of the stream once the operation has ended, and none
  // comes back.
  val erased = s.stage == "erased" implies s.started.forall(g => s.rows.get(g) == Set())
  // The decision left no reader behind, and nobody writes after it.
  val drained = not(s.lost) and (decided implies behind == Set())
  // The operation ends one way, and only the decision erases anything.
  val once = and {
    s.ends.size() < 2,
    s.wiped implies decided
  }
  // An operation waits only for readers that can go on.
  val able = s.stage == "preparing" implies waits.intersect(s.retired.union(Set("w1"))) == Set()
  // Nobody gets an event of the stream after the decision.
  val hidden = not(s.shown)
  // No decision is stored that has read the stream before it closed, or its row
  // before the decision to erase it.
  val whole = not(s.outlived)
  val safety = erased and drained and once and able and hidden and whole
}
