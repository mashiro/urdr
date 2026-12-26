// An Action sends a command for an event, and the event is handled again by
// another release that sends another one under the same effect name. "old" sends
// to stream a and "new" to stream b, each with a content of its own. Each has one
// process, which stops at any time and starts again from the event.
//
// The Cell keeps the outcome under the ID of the effect, which urdr makes from
// the event and the name. The outcome says which command was decided on which
// stream. So whoever comes second finds it, whatever it wanted to send.
//
// An attempt reads the outcome and commits later. The Cell refuses the commit if
// an outcome was stored since. A deleted stream takes no command, and its
// outcomes stay as the proof that the command was decided.
//
// The outcome has a time after which the Cell may forget it. The event can take
// longer than that, because its stream waits for a retry or the Action is paused.
// So the Cell looks whether the Action has passed the event. It asks for the Action
// that has the handler now, since a handler can move to another Action, and the
// former one passes the event without it.
//
// A release can also remove the handler, and going back to the former release puts
// it back. The Action handles the event again then, unless it has passed it in
// between. While the handler is away, another Action can take it over from now on,
// so without the event. So the Cell also asks the Action that had the handler last.
//
// A process that lost its grant can still commit after another one has passed the
// event. So the outcome stays for the retention once more after the Cell saw that
// the event is passed.
//
// Assumes that an attempt ends within that time.
module EffectOutcomes {
  pure val fault = "normal"

  type Worker = { step: str, sees: str }
  type State = { by: str, workers: str -> Worker, runs: int, written: Set[str], gone: Set[str],
    silent: bool, refused: bool, answered: bool, adopted: bool,
    old: bool, moved: bool, away: bool, heir: bool, passed: bool, unused: bool, purged: bool }
  var s: State

  pure val releases = Set("old", "new")
  pure def target(r: str): str = if (r == "old") "a" else "b"

  // Either stream can be there before the event.
  action init = {
    nondet written = Set("a", "b").powerset().oneOf()
    s' = { by: "none", workers: releases.mapBy(_ => { step: "idle", sees: "none" }), runs: 0,
      written: written, gone: Set(), silent: false, refused: false, answered: false, adopted: false,
      old: false, moved: false, away: false, heir: false, passed: false, unused: false, purged: false }
  }

  def goes(r: str, step: str, sees: str): str -> Worker = s.workers.set(r, { step: step, sees: sees })

  // What a read finds. An outcome under the stream is found only by a release
  // that sends to the same one. A stream without events once meant that there
  // is no outcome either, which holds only for outcomes of the stream.
  def found(r: str): str =
    if (fault == "target" and s.by != r) "none"
    else if (fault == "expiry" and s.old) "none"
    else if (fault == "absent" and not(s.written.contains(target(r)))) "none"
    else s.by

  action read(r: str): bool = all {
    s.workers.get(r).step == "idle", not(s.answered), not(s.passed), not(s.away),
    s' = { ...s, workers: goes(r, "decide", found(r)) }
  }

  // A process commits only on what it read. It gets the outcome that it found,
  // and whether that is of its own request.
  action decide(r: str): bool = {
    val w = s.workers.get(r)
    val deleted = if (w.sees == "none") s.gone.contains(target(r)) else s.gone.contains(target(w.sees))
    all {
      w.step == "decide",
      if (w.sees == "none" and deleted)
        // Its stream takes no command. The event stays, for another release or
        // for an operator.
        s' = { ...s, workers: goes(r, "idle", "none") }
      else if (w.sees == "none")
        if (found(r) != "none" and fault != "race") s' = { ...s, workers: goes(r, "idle", "none") }
        else s' = { ...s, by: r, runs: s.runs + 1, written: s.written.union(Set(target(r))),
          answered: true, workers: goes(r, "idle", "none") }
      else if (deleted and fault == "forget")
        s' = { ...s, by: "none", workers: goes(r, "idle", "none") }
      else if (deleted)
        s' = { ...s, workers: goes(r, "idle", "none") }
      else if (w.sees != r and fault == "content")
        s' = { ...s, refused: true, workers: goes(r, "idle", "none") }
      else
        s' = { ...s, answered: true, adopted: s.adopted or w.sees != r,
          silent: s.silent or (w.sees != r and fault == "silent"), workers: goes(r, "idle", "none") }
    }
  }

  // The answer does not reach the event: the process stops before it is done.
  // An attempt from before the event was passed ends in the same way.
  action stop(r: str): bool = s' = { ...s, answered: s.passed and s.answered, workers: goes(r, "idle", "none") }

  // Without the handler, nothing keeps the Action at the event.
  action pass = all { s.answered or s.away, s' = { ...s, passed: true } }

  // The time of the outcome is over, by every clock. The handler can move once.
  action age = all { s.by != "none", s' = { ...s, old: true } }
  action move = s' = { ...s, moved: true }

  // A worker can go on with an attempt from before. Nobody but the Action that
  // had the handler has the event, and the one that took over gives it back.
  action remove = all { not(s.away), s' = { ...s, away: true } }
  action take = all { s.away, s' = { ...s, heir: true } }
  action restore = all { s.away, s' = { ...s, away: false, heir: false } }

  // Nothing makes the Action handle an event again that it has passed. So what a
  // purge reads about the event still holds when it removes the outcome.
  action look = all {
    s.old, s.by != "none",
    s.passed or fault == "early" or (fault == "sender" and s.moved)
      or (fault == "removed" and s.away) or (fault == "heir" and s.heir),
    s' = { ...s, unused: true }
  }
  action purge = all {
    s.unused, fault == "hasty" or releases.forall(r => s.workers.get(r).step == "idle"),
    s' = { ...s, by: "none", unused: false, purged: true }
  }

  action delete(stream: str): bool = all {
    s.written.contains(stream), not(s.gone.contains(stream)),
    s' = { ...s, gone: s.gone.union(Set(stream)) }
  }

  action step = any {
    { nondet r = releases.oneOf()
      any { read(r), decide(r), stop(r) } },
    { nondet stream = Set("a", "b").oneOf()
      delete(stream) },
    pass, age, move, remove, take, restore, look, purge,
    s' = s
  }

  // The effect happens once, whatever each release sends for it.
  val once = s.runs <= 1
  // A send that was decided never holds the event because of what it asked.
  val open = not(s.refused)
  // A process learns when the outcome is not of its own request.
  val told = not(s.silent)
  // The fault shows that a release does take over the outcome of the other one.
  val taken = fault == "taken" implies not(s.adopted)
  // The fault shows that an outcome does go in the end.
  val purged = fault == "purged" implies not(s.purged)
  val safety = once and open and told and taken and purged
}
