// A scheduled command fires while two releases run that choose another stream
// for it. "old" scheduled it for a, and "new" chooses b. Each has one process,
// which stops at any time and goes on late with what it read before. Either
// release can be the only one left.
//
// A place is a stream and a command ID under which the command can be decided.
// The Cell keeps one outcome in each: a decision, or that the command moved to
// the next place. A process decides only on its own stream. It moves the command
// away from the stream of the other release first.
//
// The outcomes of a stream go when it is deleted. An attempt first adds the
// stream that it chooses to the ones of the timer, which are not deleted before
// the command has ended.
//
// Assume that the Cell never forgets the outcome of a firing, commits an outcome
// only where there is none, and lets either release commit a move on any stream.
// Assume also that a release leaves a command alone if it cannot use the stream
// that it chooses. The Go tests cover these.
module MovedCommand {
  pure val fault = "normal"
  pure val limit = 4

  type Place = { stream: str, outcome: str }
  type Worker = { step: str, at: int }
  type State = { places: List[Place], workers: str -> Worker, ended: bool, runs: int, astray: bool,
    listed: Set[str], gone: Set[str], excused: bool }
  var s: State

  pure val releases = Set("old", "new")
  pure def chooses(r: str): str = if (r == "old") "a" else "b"

  action init = s' = {
    places: [{ stream: "a", outcome: "none" }],
    workers: releases.mapBy(_ => { step: "idle", at: 0 }), ended: false, runs: 0, astray: false,
    listed: Set("a"), gone: Set(), excused: false
  }

  def goes(r: str, step: str, at: int): str -> Worker = s.workers.set(r, { step: step, at: at })

  // Every attempt starts at the first place, which the schedule names.
  action start(r: str): bool = all {
    not(s.ended),
    s' = { ...s, workers: goes(r, "look", if (fault == "unfenced" and r == "new") -1 else 0),
      listed: if (s.gone.contains(chooses(r)) or fault == "unlisted") s.listed else s.listed.union(Set(chooses(r))),
      excused: s.excused or s.gone.contains(chooses(r)) }
  }

  // Someone deletes a stream. An erasure waits for the commands on it.
  action delete(stream: str): bool = all {
    not(s.gone.contains(stream)), s.ended or not(s.listed.contains(stream)),
    s' = { ...s, gone: s.gone.union(Set(stream)) }
  }

  // The outcome of a place is read, and what follows is committed later.
  action look(r: str): bool = {
    val at = s.workers.get(r).at
    all {
      s.workers.get(r).step == "look", at >= 0,
      val p = s.places[at]
      s' = { ...s, workers: goes(r,
        if (s.gone.contains(p.stream) or p.outcome == "decided" or (fault == "blind" and p.outcome == "moved")) "settle"
        else if (p.outcome == "moved") "follow"
        else if (p.stream == chooses(r) or fault == "stored") "decide" else "move", at) }
    }
  }

  action follow(r: str): bool = all {
    s.workers.get(r).step == "follow",
    s' = { ...s, workers: goes(r, "look", s.workers.get(r).at + 1) }
  }

  // The Cell commits the decision only if the place has no outcome yet.
  action decide(r: str): bool = {
    val at = s.workers.get(r).at
    all {
      s.workers.get(r).step == "decide",
      if (s.gone.contains(s.places[at].stream)) s' = { ...s, workers: goes(r, "settle", at) }
      else if (s.places[at].outcome == "none" or fault == "race")
        s' = { ...s, places: s.places.replaceAt(at, { ...s.places[at], outcome: "decided" }), runs: s.runs + 1,
          astray: s.astray or s.places[at].stream != chooses(r), workers: goes(r, "settle", at) }
      else s' = { ...s, workers: goes(r, "look", at) }
    }
  }

  // The new place has a command ID of its own, also on a stream where the
  // command was before.
  action move(r: str): bool = {
    val at = s.workers.get(r).at
    all {
      s.workers.get(r).step == "move", s.places.length() < limit,
      if (s.gone.contains(s.places[at].stream)) s' = { ...s, workers: goes(r, "settle", at) }
      else if (s.places[at].outcome == "none")
        s' = { ...s, workers: goes(r, "follow", at),
          places: s.places.replaceAt(at, { ...s.places[at], outcome: "moved" }).append(
            { stream: chooses(r), outcome: if (fault == "same" and at > 0) "moved" else "none" }) }
      else s' = { ...s, workers: goes(r, "look", at) }
    }
  }

  // Without the move, the new release decides on its own stream at once.
  action unfenced(r: str): bool = all {
    s.workers.get(r) == { step: "look", at: -1 }, s.runs < 2,
    s' = { ...s, runs: s.runs + 1, workers: goes(r, "settle", -1) }
  }

  action settle(r: str): bool = all {
    s.workers.get(r).step == "settle",
    s' = { ...s, ended: true, workers: goes(r, "idle", 0) }
  }

  action stop(r: str): bool = s' = { ...s, workers: goes(r, "idle", 0) }

  action step = any {
    { nondet r = releases.oneOf()
      any { start(r), look(r), follow(r), decide(r), move(r), unfenced(r), settle(r), stop(r) } },
    { nondet stream = Set("a", "b").oneOf()
      delete(stream) },
    s' = s
  }

  // The command takes effect once, whichever release decides it.
  val once = s.runs <= 1
  // A release decides only on the stream that it chooses.
  val own = not(s.astray)
  // The firing ends with the decision, or because the stream that a release
  // chooses was deleted before it took the command.
  val ended = s.ended implies (s.runs > 0 or s.excused)
  // Until then there is a place to decide it, and it is the last one. So either
  // release can go on alone.
  val open = s.runs == 0 implies s.places[s.places.length() - 1].outcome == "none"
  // The fault shows that the command can go to the other release and come
  // back before it is decided.
  val back = fault == "back" implies not(s.ended and s.places.length() == 3)
  val safety = once and own and ended and open and back
}
