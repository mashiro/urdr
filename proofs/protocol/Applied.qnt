// One command wrote events 1 to 3 to a shard. A tracked View applies events 1
// and 3 to its rows in the application's database, and records the result of
// each beside them. Two workers can hold the same events, because a grant
// expires while its transaction runs. The database can be lost and created
// again, which gives the generation another place that the Cell refuses. The
// generation becomes public only after the Cell accepted it, unless another one
// was first. A query that finds it public asks the Cell whether the View passed
// the events, and later reads the evidence, the public generation and the rows
// in one snapshot. Applied asks the same without looking at what is public.
// In the public generation an omission can win the same key before an update.
// A retry that finds a result leaves it unchanged.
module Applied {
  pure val fault = "normal"

  type Work = { phase: str, first: int, last: int, place: int }

  pure val events = 1.to(3)
  pure val targets = Set(1, 3)
  pure val workers = Set("a", "b")
  pure val idle: Work = { phase: "idle", first: 0, last: 0, place: 0 }
  pure val empty: int -> str = targets.mapBy(e => "none")

  // The Cell keeps the checkpoint. The View was registered with place 1.
  pure val bound = 1
  var ack: int
  // The application's database: 0 before it is registered again.
  var place: int
  var result: int -> str
  var rows: int -> int
  // Which generation is public: "none", "this" or "other".
  var public: str
  // The Cell can lose the lane of this generation for good.
  var halted: bool
  var work: str -> Work
  // The query, or Applied, keeps what the Cell answered until it reads the
  // evidence.
  var query: bool
  var asked: str
  var seen: int -> str
  var answer: str
  var honest: bool

  action init = all {
    ack' = 0,
    place' = bound,
    result' = empty,
    rows' = targets.mapBy(e => 0),
    public' = "none",
    halted' = false,
    work' = workers.mapBy(w => idle),
    query' = true,
    asked' = "idle",
    seen' = empty,
    answer' = "none",
    honest' = true,
  }

  action database(p, r, n) = all { place' = p, result' = r, rows' = n }
  action quiet = all { halted' = halted, query' = query, asked' = asked, seen' = seen, answer' = answer, honest' = honest }

  // A process that already runs knows its place. One that starts reads the
  // place from the database, and the Cell compares it with its own.
  action take(w: str, last: int, p: int): bool = all {
    work.get(w).phase == "idle",
    last > ack,
    p == bound or (p == place and p != 0 and fault == "place"),
    work' = work.set(w, { phase: "taken", first: ack + 1, last: last, place: p }),
    ack' = ack, public' = public, database(place, result, rows), quiet,
  }

  def held(w: str): Set[int] =
    targets.filter(e => work.get(w).first <= e and e <= work.get(w).last)

  // One transaction checks the place, claims the events without a result and
  // updates the rows for these alone.
  action commit(w: str): bool = {
    val fresh = held(w).filter(e => result.get(e) == "none")
    val updated = if (fault == "again") held(w) else fresh
    all {
      work.get(w).phase == (if (fault == "early") "acked" else "taken"),
      if (fault == "claim") place != 0 else place == work.get(w).place,
      database(place,
        if (fault == "separate") result
        else result.keys().mapBy(e => if (fresh.contains(e)) "applied" else result.get(e)),
        rows.keys().mapBy(e => rows.get(e) + (if (updated.contains(e)) 1 else 0))),
      work' = work.set(w, { ...work.get(w), phase:
        if (fault == "early") "idle" else if (fault == "separate") "updated" else "done" }),
      ack' = ack, public' = public, quiet,
    }
  }

  // Only the fault has this second transaction.
  action receipt(w: str): bool = all {
    fault == "separate",
    work.get(w).phase == "updated",
    place == work.get(w).place,
    database(place, result.keys().mapBy(e =>
      if (held(w).contains(e) and result.get(e) == "none") "applied" else result.get(e)), rows),
    work' = work.set(w, { ...work.get(w), phase: "done" }),
    ack' = ack, public' = public, quiet,
  }

  // The Cell ignores a worker whose grant is not the current one.
  action acknowledge(w: str): bool = all {
    work.get(w).phase == (if (fault == "early") "taken" else "done"),
    ack' = if (work.get(w).first == ack + 1) work.get(w).last else ack,
    work' = work.set(w, if (fault == "early") { ...work.get(w), phase: "acked" } else idle),
    public' = public, database(place, result, rows), quiet,
  }

  // The process stops, or never learns what became of its transaction.
  action crash(w: str): bool = all {
    work.get(w).phase != "idle",
    work' = work.set(w, idle),
    ack' = ack, public' = public, database(place, result, rows), quiet,
  }

  action omit(e: int): bool = all {
    place == bound,
    public == "this" or fault == "premature",
    result.get(e) == "none" or fault == "overwrite",
    database(place, result.set(e, "omitted"), rows),
    ack' = ack, public' = public, work' = work, quiet,
  }

  action lose = all {
    place == bound,
    database(0, empty, targets.mapBy(e => 0)),
    public' = "none",
    ack' = ack, work' = work, quiet,
  }

  action register = all {
    place == 0,
    database(2, result, rows),
    ack' = ack, public' = public, work' = work, quiet,
  }

  // The Cell accepts only the place that it is bound to. The database compares
  // the place again, because it can be lost in between.
  action publish = all {
    public == "none",
    if (fault == "refused") place != 0 else place == bound,
    public' = "this",
    ack' = ack, work' = work, database(place, result, rows), quiet,
  }

  // Another generation was accepted first, or takes over.
  action succeed = all {
    place != 0,
    public != "other",
    public' = "other",
    ack' = ack, work' = work, database(place, result, rows), quiet,
  }

  action halt = all {
    not(halted),
    halted' = true,
    query' = query, asked' = asked, seen' = seen, answer' = answer, honest' = honest,
    ack' = ack, public' = public, work' = work, database(place, result, rows),
  }

  // The trouble of a generation that is not public is "foreign" to a query.
  action ask(q: bool): bool = all {
    asked == "idle",
    or { not(q), public == "this", public == "none" and fault == "unpublished", fault == "candidate" },
    query' = q,
    asked' =
      if (halted) { if (q and public != "this") "foreign" else "failed" }
      else if (ack == 3) "passed"
      else "waiting",
    seen' = if (fault == "order") result else empty,
    answer' = "none", honest' = true, halted' = halted,
    ack' = ack, public' = public, work' = work, database(place, result, rows),
  }

  // The snapshot. A lost result decides before an omitted one, and that before
  // one that can still come.
  action read = {
    val passed = if (fault == "order") ack == 3 else asked == "passed" and fault != "wait"
    val evidence = if (fault == "order") seen else result
    val wanted = if (fault == "first") Set(1) else if (fault == "last") Set(3) else targets
    val missing = wanted.exists(e => evidence.get(e) == "none")
    val hidden = (query or fault == "direct") and (
      (public == "other" and fault != "public") or (public == "none" and fault != "unpublished"))
    val told =
      if (asked == "failed" or asked == "foreign") "failed"
      else if (hidden and (fault != "leak" or not(missing))) "private"
      else if (missing and passed) "lost"
      else if (wanted.exists(e => evidence.get(e) == "omitted")) "omitted"
      else if (missing) "waiting"
      else "applied"
    all {
      asked != "idle",
      answer' = told,
      honest' = and {
        told == "failed" implies asked == "failed",
        // A query answers for the public generation alone, and Applied for any.
        // The Cell's failure decides before the snapshot.
        told != "failed" implies (told == "private" iff (query and public != "this")),
        told == "applied" implies targets.forall(e => rows.get(e) == 1),
        told == "lost" implies place != bound,
        told == "omitted" implies targets.exists(e => result.get(e) == "omitted"),
        // Nobody waits for what never comes.
        told == "waiting" implies asked == "waiting",
      },
      asked' = "idle", seen' = empty, query' = query, halted' = halted,
      ack' = ack, public' = public, work' = work, database(place, result, rows),
    }
  }

  action step = any {
    { nondet w = workers.oneOf()
      nondet last = events.oneOf()
      nondet p = Set(1, 2).oneOf()
      take(w, last, p) },
    { nondet w = workers.oneOf() commit(w) },
    { nondet w = workers.oneOf() receipt(w) },
    { nondet w = workers.oneOf() acknowledge(w) },
    { nondet w = workers.oneOf() crash(w) },
    { nondet e = targets.oneOf() omit(e) },
    lose,
    register,
    publish,
    succeed,
    halt,
    { nondet q = Set(true, false).oneOf() ask(q) },
    read,
    all {
      ack' = ack, public' = public, work' = work, database(place, result, rows), quiet,
    },
  }

  // No update commits twice.
  val once = targets.forall(e => rows.get(e) <= 1)
  // An update and its result are there together or not at all.
  val together = targets.forall(e => (rows.get(e) >= 1) iff (result.get(e) == "applied"))
  // Empty tables are not filled from the middle of the log.
  val whole = place == 2 implies result == empty
  // Nobody reads the tables of a generation that the Cell refused.
  val accepted = public == "this" implies place == bound
  // The answer was true in its snapshot, and lost stays true.
  val truthful = honest
  // A later switch can hide a generation that already has omissions.
  val published = public == "none" implies targets.forall(e => result.get(e) != "omitted")
  val safety = once and together and whole and accepted and truthful and published
}
