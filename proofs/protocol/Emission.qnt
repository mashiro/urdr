// Two writers follow rules 1 and 2 for one stream type on two shards. Each
// shard has a control record with the version of the emission contract and the
// audit stop. An operation closes the type, finds the end of the shards,
// rebuilds claims, waits for the required processing and makes the other rules
// active, or aborts. A client also asks again for a recorded outcome.
module Emission {
  pure val fault = "normal"

  type Control = { version: int, halted: bool }
  type Definition = { rules: int, closed: bool }

  pure val shards = Set(1, 2)
  pure val writers = Set(1, 2)
  pure val versions = 1.to(5)
  pure val idle = { shard: 0, seen: { version: 0, halted: false } }

  var control: int -> Control
  // A version never changes, so a writer may keep its definition.
  var definitions: int -> Definition
  var view: int -> { shard: int, seen: Control }
  // The rules that made each event.
  var log: int -> List[int]
  var handled: int -> int
  var rebuilt: int -> int
  var cut: int -> int
  var stage: str
  var number: int
  // A hint read a recorded outcome before another transaction deleted it.
  var hint: bool
  var erased: bool
  // History for the invariants. No step reads them to decide anything.
  var stopped: { log: int -> List[int], handled: int -> int }
  var valid: bool
  var own: bool

  pure val none = shards.mapBy(_ => -1)

  action init = all {
    control' = shards.mapBy(_ => { version: 1, halted: false }),
    definitions' = versions.mapBy(_ => { rules: 1, closed: false }),
    view' = writers.mapBy(_ => idle),
    log' = shards.mapBy(_ => []),
    handled' = shards.mapBy(_ => 0),
    rebuilt' = none,
    cut' = none,
    stage' = "open",
    number' = 0,
    hint' = false,
    erased' = false,
    stopped' = { log: shards.mapBy(_ => []), handled: shards.mapBy(_ => 0) },
    valid' = true,
    own' = true,
  }

  // Shard 1 always gets the newest version.
  val version = control.get(1).version
  val halted = control.get(1).halted
  val active = definitions.get(version)

  action keepControl = all {
    control' = control, definitions' = definitions, stage' = stage, number' = number, stopped' = stopped, own' = own,
  }
  action keepWork = all { log' = log, handled' = handled, view' = view }
  action keepOperation = all { cut' = cut, rebuilt' = rebuilt }
  action keepReplay = all { hint' = hint, erased' = erased, valid' = valid }

  action read(w: int, j: int): bool = all {
    view.get(w) == idle,
    view' = view.set(w, { shard: j, seen: control.get(j) }),
    log' = log, handled' = handled,
    keepControl, keepOperation, keepReplay,
  }

  // The commit fails when the control record is another one than the writer read.
  action write(w: int): bool = {
    val at = view.get(w)
    val j = at.shard
    val rules = definitions.get(at.seen.version)
    all {
      at != idle,
      view' = view.set(w, idle),
      log' = if (at.seen == control.get(j) or fault == "snapshot")
          if (not(at.seen.halted) and not(rules.closed) and (rules.rules == w or fault == "rules") and log.get(j).length() == 0)
            log.set(j, log.get(j).append(w))
          else log
        else log,
      handled' = handled,
      keepControl, keepOperation, keepReplay,
    }
  }

  action handle(j: int): bool = all {
    not(control.get(j).halted) or fault == "ack",
    handled.get(j) < log.get(j).length(),
    handled' = handled.set(j, handled.get(j) + 1),
    log' = log, view' = view,
    keepControl, keepOperation, keepReplay,
  }

  // install makes a new version the one of every shard in one transaction.
  action install(d: Definition): bool = all {
    not(halted),
    definitions' = definitions.set(version + 1, d),
    control' = control.keys().mapBy(j =>
      if (fault == "partial" and j == 2) control.get(j) else { version: version + 1, halted: false }),
    stopped' = stopped,
  }

  action begin = all {
    number < 2,
    not(active.closed),
    install({ rules: active.rules, closed: true }),
    stage' = "closing",
    number' = number + 1,
    cut' = if (fault == "cut") cut else none,
    rebuilt' = if (fault == "rebuild") rebuilt else none,
    own' = own,
    keepWork, keepReplay,
  }

  val ends = shards.mapBy(j => log.get(j).length())

  action capture = all {
    not(halted),
    stage == "closing" or (fault == "cut" and stage == "open"),
    cut == none,
    cut' = ends,
    stage' = if (stage == "closing") "closed" else stage,
    rebuilt' = rebuilt,
    control' = control, definitions' = definitions, number' = number, stopped' = stopped, own' = own,
    keepWork, keepReplay,
  }

  // The fault captures nothing after an early cut, so that the stage goes on.
  action captured = all {
    fault == "cut",
    stage == "closing",
    cut != none,
    stage' = "closed",
    control' = control, definitions' = definitions, number' = number, stopped' = stopped, own' = own,
    keepOperation, keepWork, keepReplay,
  }

  action rebuild = all {
    not(halted),
    stage == "closed" or (fault == "rebuild" and stage == "open"),
    rebuilt == none,
    rebuilt' = ends,
    cut' = cut,
    keepControl, keepWork, keepReplay,
  }

  // A request names its operation. It can arrive while another one runs.
  action activate(n: int): bool = all {
    stage == "closed",
    n == number or fault == "number",
    rebuilt != none,
    shards.forall(j => handled.get(j) >= cut.get(j)) or fault == "drain",
    install({ rules: 3 - active.rules, closed: false }),
    stage' = "activated",
    number' = number,
    own' = (own and n == number),
    keepOperation, keepWork, keepReplay,
  }

  action abort(n: int): bool = all {
    Set("closing", "closed").contains(stage),
    n == number or fault == "number",
    install({ rules: active.rules, closed: false }),
    stage' = "aborted",
    number' = number,
    own' = (own and n == number),
    keepOperation, keepWork, keepReplay,
  }

  action halt = all {
    not(halted),
    control' = control.keys().mapBy(j => { ...control.get(j), halted: j == 1 or fault != "halt" }),
    definitions' = definitions, stage' = stage, number' = number, own' = own,
    stopped' = { log: log, handled: handled },
    keepOperation, keepWork, keepReplay,
  }

  action erase = all {
    not(halted), not(erased),
    erased' = true, hint' = hint, valid' = valid,
    keepControl, keepOperation, keepWork,
  }

  action readAhead = all {
    not(halted), not(erased), not(hint),
    hint' = true, erased' = erased, valid' = valid,
    keepControl, keepOperation, keepWork,
  }

  // An answer that wrote nothing is read again without the hint.
  action replay = {
    val current = not(halted) and not(erased)
    val answered = current or (fault == "hint" and hint)
    all {
      valid' = (valid and (answered implies current)),
      hint' = false, erased' = erased,
      keepControl, keepOperation, keepWork,
    }
  }

  action step = any {
    { nondet w = writers.oneOf() nondet j = shards.oneOf() read(w, j) },
    { nondet w = writers.oneOf() write(w) },
    { nondet j = shards.oneOf() handle(j) },
    { nondet n = Set(1, 2).oneOf() any { activate(n), abort(n) } },
    begin, capture, captured, rebuild, halt, erase, readAhead, replay,
    all { keepControl, keepOperation, keepWork, keepReplay },
  }

  // Every event after the cut follows the rules that became active, or that
  // stayed so. Nobody stores one while the type is closed.
  val separated = cut == none or stage == "open" or stage == "closing" or shards.forall(j =>
    if (active.closed) log.get(j).length() == cut.get(j)
    else log.get(j).indices().forall(i => i >= cut.get(j) implies log.get(j)[i] == active.rules))
  // The new rules start with the work and the claims of all former events.
  val complete = stage == "activated" implies shards.forall(j =>
    handled.get(j) >= cut.get(j) and rebuilt.get(j) == cut.get(j))
  // Nothing changes on any shard after the audit stop.
  val still = halted implies (log == stopped.log and handled == stopped.handled)
  val answers = valid
  val named = own
  val safety = separated and complete and still and answers and named
}
