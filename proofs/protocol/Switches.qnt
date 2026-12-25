// A tracked View moves from one generation to the other and perhaps back. The
// Cell has the log, the grants and the stage of the operation. The application's
// database has the rows of both generations, the public one and the decision. The
// two never commit together. Two processes run the steps of an operation, lose
// answers and stop anywhere, so that one can still be busy with the first
// operation while the other is far into the second.
//
// One shard is enough, because the cut of each shard is read in one snapshot and
// only bounds the grants of that shard. Emission has the race of a slow writer
// with the end of its stream type, and Views the restore of the Cell. An event
// is needed if an Action waits until the public generation has applied it.
module Switches {
  // The checker replaces this line to inject a fault.
  pure val fault = "normal"

  type Lane = { taken: int, rows: int }
  type Process = { number: int, phase: str, same: bool }
  type State = {
    // Whether each event is needed.
    log: List[bool],
    // The operation of the Cell, and the generation that it serves.
    number: int,
    stage: str,
    cut: int,
    serving: int,
    // How far grants of the generations may go, or -1.
    limit: int,
    lanes: int -> Lane,
    // The Action takes the events in order. It has looked before it runs.
    looked: bool,
    handled: int,
    // The application's database.
    public: int,
    decided: int,
    decision: str,
    // Whether something was erased since the freeze.
    erased: bool,
    processes: int -> Process,
    // What the invariants remember.
    ends: int -> Set[str],
    honest: bool,
    drained: bool,
    same: bool
  }
  var s: State

  pure val generations = Set(1, 2)
  pure val processes = Set(1, 2)
  pure val events = 2
  pure val operations = 2
  pure val idle: Process = { number: 0, phase: "idle", same: false }
  pure def target(serving: int): int = 3 - serving

  action init = s' = {
    log: List(), number: 0, stage: "ended", cut: 0, serving: 1, limit: -1,
    lanes: generations.mapBy(_ => { taken: 0, rows: 0 }),
    looked: false, handled: 0,
    public: 1, decided: 0, decision: "none", erased: false,
    processes: processes.mapBy(_ => idle),
    ends: 0.to(operations).mapBy(_ => Set()), honest: true, drained: true, same: true
  }

  val running = s.stage != "ended"

  // Only the events that need the public generation are closed.
  action store(needed) = all {
    s.log.length() < events,
    not(needed) or not(running) or fault == "open",
    s' = { ...s, log: s.log.append(needed) }
  }

  // The first transaction closes the events and holds the grants.
  action begin = all {
    not(running),
    s.number < operations,
    s' = { ...s, number: s.number + 1, stage: "closing", limit: 0 }
  }

  // The second one finds the cut, up to which both generations go on.
  action capture = all {
    s.stage == "closing",
    s' = { ...s, stage: "cut", cut: s.log.length(), limit: s.log.length() }
  }

  val reach = if (s.limit < 0 or fault == "unlimited") s.log.length() else s.limit

  action take(g) = all {
    s.lanes.get(g).taken == 0,
    s.lanes.get(g).rows < reach,
    s' = { ...s, lanes: s.lanes.setBy(g, l => { ...l, taken: reach }) }
  }

  // Whoever compared the generations before now saw other rows.
  val changed = processes.mapBy(p => { ...s.processes.get(p), same: false })

  // The update, its evidence and the acknowledgement. Applied has the crashes
  // between them. A frozen generation accepts no update.
  action apply(g) = all {
    s.lanes.get(g).taken > s.lanes.get(g).rows,
    s.decision != "frozen",
    s' = { ...s, lanes: s.lanes.setBy(g, l => { taken: 0, rows: l.taken }), processes: changed }
  }

  // The Action reads the public generation and its evidence in one snapshot.
  action look = all {
    s.handled < s.log.length(),
    not(s.looked),
    s.log[s.handled] implies s.lanes.get(s.public).rows > s.handled or fault == "blind",
    s' = { ...s, looked: true,
      honest: s.honest and (s.log[s.handled] implies s.lanes.get(s.public).rows > s.handled) }
  }

  // It can run again until the Cell has the acknowledgement.
  action handle = all {
    s.looked,
    any {
      s' = { ...s, looked: false, handled: s.handled + 1 },
      s' = { ...s, looked: false }
    }
  }

  // Whoever erases rows says so in the same transaction. An erasure at another
  // time changes nothing for a switch.
  action erase = all {
    s.decision == "frozen",
    not(s.erased),
    s' = { ...s, erased: true, processes: changed }
  }

  // The processes are the same, so the first one starts when both are idle.
  action join(p) = all {
    s.processes.get(p).phase == "idle",
    p == 1 or s.processes.get(1).phase != "idle",
    running,
    s.stage != "closing",
    s' = { ...s, processes: s.processes.set(p, { ...idle, number: s.number, phase: "joined" }) }
  }

  def at(p: int, phase: str): int -> Process = s.processes.setBy(p, old => { ...old, phase: phase, same: false })

  // The needed events before the cut are those that the former generation has
  // to serve.
  def finished(n: int): bool = s.log.indices().forall(i => i < s.cut and s.log[i] implies i < n)

  action prepare(p) = all {
    s.processes.get(p).phase == "joined",
    s.processes.get(p).number == s.number,
    s.stage == "cut" or s.stage == "prepared",
    s.stage == "cut" implies and {
      generations.forall(g => s.lanes.get(g).rows >= s.cut),
      finished(if (fault == "looked" and s.looked) s.handled + 1 else s.handled)
    },
    s' = { ...s, stage: "prepared", processes: at(p, "prepared") }
  }

  // The following steps are transactions of the application's database. A later
  // operation there ends the attempt.
  action freeze(p) = {
    val me = s.processes.get(p)
    all {
      me.phase == "prepared",
      if (s.decided < me.number)
        s' = { ...s, decided: me.number, decision: "frozen", erased: false, processes: at(p, "frozen") }
      else if (s.decided == me.number) s' = { ...s, processes: at(p, s.decision) }
      else s' = { ...s, processes: s.processes.set(p, idle) }
    }
  }

  action compare(p) = all {
    s.processes.get(p).phase == "frozen",
    s' = { ...s, processes: s.processes.setBy(p, old => { ...old, phase: "compared",
      same: true }) }
  }

  action publish(p) = {
    val me = s.processes.get(p)
    val mine = s.decided == me.number or fault == "late"
    all {
      me.phase == "compared",
      if (mine and s.decision == "frozen" and (not(s.erased) or fault == "erase"))
        s' = { ...s, public: target(s.serving), decision: "published", erased: false, processes: at(p, "published"),
          ends: s.ends.setBy(me.number, old => old.union(Set("published"))),
          // Also the events after the cut were stored for the former one.
          drained: s.drained and s.log.indices().forall(i => s.log[i] implies i < s.handled),
          same: s.same and me.same
            and generations.forall(g => s.lanes.get(g).rows == s.cut) }
      else if (s.decided == me.number and s.decision != "frozen") s' = { ...s, processes: at(p, s.decision) }
      else if (s.decided == me.number) s' = { ...s, processes: at(p, "failed") }
      else s' = { ...s, processes: s.processes.set(p, idle) }
    }
  }

  // An operator, a comparison that fails or an erasure.
  action abort(p) = {
    val me = s.processes.get(p)
    all {
      me.phase.in(Set("joined", "prepared", "frozen", "compared", "failed")),
      s.decided < me.number or s.decided == me.number and (s.decision != "published" or fault == "forget"),
      s' = { ...s, decided: me.number, decision: "aborted", erased: false, processes: at(p, "aborted"),
        ends: s.ends.setBy(me.number, old => old.union(Set("aborted"))) }
    }
  }

  // The Cell follows the committed decision. Its own stage protects a later
  // operation from an answer of the past.
  action activate(p) = all {
    s.processes.get(p).phase == "published" or fault == "guess" and s.processes.get(p).phase == "compared",
    s.processes.get(p).number == s.number,
    s.stage == "prepared",
    s' = { ...s, stage: "ended", serving: target(s.serving), limit: -1, processes: s.processes.set(p, idle),
      ends: s.ends.setBy(s.number, old => old.union(Set("activated"))) }
  }

  action resume(p) = all {
    s.processes.get(p).phase == "aborted" or fault == "hasty" and s.processes.get(p).phase == "compared",
    s.processes.get(p).number == s.number,
    running,
    s' = { ...s, stage: "ended", limit: -1, processes: s.processes.set(p, idle),
      ends: s.ends.setBy(s.number, old => old.union(Set("resumed"))) }
  }

  // The process stops, or finds that the operation has ended.
  action stop(p) = all {
    s.processes.get(p).phase != "idle",
    s' = { ...s, processes: s.processes.set(p, idle) }
  }

  action step = {
    nondet g = generations.oneOf()
    nondet p = processes.oneOf()
    nondet needed = Set(true, false).oneOf()
    any {
      store(needed),
      begin,
      capture,
      take(g),
      apply(g),
      look,
      handle,
      erase,
      join(p),
      prepare(p),
      freeze(p),
      compare(p),
      publish(p),
      abort(p),
      activate(p),
      resume(p),
      stop(p),
      s' = s
    }
  }

  // An operation ends in one way, and the Cell follows the database.
  val final = 1.to(operations).forall(n => and {
    not(Set("published", "aborted").subseteq(s.ends.get(n))),
    "activated".in(s.ends.get(n)) implies "published".in(s.ends.get(n)),
    "resumed".in(s.ends.get(n)) implies "aborted".in(s.ends.get(n))
  })
  // The two agree on the public generation whenever no operation runs.
  val agreed = not(running) implies s.public == s.serving
  // What became public is what was compared, and both stood at the cut.
  val compared = s.same
  // No needed event that was stored while the former generation was public was
  // left when that lost its place.
  val left = s.drained
  // The Action runs only with evidence of the public generation.
  val evident = s.honest
  val safety = final and agreed and compared and left and evident
}
