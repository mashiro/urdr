// A tracked View has its rows in another database than the Cell. The Cell is
// restored up to two times, from the first backup or a later one, and starts a
// new epoch each time. The other database keeps the rows of events that are gone.
// It accepts updates of one epoch, which the first process of a later epoch or
// the operator changes. Processes from before the restore still hold events, run
// transactions, publish and answer queries.
//
// The two databases never commit together. Between the restore and the new epoch
// in the application's database, an old process can still change its own old
// tables. One event that a restore can remove is enough. Restore covers the Cell alone, and Applied one generation in one epoch.
// Here Isolate is one step, because no Cell opens between its steps.
module Views {
  // The checker replaces this line to inject a fault.
  pure val fault = "normal"

  type Tables = { epoch: int, rows: Set[int] }
  type Process = { epoch: int, name: str, bound: bool, phase: str, events: Set[int] }
  type State = {
    log: Set[int],
    epoch: int,
    phase: str,
    // The rest lies outside the storage of the Cell.
    backup: { log: Set[int], epoch: int },
    restores: int,
    events: int,
    // The epochs before each one.
    past: int -> Set[int],
    fresh: int,
    // The application's database. The epoch -1 stands for none.
    accepts: int,
    tables: str -> Tables,
    public: Set[str],
    // What the database held when it accepted its epoch, and the operator's
    // last choice.
    closed: { tables: str -> Tables, public: Set[str] },
    chosen: int,
    processes: int -> Process,
    honest: bool
  }
  var s: State

  pure val processes = Set(1, 2)
  pure val names = Set("first", "second")
  pure val none: Tables = { epoch: -1, rows: Set() }
  pure def started(e: int, name: str): Process = { epoch: e, name: name, bound: false, phase: "idle", events: Set() }

  action init = s' = {
    log: Set(),
    epoch: 0,
    phase: "open",
    backup: { log: Set(), epoch: 0 },
    restores: 0,
    events: 0,
    past: 0.to(2).mapBy(_ => Set()),
    fresh: 0,
    accepts: -1,
    tables: names.mapBy(_ => none),
    public: Set(),
    closed: { tables: names.mapBy(_ => none), public: Set() },
    chosen: -1,
    processes: processes.mapBy(_ => started(0, "first")),
    honest: true
  }

  action add = all {
    s.phase == "open",
    s.events < 1,
    s' = { ...s, log: s.log.union(Set(s.events + 1)), events: s.events + 1 }
  }

  action save = all {
    s.phase == "open",
    s' = { ...s, backup: { log: s.log, epoch: s.epoch } }
  }

  action restore = all {
    s.restores < 2,
    s' = { ...s, log: s.backup.log, epoch: s.backup.epoch, phase: "restored", restores: s.restores + 1 }
  }

  action isolate = all {
    s.phase == "restored",
    s.fresh < 2,
    s' = { ...s, epoch: s.fresh + 1, fresh: s.fresh + 1, phase: "isolated",
      past: s.past.set(s.fresh + 1, s.past.get(s.epoch).union(Set(s.epoch))) }
  }

  action resume = all {
    s.phase == "isolated",
    s' = { ...s, phase: "open" }
  }

  // A new epoch in the application's database waits for the transactions that
  // hold the old one.
  val still = fault == "running" or processes.forall(p => s.processes.get(p).phase != "writes")

  def moved(e: int): State =
    if (s.accepts == e) s
    else { ...s, accepts: e, closed: { tables: s.tables, public: s.public } }

  // The operator closes the database right after Isolate.
  action choose = all {
    s.phase == "isolated",
    still,
    s' = { ...moved(s.epoch), chosen: s.epoch }
  }

  // Process 1 stays from before every restore.
  action open(p, name) = all {
    p != 1,
    s.phase == "open",
    s.processes.get(p).epoch != s.epoch or s.processes.get(p).name != name,
    s.processes.get(p).phase != "writes",
    s' = { ...s, processes: s.processes.set(p, started(s.epoch, name)) }
  }

  // The first transaction of a process. It moves the database only from an epoch
  // that its Cell had before.
  action register(p) = {
    val me = s.processes.get(p)
    val ahead = s.accepts != me.epoch and
      (s.accepts == -1 or s.accepts.in(s.past.get(me.epoch)) or fault == "back")
    all {
      not(me.bound),
      s.accepts == me.epoch or ahead,
      ahead implies still,
      { val after = moved(me.epoch)
        s' = if (after.tables.get(me.name) == none)
          { ...after, tables: after.tables.set(me.name, { epoch: me.epoch, rows: Set() }) } else after }
    }
  }

  def owns(p: int): bool = {
    val stored = s.tables.get(s.processes.get(p).name)
    stored != none and (stored.epoch == s.processes.get(p).epoch or fault == "reuse")
  }

  def holds(p: int): bool = owns(p) and s.accepts == s.processes.get(p).epoch

  // Then the Cell accepts the generation, and refuses every old process.
  action bind(p) = all {
    not(s.processes.get(p).bound),
    s.phase == "open",
    s.processes.get(p).epoch == s.epoch,
    owns(p),
    s' = { ...s, processes: s.processes.setBy(p, old => { ...old, bound: true }) }
  }

  action publish(p) = all {
    s.processes.get(p).bound,
    if (fault == "publish") owns(p) else holds(p),
    s' = { ...s, public: s.public.union(Set(s.processes.get(p).name)) }
  }

  action take(p) = all {
    s.processes.get(p).bound,
    s.processes.get(p).phase == "idle",
    s.phase == "open",
    s.processes.get(p).epoch == s.epoch,
    s.log.exclude(s.tables.get(s.processes.get(p).name).rows) != Set(),
    s' = { ...s, processes: s.processes.setBy(p, old => { ...old, phase: "holds", events: s.log }) }
  }

  // The transaction of an update checks the epoch and keeps it until it ends.
  action begin(p) = all {
    s.processes.get(p).phase == "holds",
    if (fault == "claim") owns(p) else holds(p),
    s' = { ...s, processes: s.processes.setBy(p, old => { ...old, phase: "writes" }) }
  }

  action commit(p) = {
    val me = s.processes.get(p)
    all {
      me.phase == "writes",
      s' = { ...s,
        tables: s.tables.setBy(me.name, old => { ...old, rows: old.rows.union(me.events) }),
        processes: s.processes.set(p, { ...me, phase: "idle", events: Set() }) }
    }
  }

  // A query reads the rows of a public generation.
  action read(p) = all {
    s.processes.get(p).phase == "idle",
    s.processes.get(p).name.in(s.public),
    owns(p),
    fault != "early" or s.processes.get(p).epoch == s.epoch,
    s' = { ...s, processes: s.processes.setBy(p, old =>
      { ...old, phase: "read", events: s.tables.get(old.name).rows }) }
  }

  // It answers after the Cell said that it still has the epoch of the process.
  // The operator stops the processes between the restore and Isolate, when
  // nothing can tell the storage from the original.
  action answer(p) = {
    val me = s.processes.get(p)
    all {
      me.phase == "read",
      fault == "recheck" or fault == "early" or me.epoch == s.epoch,
      s' = { ...s, processes: s.processes.set(p, { ...me, phase: "idle", events: Set() }),
        honest: s.phase == "restored" or me.events.subseteq(s.log) }
    }
  }

  // An error, a crash or an update that rolls back.
  action stop(p) = all {
    s.processes.get(p).phase != "idle",
    s' = { ...s, processes: s.processes.setBy(p, old => { ...old, phase: "idle", events: Set() }) }
  }

  action step = {
    nondet p = processes.oneOf()
    nondet name = names.oneOf()
    any {
      add,
      save,
      restore,
      isolate,
      resume,
      choose,
      open(p, name),
      register(p),
      bind(p),
      publish(p),
      take(p),
      begin(p),
      commit(p),
      read(p),
      answer(p),
      stop(p),
      s' = s
    }
  }

  // No answer has an event that the Cell lost.
  val truthful = s.honest
  // Once the database accepts an epoch, the tables of the others are final.
  val settled = names.forall(n =>
    s.closed.tables.get(n) != none and s.closed.tables.get(n).epoch != s.accepts implies s.tables.get(n) == s.closed.tables.get(n))
  // Nor does a generation of another epoch become public.
  val withheld = s.public.exclude(s.closed.public).forall(n => s.tables.get(n).epoch == s.accepts)
  // Only a later epoch of the same history follows the operator's choice.
  val obeyed = s.chosen == -1 or s.accepts == s.chosen or s.chosen.in(s.past.get(s.accepts))
  val safety = truthful and settled and withheld and obeyed
}
