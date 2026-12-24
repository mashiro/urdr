// One Cell, one registered DB, one aggregate.
// A's required Action needs an Applied receipt. B has an outstanding
// dependency on the old published aggregate. We take the drain branch,
// not dependency migration. The initial backup includes B and A.
// A confirmed erase in the external ledger is sufficient for erasure,
// never for inferring delivery after a restore. If B's obligation cannot
// be reconciled the aggregate stays offline even after erasing A.
module Erase {
  type State = {
    cell: str, ledger: str, db: str, a: bool, b: bool,
    applied: bool, archive: bool, history: bool, chunk: bool,
    decided: bool, generation: int, cached: int, published: int, wiped: bool,
    unresolved: bool, mode: str, fault: str
  }
  var s: State
  pure def start(f) = {
    cell: "serving", ledger: "empty", db: "active", a: false, b: false,
    applied: false, archive: true, history: true, chunk: true,
    decided: false, generation: 0, cached: -1, published: 0, wiped: false,
    unresolved: false, mode: "live", fault: f
  }
  action init = s' = start("ok")
  action initFaultPrerequisite = s' = start("early")
  action initFaultOtherOrder = s' = start("onlyA")
  action initFaultLedger = s' = start("noIntent")
  action initFaultPending = s' = start("pending")
  action initFaultArchive = s' = start("archive")
  action initFaultDelayed = s' = start("staleWrite")
  action initFaultPublication = s' = start("stalePublish")
  action initFaultFinish = s' = start("finish")

  val online = s.mode.in(Set("live", "resumed"))
  val canDrain = online and s.cell.in(Set("serving", "preparing", "aborted")) and s.db == "active"
  action apply = all { canDrain, s' = s.with("applied", true) }
  action ackA = all { canDrain, s.applied, s' = s.with("a", true) }
  action ackB = all { canDrain, s' = s.with("b", true) }
  action prepare = all {
    online, s.cell == "serving", s' = s.with("cell", "preparing")
  }
  action logIntent = all {
    online, s.cell == "preparing", s.a, s.b or s.fault == "onlyA",
    s.ledger == "empty", s' = s.with("ledger", "pending")
  }
  action abort = all {
    online, s.cell == "preparing", s' = s.with("cell", "aborting")
  }
  action logAbort = all {
    online, s.cell == "aborting", s.ledger == "pending",
    s' = s.with("ledger", "aborted")
  }
  action unlock = all {
    online, s.cell == "aborting", s.ledger != "pending",
    s' = s.with("cell", "aborted")
  }
  // The ledger is independent. A crash can happen on either side of
  // the irreversible Cell commit. decided records the historical fact.
  action decide = all {
    online, s.cell == "preparing", s.a, s.b or s.fault == "onlyA",
    s.ledger == "pending" or s.fault == "noIntent",
    s' = s.with("cell", "committed").with("decided", true)
  }
  action confirm = all {
    online, s.cell == "committed", s.ledger == "pending",
    s' = s.with("ledger", "erase")
  }
  action ban = all {
    s.db == "active",
    (s.cell == "committed" and s.ledger == "erase") or
      (s.cell == "preparing" and s.fault == "early"),
    s' = s.with("db", "banned").with("generation", s.generation + 1).with("published", -1)
  }
  action eraseCurrent = all {
    s.db == "banned", s' = s.with("applied", false).with("wiped", true)
  }
  action eraseOld = all {
    s.db == "banned", s' = s.with("archive", false)
  }
  action certify = all {
    s.db == "banned", not(s.applied), not(s.archive) or s.fault == "archive",
    s' = s.with("db", "clean")
  }
  // Pre-existing DB transactions must check the deletion generation
  // inside the commit that updates a row or moves a public pointer.
  action inspect = all {
    online, s.cell == "serving", s' = s.with("cached", s.generation)
  }
  action delayed = all {
    online, s.cached >= 0, s.cached == s.generation or s.fault == "staleWrite",
    s' = s.with("applied", true)
  }
  action publish = all {
    online, s.cached >= 0, s.cached == s.generation or s.fault == "stalePublish",
    s' = s.with("published", s.cached)
  }
  action tombstone = all {
    s.cell == "committed", s.db == "clean" or s.fault == "finish",
    s' = s.with("cell", "erasing").with("history", false)
  }
  action removeChunk = all {
    s.cell == "erasing", s' = s.with("cell", "done").with("chunk", false)
  }
  // Restore the original backup. Neither the old Cell nor its matching
  // View can prove whether an erase was committed afterwards.
  action restore = all {
    s.mode == "live", s' = { ...start(s.fault), mode: "isolated",
                              ledger: s.ledger, decided: s.decided, unresolved: s.ledger == "pending" }
  }
  action reopen = all {
    s.mode == "isolated",
    s.ledger.in(Set("empty", "aborted")) or (s.ledger == "pending" and s.fault == "pending"),
    s' = s.with("mode", "resumed")
      .with("cell", if (s.ledger == "aborted") "aborted" else "serving")
  }
  action reerase = all {
    s.mode == "isolated", s.ledger == "erase",
    s' = s.with("mode", "offline").with("cell", "committed")
  }
  action step = any {
    apply, ackA, ackB, prepare, logIntent, abort, logAbort, unlock,
    decide, confirm, ban, eraseCurrent, eraseOld, certify, inspect, delayed,
    publish, tombstone, removeChunk, restore, reopen, reerase, s' = s
  }

  val safety = and {
    s.unresolved implies not(online),
    s.wiped implies not(s.applied),
    s.published == -1 or s.published == s.generation,
    (online and s.decided) implies and {
      s.a, s.b, s.cell.in(Set("committed", "erasing", "done"))
    },
    (s.db != "active") implies (s.decided and s.ledger == "erase"),
    (s.db == "clean") implies (not(s.archive) and not(s.applied)),
    (not(s.history)) implies s.db == "clean",
    (s.cell == "done") implies (not(s.chunk) and not(s.history)),
    (online and s.cell == "preparing" and (not(s.a) or not(s.b))) implies canDrain
  }
  val noWitness = not(s.mode == "offline" and s.cell == "done"
    and s.ledger == "erase" and not(s.archive))

  run incompleteRestoreTest = initFaultPending.then(apply).then(ackA).then(ackB)
    .then(prepare).then(logIntent).then(restore).then(reopen)
    .expect(not(s.decided) and not(safety))
  run committedRestoreTest = initFaultPending.then(apply).then(ackA).then(ackB)
    .then(prepare).then(logIntent).then(decide).then(restore).then(reopen)
    .expect(s.decided and not(safety))
}
