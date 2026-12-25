// A1 creates an order, A2 cancels it.
// A handler already started for A1 can still commit after its lease expires.
// Cell, application DB and non-rollback ledger are separate resources.
// The one backup predates both writes. Restoring both databases destroys
// correlated evidence, not the ledger. The same generation can reopen only
// with adequate evidence. A rebuild under a new ID is a different protocol.
module ViewSkip {
  type State = {
    cell: str, db: str, ledger: str, open: bool, cancelled: bool,
    phase: str, old: bool, omitted: bool, fault: str
  }
  var s: State
  pure def initial(f) = {
    cell: "waiting", db: "empty", ledger: "none",
    open: false, cancelled: false, phase: "live", old: true,
    omitted: false, fault: f
  }
  action init = s' = initial("ok")
  // The old worker checks only for an Applied receipt.
  action initFaultLate = s' = initial("late")
  // Let the Cell skip before the DB outcome is known.
  action initFaultOrder = s' = initial("order")
  // Advance after a DB write but before logging its outcome.
  action initFaultOutcome = s' = initial("outcome")
  // Use only the matching local backups when reopening.
  action initFaultReopen = s' = initial("reopen")
  // Prepare the ledger only after committing the application ban.
  action initFaultIntent = s' = initial("intent")
  // Treat a ledger result as if it also restored the missing DB write.
  action initFaultReceipt = s' = initial("receipt")

  val online = s.phase.in(Set("live", "reopened", "fresh"))
  // An old batch can commit both A1 and A2. A normal fresh A1 can
  // run only before the operator freezes the failure in the Cell.
  action create(batch) = all {
    online, s.old or s.cell == "waiting",
    s.db == "empty" or (s.old and s.db == "Omitted" and s.fault == "late"),
    s' = s.with("db", "Applied").with("open", not(batch))
          .with("cancelled", batch or s.cancelled).with("old", false)
  }
  action ackApplied = all {
    online, s.db == "Applied", s.cell == "waiting",
    s' = s.with("cell", "passed")
  }
  action prepare = all {
    online, s.cell == "waiting", s.ledger == "none",
    s' = s.with("cell", "frozen")
  }
  action logIntent = all {
    online, s.cell == "frozen", s.ledger == "none",
    s' = s.with("ledger", "pending")
  }
  action omit = all {
    online, s.cell == "frozen", s.db == "empty",
    s.ledger == "pending" or s.fault == "intent",
    s' = s.with("db", "Omitted").with("omitted", true)
  }
  action logResult = all {
    online, s.ledger == "pending", s.db != "empty",
    s' = s.with("ledger", s.db)
  }
  action settle = all {
    online, s.cell == "frozen",
    s.ledger.in(Set("Applied", "Omitted")) or s.fault == "order" or
      (s.fault == "outcome" and s.ledger == "pending" and s.db != "empty"),
    s' = s.with("cell", "passed")
  }
  action cancel = all {
    online, s.cell == "passed",
    s' = s.with("cancelled", true).with("open", false)
  }
  // The usage of old credentials is fenced during the recovery.
  // omitted is ghost history: the protocol cannot read it.
  action restore = all {
    s.phase == "live", s' = initial(s.fault).with("phase", "isolated")
      .with("ledger", s.ledger).with("old", false).with("omitted", s.omitted)
  }
  action reinstate = all {
    s.phase == "isolated", s.ledger == "Omitted",
    s' = s.with("db", "Omitted").with("phase", "dbRestored")
  }
  action recoverCell = all {
    s.phase == "dbRestored",
    s' = s.with("cell", "frozen").with("phase", "reopened")
  }
  action resume = all {
    s.phase == "isolated",
    s.ledger == "none" or s.fault == "reopen" or
      (s.ledger == "Applied" and s.fault == "receipt"),
    s' = s.with("phase", if (s.ledger == "none") "fresh" else "reopened")
          .with("cell", if (s.fault == "receipt" and s.ledger == "Applied") "passed" else "waiting")
  }
  action step = any {
    create(false), create(true), ackApplied, prepare, logIntent, omit,
    logResult, settle, cancel, restore, reinstate, recoverCell, resume, s' = s
  }

  val safety = and {
    s.cancelled implies not(s.open),
    s.cell == "passed" implies (s.db != "empty" and s.ledger != "pending"),
    s.omitted implies s.db != "Applied",
    (online and s.omitted) implies s.db == "Omitted",
    s.phase == "reopened" implies not(s.ledger.in(Set("Applied", "pending"))),
    s.open implies s.db == "Applied"
  }
  val noWitness = not(s.phase == "reopened" and s.ledger == "Omitted"
                     and s.cell == "passed" and s.cancelled)

  run resurrectionTest = initFaultLate.then(prepare).then(logIntent).then(omit)
    .then(logResult).then(settle).then(cancel).then(create(false))
    .expect(s.cancelled and s.open and not(safety))
  run oldBatchTest = init.then(prepare).then(logIntent).then(create(true))
    .then(logResult).then(settle).expect(safety and s.cancelled and s.ledger == "Applied")
}
