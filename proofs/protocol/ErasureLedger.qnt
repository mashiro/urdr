// An erasure with a record outside every backup. The Cell and the application's
// database are restored, each from a backup that can come from any earlier
// time, and the record says what happened since. One operation, one stream.
module ErasureLedger {
  // The checker replaces this line to inject a fault.
  pure val fault = "normal"

  // stage is the one of the operation in the Cell, and "erased" when the events
  // are gone. rows says whether the tables of the View have the stream.
  type Stores = { stage: str, rows: bool }

  type State = {
    now: Stores,
    backup: Stores,
    ledger: str,
    // Processes run. A restore stops them until somebody resumes.
    online: bool,
    // The View has taken in the erasures since the last restore of the Cell.
    applied: bool,
    restores: int,
    // What happened, whatever a restore brings back.
    wiped: bool,
    reported: str
  }
  var s: State

  action init = s' = {
    now: { stage: "none", rows: true }, backup: { stage: "none", rows: true },
    ledger: "none", online: true, applied: true, restores: 0, wiped: false, reported: "none"
  }

  action cell(from, after) = all {
    s.online,
    s.now.stage == from,
    s' = { ...s, now: { ...s.now, stage: after } }
  }

  action begin = cell("none", "preparing")

  action record = all {
    s.online, s.now.stage == "preparing", s.ledger == "none",
    s' = { ...s, ledger: "preparing" }
  }

  action decide = all { s.ledger == "preparing" or fault == "unrecorded", cell("preparing", "decided") }

  action confirm = all {
    s.online, s.now.stage == "decided", s.ledger == "preparing",
    s' = { ...s, ledger: "erase" }
  }

  action wipe = all {
    s.online, s.now.stage == "decided",
    s.ledger == "erase" or fault == "unconfirmed" or fault == "unrecorded",
    s' = { ...s, now: { ...s.now, rows: false }, wiped: true }
  }

  action finish = all {
    s.online, s.now.stage == "decided", not(s.now.rows),
    s' = { ...s, now: { ...s.now, stage: "erased" }, reported: "erased" }
  }

  action abort = cell("preparing", "aborting")

  action recordAbort = all {
    s.online, s.now.stage == "aborting", s.ledger == "none" or s.ledger == "preparing",
    s' = { ...s, ledger: "aborted" }
  }

  action release = all {
    s.online, s.now.stage == "aborting",
    s.ledger == "aborted" or fault == "released",
    s' = { ...s, now: { ...s.now, stage: "aborted" }, reported: "aborted" }
  }

  action save = s' = { ...s, backup: s.now }

  // The application's database can stay as it is, or be the only one that comes
  // back. The Cell does not notice the latter, and an operator has to apply the
  // erasures again.
  action restore = all {
    s.restores < 2,
    any {
      s' = { ...s, now: s.backup, online: false, applied: false, restores: s.restores + 1 },
      s' = { ...s, now: { ...s.now, stage: s.backup.stage }, online: false, applied: false, restores: s.restores + 1 },
      all { s.online, s' = { ...s, now: { ...s.now, rows: s.backup.rows }, applied: false, restores: s.restores + 1 } }
    }
  }

  // The record wins over what the backup has. A decision that the Cell still
  // has completes the record. Otherwise somebody has to look for evidence.
  action reconcile = all {
    not(s.online),
    any {
      all { s.ledger == "erase", s.now.stage != "erased", s' = { ...s, now: { ...s.now, stage: "erased" } } },
      all { s.ledger == "aborted", s.now.stage != "aborted", s' = { ...s, now: { ...s.now, stage: "aborted" } } },
      all { s.ledger == "preparing", s.now.stage == "decided", s' = { ...s, ledger: "erase" } },
      // Nothing was erased, or the record would say so. Both answers are safe.
      all { s.ledger == "preparing", s.now.stage != "decided", any { s' = { ...s, ledger: "erase" }, s' = { ...s, ledger: "aborted" } } }
    }
  }

  val reconciled = or {
    s.ledger == "none",
    s.ledger == "erase" and s.now.stage == "erased",
    s.ledger == "aborted" and s.now.stage == "aborted"
  }

  action resume = all {
    not(s.online),
    reconciled or fault == "resumed" or fault == "pending" and s.ledger == "preparing",
    s' = { ...s, online: true }
  }

  // The View does not serve before it has taken in the erasures.
  action take = all {
    s.online, not(s.applied),
    s' = { ...s, applied: true, now: { ...s.now, rows: s.now.rows and (s.ledger != "erase" or fault == "served") } }
  }

  action step = any {
    begin, record, decide, confirm, wipe, finish, abort, recordAbort, release, save, restore, reconcile, resume, take, s' = s
  }

  // Once something was erased, no stream comes back for commands and readers.
  val gone = and {
    (s.online and s.wiped) implies s.now.stage.in(Set("decided", "erased")),
    (s.online and s.applied and s.now.stage == "erased") implies not(s.now.rows)
  }
  // The operation has the end that the operator was told.
  val told = and {
    s.reported == "erased" implies s.ledger == "erase",
    s.reported == "aborted" implies s.ledger != "erase"
  }
  // Nobody can use the stream while it is unknown how the operation ended.
  val known = (s.online and s.ledger == "preparing") implies s.now.stage != "none"
  val safety = gone and told and known
}
