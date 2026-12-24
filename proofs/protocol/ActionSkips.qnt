// One retained event and one processing ID. A rollback loses all Cell
// records for the skip. A new owner also processes the event with a new ID.
// The ledger survives. The committed bit remembers what really happened.
module ActionSkips {
  pure val fault = "normal"
  type State = {
    prepared: bool, committed: bool, confirmed: bool, passed: bool,
    restored: bool, downgrade: bool, started: bool, delivered: bool, sent: bool, other: bool
  }
  var s: State
  action init = s' = {
    prepared: false, committed: false, confirmed: false, passed: false,
    restored: false, downgrade: false, started: false, delivered: false, sent: false, other: false
  }

  action step = any {
    all { not(s.restored), not(s.passed), not(s.prepared),
      s' = { ...s, prepared: true } },
    // A grant can finish before the operator obtains the failure.
    all { not(s.restored), not(s.passed), s' = { ...s, passed: true } },
    all { not(s.restored), not(s.passed), not(s.committed),
      s.prepared or fault == "blind",
      s' = { ...s, committed: true } },
    // Only the original Cell can attest to the decision in this model.
    all { not(s.restored), s.prepared, s.committed or fault == "early",
      s' = { ...s, confirmed: true } },
    all { not(s.restored), s' = { ...s, restored: true, passed: false } },
    // Neither a replacement nor a split can turn off durable skips.
    all { fault == "downgrade", not(s.started), s.confirmed,
      s' = { ...s, downgrade: true } },
    all { s.restored, not(s.started),
      not(s.prepared) or s.confirmed or fault == "unknown",
      s' = { ...s, started: true } },
    all { s.started, not(s.delivered),
      s' = { ...s, delivered: true, sent: not(s.confirmed) or s.downgrade or fault == "move",
        other: not(s.confirmed) or fault != "all" } },
    s' = s
  }

  val intent = s.committed implies s.prepared
  val truthful = s.confirmed implies s.committed
  val known = s.started implies (not(s.prepared) or s.confirmed)
  val prohibited = not(s.sent and s.committed)
  val scoped = s.delivered implies s.other
  val safety = intent and truthful and known and prohibited and scoped
}
