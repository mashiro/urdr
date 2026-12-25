// One retained event and one processing ID. A rollback loses all Cell
// records for the skip. A new owner also processes the event with a new ID.
// The ledger survives. The committed bit remembers what really happened.
// The backup holds the contract, which names the ledger. A release can come
// with another, empty ledger, as the next owner or after the restore. A backup
// from before the contract named a ledger cannot refuse it and is not modeled.
module ActionSkips {
  pure val fault = "normal"
  type State = {
    prepared: bool, committed: bool, confirmed: bool, passed: bool, wrong: bool,
    restored: bool, downgrade: bool, swapped: bool, started: bool, delivered: bool, sent: bool, other: bool
  }
  var s: State
  action init = s' = {
    prepared: false, committed: false, confirmed: false, passed: false, wrong: false,
    restored: false, downgrade: false, swapped: false, started: false, delivered: false, sent: false, other: false
  }

  action step = any {
    // A standby process can call the operator API even after registration
    // failed. Swapping callers between steps also models losing ownership.
    all { not(s.restored), not(s.passed), not(s.prepared),
      not(s.swapped) or fault == "standby",
      s' = { ...s, prepared: not(s.swapped), wrong: s.swapped } },
    // A grant can finish before the operator obtains the failure.
    all { not(s.restored), not(s.passed), s' = { ...s, passed: true } },
    all { not(s.restored), not(s.passed), not(s.committed),
      s.prepared or fault == "blind",
      not(s.swapped) or fault == "race",
      s' = { ...s, committed: true, wrong: s.swapped } },
    // Only the original Cell can attest to the decision in this model.
    all { not(s.restored), s.prepared, s.committed or fault == "early",
      not(s.swapped) or fault == "misconfirm",
      s' = { ...s, confirmed: not(s.swapped), wrong: s.swapped } },
    all { not(s.restored), s' = { ...s, restored: true, passed: false } },
    // Neither a replacement nor a split can turn off durable skips.
    all { fault == "downgrade", not(s.started), s.confirmed,
      s' = { ...s, downgrade: true } },
    // The operator can also correct the configuration.
    all { not(s.started), s' = { ...s, swapped: not(s.swapped) } },
    all { s.restored, not(s.started),
      not(s.swapped) or fault == "swap",
      s.swapped or not(s.prepared) or s.confirmed or fault == "unknown",
      s' = { ...s, started: true } },
    all { s.started, not(s.delivered),
      s' = { ...s, delivered: true, sent: not(s.confirmed) or s.downgrade or s.swapped or fault == "move",
        other: not(s.confirmed) or fault != "all" } },
    s' = s
  }

  val intent = s.committed implies s.prepared
  val truthful = s.confirmed implies s.committed
  val known = s.started implies (not(s.prepared) or s.confirmed)
  val prohibited = not(s.sent and s.committed)
  val scoped = s.delivered implies s.other
  val pinned = not(s.wrong)
  val safety = intent and truthful and known and prohibited and scoped and pinned
}
