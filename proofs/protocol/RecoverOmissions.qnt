// One ledger record and a rollback. A surviving generation needs its
// original evidence. An empty replacement rebuilds from retained events,
// choosing exclusion for old omissions. Erasure takes precedence.
module RecoverOmissions {
  pure val fault = "normal"
  type State = {
    waiting: bool, erased: bool, same: bool, ledger: str, before: str, result: str,
    stage: int, updated: bool, marked: bool
  }
  var s: State
  action init = {
    nondet waiting = Set(true, false).oneOf()
    nondet erased = Set(true, false).oneOf()
    nondet same = Set(true, false).oneOf()
    nondet outcome = Set("applied", "omitted", "?").oneOf()
    nondet row = Set("", "applied", "omitted").oneOf()
    s' = { waiting: waiting, erased: erased, same: same, ledger: outcome, before: row,
      result: row, stage: 0, updated: false, marked: false }
  }

  action step = any {
    // Recovery holds the application authority. An uncertain commit
    // can be repeated before the Cell admits any new delivery.
    all { s.stage == 0,
      s.erased or s.ledger != "?" or fault == "unknown",
      s.erased or s.ledger != "omitted" or s.before != "applied" or fault == "conflict",
      s.erased or s.ledger != "applied" or not(s.same) or s.before == "applied" or fault == "missing",
      s' = { ...s, stage: 1,
        result: if (s.erased and fault != "erase") s.before
          else if (s.ledger == "omitted" and fault != "drop") "omitted"
          else if (s.ledger == "applied" and fault == "copy") "applied"
          else s.before }
    },
    all { s.stage == 1 or (s.stage == 0 and fault == "early"),
      not(s.waiting) or s.erased or s.result != "omitted" or fault == "waiting",
      // Registration records the omission in the Cell before a dependent
      // that starts before the event can be admitted.
      s' = { ...s, stage: 2, marked: not(s.erased) and s.result == "omitted" and fault != "unmarked" } },
    all { s.stage == 2,
      val update = not(s.erased) and s.result == ""
      s' = { ...s, stage: 3, updated: update,
        result: if (update) "applied" else s.result }
    },
    s' = s
  }
  val known = s.stage > 0 and not(s.erased) implies s.ledger != "?"
  val kept = s.stage >= 2 and not(s.erased) and s.ledger == "omitted" implies
    s.result == "omitted" and not(s.updated)
  val truthful = s.result == "applied" implies s.before == "applied" or s.updated
  val consistent = s.stage > 0 and not(s.erased) and s.ledger == "omitted" implies s.before != "applied"
  val complete = s.stage > 0 and s.same and not(s.erased) and s.ledger == "applied" implies s.before == "applied"
  val absent = s.erased implies s.result == s.before and not(s.updated)
  val guarded = s.stage >= 2 and not(s.erased) and s.result == "omitted" implies s.marked
  val reachable = s.stage >= 2 and s.marked implies not(s.waiting)
  val safety = known and kept and truthful and consistent and complete and absent and guarded and reachable
}
