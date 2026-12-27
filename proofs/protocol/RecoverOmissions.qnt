// One ledger record and a rollback. A surviving generation needs its
// original evidence. An empty replacement rebuilds from retained events,
// choosing exclusion for old omissions.
// The restored contract of the public generation names the ledger. A release
// can come with another, empty one. A generation that registered before the
// public one had a ledger can have another one too, and must never replace it.
// It is the stray one here.
// A backup from before the contract named a ledger is not modeled.
module RecoverOmissions {
  pure val fault = "normal"
  type State = {
    waiting: bool, same: bool, ledger: str, before: str, result: str,
    stage: int, updated: bool, marked: bool, old: bool, pinned: bool,
    other: bool, stray: bool, public: bool
  }
  var s: State
  action init = {
    nondet waiting = Set(true, false).oneOf()
    nondet same = Set(true, false).oneOf()
    nondet old = Set(true, false).oneOf()
    nondet outcome = Set("applied", "omitted", "?").oneOf()
    nondet row = Set("", "applied", "omitted").oneOf()
    nondet other = Set(true, false).oneOf()
    nondet stray = Set(true, false).oneOf()
    s' = { waiting: waiting, same: same, ledger: outcome, before: row,
      result: row, stage: 0, old: old, pinned: true, updated: false, marked: false,
      other: other, stray: stray, public: false }
  }

  action step = any {
    // The backup can still pin a completed operation. Only the original
    // decision lets a new epoch release it. Live operators finish their own.
    all { s.pinned, s.old or fault == "live", s.ledger != "?" or fault == "uncertain",
      s' = { ...s, pinned: false } },
    // Recovery holds the application authority. An uncertain commit
    // can be repeated before the Cell admits any new delivery.
    all { s.stage == 0, not(s.other),
      s.ledger != "?" or fault == "unknown",
      s.ledger != "omitted" or s.before != "applied" or fault == "conflict",
      s.ledger != "applied" or not(s.same) or s.before == "applied" or fault == "missing",
      s' = { ...s, stage: 1,
        result: if (s.ledger == "omitted" and fault != "drop") "omitted"
          else if (s.ledger == "applied" and fault == "copy") "applied"
          else s.before }
    },
    // An empty ledger has no decision to refuse or to restore.
    all { s.stage == 0, s.other, fault == "swap", s' = { ...s, stage: 1 } },
    all { s.stage == 0, s' = { ...s, other: not(s.other) } },
    all { s.stage == 1 or (s.stage == 0 and fault == "early"),
      not(s.waiting) or s.result != "omitted" or fault == "waiting",
      // Registration records the omission in the Cell before a dependent
      // that starts before the event can be admitted.
      s' = { ...s, stage: 2, marked: s.result == "omitted" and fault != "unmarked" } },
    all { s.stage == 2,
      not(s.old and s.pinned) or fault == "stuck",
      val update = s.result == ""
      s' = { ...s, stage: 3, updated: update,
        result: if (update) "applied" else s.result }
    },
    all { s.stage == 3, not(s.stray) or fault == "publish", s' = { ...s, public: true } },
    s' = s
  }
  val known = s.stage > 0 implies s.ledger != "?"
  val kept = s.stage >= 2 and s.ledger == "omitted" implies
    s.result == "omitted" and not(s.updated)
  val truthful = s.result == "applied" implies s.before == "applied" or s.updated
  val consistent = s.stage > 0 and s.ledger == "omitted" implies s.before != "applied"
  val complete = s.stage > 0 and s.same and s.ledger == "applied" implies s.before == "applied"
  val guarded = s.stage >= 2 and s.result == "omitted" implies s.marked
  val reachable = s.stage >= 2 and s.marked implies not(s.waiting)
  val live = not(s.old) implies s.pinned
  val decided = not(s.pinned) implies s.ledger != "?"
  val released = s.stage == 3 and s.old implies not(s.pinned)
  val followed = s.public implies not(s.stray)
  val safety = known and kept and truthful and consistent and complete and guarded and reachable and live and decided and released and followed
}
