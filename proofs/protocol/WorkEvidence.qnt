// One retained event. A backup can lack the choice, the last attempt,
// or the decision. External evidence is outside both rollback domains.
module WorkEvidence {
  pure val fault = "normal"
  type State = {
    phase: int, choice: bool, attempt: int, answered: bool,
    branch: bool, starts: int, answer: bool, sent: bool, accepted: bool,
    lost: bool, changed: bool, wrong: bool, erased: bool
  }
  var s: State
  action init = s' = {
    phase: 0, choice: false, attempt: 0, answered: false,
    branch: false, starts: 0, answer: false, sent: false, accepted: false,
    lost: false, changed: false, wrong: false, erased: false
  }

  action work = all {
    s.phase == 0,
    any {
      s' = { ...s, choice: true },
      all { s.choice, s' = { ...s, branch: true } },
      all { s.choice, s.branch or fault == "choice", s.attempt == s.starts, s.attempt < 2,
        not(s.answered), s' = { ...s, attempt: s.attempt + 1 } },
      all { s.attempt > s.starts, s' = { ...s, starts: s.attempt } },
      all { s.attempt > 0, s.starts == s.attempt or fault == "attempt",
        s' = { ...s, sent: true, lost: s.lost or s.attempt > s.starts } },
      all { s.sent, s' = { ...s, accepted: true } },
      all { s.accepted, s.attempt == s.starts, s' = { ...s, answered: true } },
      all { s.answered, s' = { ...s, answer: true } }
    }
  }

  action isolate = {
    nondet keep = Set(0, 1, 2, 3).oneOf()
    nondet erased = Set(true, false).oneOf()
    all {
      s.phase == 0,
      s' = { ...s, phase: 1, erased: erased,
        choice: not(erased) and keep > 0 and s.choice,
        attempt: if (erased or keep < 2) 0 else if (keep == 2) (if (s.attempt > 0) 1 else 0) else s.attempt,
        answered: not(erased) and keep == 3 and s.answered }
    }
  }
  // Only a decision at the original destination can close a lost answer.
  action recover = all {
    s.phase == 1,
    any {
      all { s.accepted, s' = { ...s, answer: true } },
      all { not(s.erased) or fault == "erase",
        s.attempt <= s.starts, s.starts == 0 or s.answer or fault == "unknown",
        s' = { ...s, phase: 2, changed: fault == "epoch",
          choice: s.choice or (s.branch and fault != "omit") } },
      all { s.erased, s' = { ...s, phase: 4 } }
    }
  }
  action finish = all {
    s.phase == 2,
    s' = { ...s, phase: 3, attempt: if (fault == "older") s.attempt else s.starts,
      answered: s.answer, wrong: fault == "conflict" and s.answer }
  }
  action step = any {
    work, isolate, recover, finish,
    all { s.phase == 2, fault == "early", s' = { ...s, phase: 3 } },
    s' = s
  }
  val before = s.attempt > 0 implies s.branch
  val recorded = not(s.lost)
  val known = s.phase == 3 and s.starts > 0 implies s.answer
  val retained = s.phase == 3 and s.branch implies s.choice
  val complete = s.phase == 3 implies (s.attempt == s.starts and s.answered == s.answer)
  val consistent = not(s.wrong)
  val bound = not(s.changed)
  val deleted = s.erased implies (s.phase == 1 or s.phase == 4)
  val safety = before and recorded and known and retained and complete and consistent and bound and deleted
}
