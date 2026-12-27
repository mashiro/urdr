// One change of the emission contract at a time in one Cell.
module RunningOperations {
  pure val fault = "normal"
  pure val last = 3
  type State = {
    now: int, stage: int, begun: int, began: int
  }
  var s: State

  action init = s' = { now: 1, stage: 0, begun: 0, began: 0 }
  action step = any {
    all { s.now < last, s' = { ...s, now: s.now + 1 } },
    // Stage 1 closes, 2 has the cut. A handover goes on to 3, where its groups
    // freeze, and 4, where they are frozen. It returns to 2 when their last
    // worker left something. The end clears the running operation.
    all { s.stage == 0, s' = { ...s, stage: 1, begun: s.now, began: s.now } },
    all { s.stage == 1,
      s' = { ...s, stage: 2, begun: if (fault == "stage") s.now else s.begun } },
    { nondet stop = Set(2, 3, 4).oneOf()
      all { s.stage >= 2, s.stage != stop, s.stage + stop != 6,
        s' = { ...s, stage: stop, begun: if (fault == "stage") s.now else s.begun } } },
    all { s.stage > 0, s' = { ...s, stage: 0, begun: 0, began: 0 } },
    s' = s,
  }
  val dated = s.begun == s.began
  val safety = dated
}
