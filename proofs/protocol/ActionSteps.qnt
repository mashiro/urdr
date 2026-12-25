// Two workers can compute differently for the same processing ID and
// event. Grant 2 may belong to a different group after a handoff.
// A lost Ack can leave a recorded result for the startup sweep.
module ActionSteps {
  pure val fault = "normal"
  type State = {
    grant: int, first: int, choice: int, passed: bool, stale: bool
  }
  var s: State
  action init = s' = { grant: 1, first: 0, choice: 0, passed: false, stale: false }
  action write = {
    nondet worker = Set(1, 2).oneOf()
    nondet value = Set(1, 2).oneOf()
    all {
      worker == s.grant or fault == "stale",
      s.choice == 0 or fault == "overwrite",
      s' = { ...s, first: if (s.first == 0) value else s.first, choice: value,
        stale: s.stale or worker != s.grant }
    }
  }
  action step = any {
    write,
    all { s.grant == 1,
      s' = { ...s, grant: 2, choice: if (fault == "rename") 0 else s.choice } },
    all { s.choice != 0, s' = { ...s, passed: true, grant: 0 } },
    all { s.passed or fault == "early", s' = { ...s, choice: 0 } },
    s' = s
  }
  val fenced = not(s.stale)
  val stable = s.choice == 0 or s.choice == s.first
  val kept = not(s.passed) implies s.first == s.choice
  val safety = fenced and stable and kept
}
