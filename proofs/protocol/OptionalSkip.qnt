// One failed event in an Action. A second handler for the same event may
// be required. A skip may come from the operator or the retry deadline.
// The lane serializes the skip, the steps that a worker records and the grant
// that consumes the mark. Restore and the external ledger are outside this model.
module OptionalSkip {
  pure val fault = "normal"
  type State = {
    required: bool, grant: int, recorded: bool, skipped: bool, passed: bool,
    history: bool, late: bool
  }
  var s: State
  action init = {
    nondet required = Set(true, false).oneOf()
    s' = { required: required, grant: 1, recorded: false, skipped: false,
      passed: false, history: false, late: false }
  }
  action step = any {
    all { s.grant > 0, not(s.recorded),
      not(s.skipped) or fault == "again",
      s' = { ...s, recorded: true, late: s.skipped } },
    all { not(s.skipped), not(s.required) or fault == "mixed",
      s' = { ...s, grant: if (fault == "grant") 1 else 0,
        skipped: true, history: fault != "history" } },
    all { s.skipped, not(s.passed), s.grant == 0,
      s' = { ...s, grant: 2 } },
    all { s.grant == 2, s' = { ...s, passed: true, grant: 0 } },
    s' = s
  }
  val optional = s.skipped implies not(s.required)
  val revoked = s.skipped implies s.grant != 1
  val known = s.skipped == s.history
  val closed = not(s.late)
  val safety = optional and revoked and known and closed
}
