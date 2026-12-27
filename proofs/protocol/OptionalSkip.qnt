// One failed event in an Action. A second handler for the same event may
// be required. A skip may come from the operator or the retry deadline.
// The lane serializes the skip and the grant that consumes the mark. Restore and the external ledger are outside this model.
module OptionalSkip {
  pure val fault = "normal"
  type State = {
    required: bool, grant: int, skipped: bool, passed: bool, history: bool
  }
  var s: State
  action init = {
    nondet required = Set(true, false).oneOf()
    s' = { required: required, grant: 1, skipped: false,
      passed: false, history: false }
  }
  action step = any {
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
  val safety = optional and revoked and known
}
