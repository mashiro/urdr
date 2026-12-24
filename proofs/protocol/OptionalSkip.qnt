// One failed event in an Action. A second handler for the same event may
// be required. A skip may come from the operator or the retry deadline.
// The lane serializes the skip, new attempts and the grant that consumes
// the mark. Restore and the external ledger are outside this model.
module OptionalSkip {
  pure val fault = "normal"
  type State = {
    required: bool, grant: int, send: str, skipped: bool, passed: bool,
    history: bool, late: bool
  }
  var s: State
  action init = {
    nondet required = Set(true, false).oneOf()
    s' = { required: required, grant: 1, send: "none", skipped: false,
      passed: false, history: false, late: false }
  }
  action step = any {
    all { s.grant > 0, s.send == "none",
      not(s.skipped) or fault == "again",
      s' = { ...s, send: "pending", late: s.skipped } },
    all { s.send == "pending", s' = { ...s, send: "done" } },
    all { not(s.skipped), not(s.required) or fault == "mixed",
      s.send != "pending" or fault == "pending",
      s' = { ...s, grant: if (fault == "grant") 1 else 0,
        skipped: true, history: fault != "history" } },
    all { s.skipped, not(s.passed), s.grant == 0,
      s' = { ...s, grant: 2 } },
    all { s.grant == 2, s' = { ...s, passed: true, grant: 0 } },
    s' = s
  }
  val optional = s.skipped implies not(s.required)
  val resolved = s.skipped implies s.send != "pending"
  val revoked = s.skipped implies s.grant != 1
  val recorded = s.skipped == s.history
  val closed = not(s.late)
  val safety = optional and resolved and revoked and recorded and closed
}
