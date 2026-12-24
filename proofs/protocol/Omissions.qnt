// One retry can still commit in the application database after losing
// its grant. Every step is durable. A crash or a lost reply leaves the
// same state, so another operator can repeat the operation.
module Omissions {
  pure val fault = "normal"
  type State = {
    cancelled: bool, pin: bool, grant: bool, prepared: bool, app: str,
    ledger: str, history: str, ordinary: bool, prohibited: bool
  }
  var s: State
  action init = s' = { cancelled: false, pin: false, grant: true, prepared: false, app: "",
    ledger: "", history: "", ordinary: false, prohibited: false }

  action step = any {
    // Two callers can both have the reservation. If one cannot find
    // the failure, it closes the operation before releasing the View.
    all { not(s.pin), s.history == "",
      s' = { ...s, cancelled: true } },
    all { not(s.pin), s.history == "", not(s.cancelled) or fault == "retry",
      s' = { ...s, pin: true, grant: fault == "live" } },
    all { s.pin, s' = { ...s, prepared: true } },
    all { s.app == "" or fault == "late",
      s' = { ...s, app: "applied", ordinary: true } },
    all { s.pin, s.prepared or fault == "early",
      s.app == "" or fault == "erase",
      s' = { ...s, app: "omitted", prohibited: true } },
    all { s.pin, s.prepared, s.app != "", s.ledger == "",
      s' = { ...s, ledger: s.app } },
    all { s.pin, s.app != "", s.ledger != "" or fault == "release",
      s' = { ...s, pin: false, history: s.app } },
    s' = s
  }

  val revoked = s.pin implies not(s.grant)
  val intent = s.prohibited implies s.prepared
  val winner = not(s.ordinary and s.prohibited)
  val confirmed = s.history != "" implies (s.history == s.ledger and s.history == s.app)
  val closed = s.cancelled implies (not(s.pin) and s.history == "")
  val safety = closed and revoked and intent and winner and confirmed
}
