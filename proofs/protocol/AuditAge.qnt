// The mark that the log audit of one Cell leaves, and what monitoring says of
// it. A success is valid for two ticks of one clock. Damage stops the Cell until
// a restore starts another epoch. What an audit finds is outside this model.
module AuditAge {
  pure val fault = "normal"
  pure val last = 5
  pure val lifetime = 2
  pure val halted = -1
  type State = { now: int, until: int, succeeded: int, damaged: bool }
  var s: State

  // What monitoring reads from the mark.
  pure def report(now: int, until: int): str =
    if (until == halted and fault != "age") "damaged"
    else if (until == 0) "pending"
    else if (now < until or fault == "expiry" and until > 0) "fresh"
    else "stale"

  action init = s' = { now: 1, until: 0, succeeded: 0, damaged: false }
  action step = any {
    all { s.now < last, s' = { ...s, now: s.now + 1 } },
    all { not(s.damaged) or fault == "renewal",
      s' = { ...s, until: s.now + lifetime, succeeded: s.now } },
    s' = { ...s, until: halted, damaged: true },
    // A restore.
    s' = { ...s, until: 0, succeeded: 0, damaged: false },
    s' = s,
  }
  val now = report(s.now, s.until)
  val damage = (now == "damaged") == s.damaged
  val age = s.damaged or
    (now == "fresh") == (s.succeeded > 0 and s.now < s.succeeded + lifetime) and
    (now == "pending") == (s.succeeded == 0)
  val safety = damage and age
}
