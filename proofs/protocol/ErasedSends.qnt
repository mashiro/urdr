// An Action sends for an event of a stream that is erased or deleted. The erasure
// may miss the Action, so it does not wait until the event is handled. It reads
// first and commits later, and the worker holds its grant all the time.
module ErasedSends {
  pure val fault = "normal"
  // seen is what the erasure has read of the send, or "no" while it reads
  // nothing. A send that starts after that conflicts with its commit.
  type State = { send: str, seen: str, erased: bool, open: bool, late: bool }
  var s: State
  action init = s' = { send: "none", seen: "no", erased: false, open: false, late: false }
  action step = any {
    all { s.send == "none", not(s.erased) or fault == "late",
      s' = { ...s, send: "pending", late: s.erased } },
    all { s.send == "pending", s' = { ...s, send: "decided" } },
    all { s.seen == "no", not(s.erased), s' = { ...s, seen: s.send } },
    all { s.seen != "no",
      s' =
        if (s.seen == "pending" and fault != "ignore") { ...s, seen: "no" }
        else if (s.seen == "none" and s.send != "none" and fault != "race") { ...s, seen: "no" }
        else { ...s, seen: "no", erased: true, open: s.send == "pending" } },
    s' = s
  }
  val resolved = not(s.open)
  val closed = not(s.late)
  val safety = resolved and closed
}
