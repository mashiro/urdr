// A destination failed while an Action was sending. The first call after
// backoff must find out whether the destination answers. Only a successful
// lookup with no decision permits the same fixed command to be sent.
module SendProbe {
  pure val fault = "normal"
  type State = { reply: str, stage: str }
  var s: State
  action init = {
    nondet reply = Set("down", "accepted", "missing").oneOf()
    s' = { reply: reply, stage: "probe" }
  }
  action step = any {
    all {
      s.stage == "probe",
      s' = { ...s, stage:
        if (s.reply == "down" and fault != "failure") "wait"
        else if (s.reply == "accepted" and fault != "repeat") "done"
        else "ready" }
    },
    all { s.stage == "ready", s' = { ...s, stage: "sent" } },
    s' = s
  }
  val answered = s.stage == "sent" implies s.reply != "down"
  val needed = s.stage == "sent" implies s.reply != "accepted"
  val safety = answered and needed
}
