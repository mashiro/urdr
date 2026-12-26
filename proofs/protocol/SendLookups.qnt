// A RemoteCommand has recorded an attempt whose outcome is unknown, and the event
// is handled again. The destination can still be down. Only a lookup that it
// answers without a decision permits the next attempt.
module SendLookups {
  pure val fault = "normal"
  type State = { reply: str, stage: str }
  var s: State
  action init = {
    nondet reply = Set("down", "accepted", "missing").oneOf()
    s' = { reply: reply, stage: "lookup" }
  }
  action step = any {
    all {
      s.stage == "lookup",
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
