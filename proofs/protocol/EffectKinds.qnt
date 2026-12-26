// A handler sends a command of its own App for an event, and another release
// sends a request to another application under the same effect name. Either of
// them can come first, since a release can be taken back.
//
// "command" decides in the Cell of the event, in one transaction. "remote" first
// records its request there and sends it afterwards. Both begin at one place
// that belongs to the effect. Whoever takes it first has the effect. The other
// one finds that out in the transaction in which it would begin, and takes over:
// it returns the outcome of the command, or finishes the recorded request.
//
// A process holds a grant and can lose it at any time. It can still commit a
// command, or send a request that was recorded. Recording needs the grant.
//
// Assumes that the destination never decides a request a second time.
module EffectKinds {
  pure val fault = "normal"

  type State = { place: str, runs: int, sent: bool, decided: bool, recorded: bool, grant: str, passed: bool,
    step: str -> str, tookCommand: bool, tookRequest: bool }
  var s: State

  pure val releases = Set("command", "remote")

  action init = s' = { place: "none", runs: 0, sent: false, decided: false, recorded: false, grant: "none", passed: false,
    step: releases.mapBy(_ => "idle"), tookCommand: false, tookRequest: false }

  action grant(r: str): bool = all {
    not(s.passed), s.grant != r,
    s' = { ...s, grant: r, step: s.step.set(r, "handler") }
  }
  action expire = all { s.grant != "none", not(s.passed), s' = { ...s, grant: "none" } }

  // What a release finds at the place of the effect. Without the shared place,
  // each one sees only what its own kind left.
  def found(r: str): str =
    if (fault == "blind" and r == "command" and s.place == "remote") "none"
    else if (fault == "separate" and r == "remote" and s.place == "command") "none"
    else s.place

  // The command is decided after an earlier read. The commit looks again.
  action read = all {
    s.step.get("command") == "handler",
    s' = { ...s, step: s.step.set("command", if (found("command") == "none") "free" else "found") }
  }
  action commit = all {
    s.step.get("command") == "free",
    if (found("command") == "none" or fault == "race")
      s' = { ...s, place: "command", runs: s.runs + 1, step: s.step.set("command", "done") }
    else s' = { ...s, step: s.step.set("command", "found") }
  }
  action take = all {
    s.step.get("command") == "found",
    if (s.place == "remote")
      s' = { ...s, step: s.step.set("command", if (s.recorded) "done" else "deliver"), tookRequest: true }
    else s' = { ...s, step: s.step.set("command", "done") }
  }

  // The request is recorded in one transaction with the look at the place.
  action begin = all {
    s.step.get("remote") == "handler", s.grant == "remote",
    if (found("remote") == "command")
      s' = { ...s, step: s.step.set("remote", "done"), tookCommand: true }
    else s' = { ...s, place: "remote", step: s.step.set("remote", if (s.recorded) "done" else "deliver") }
  }

  // Either release sends and confirms the recorded request.
  action send(r: str): bool = all { s.step.get(r) == "deliver", s' = { ...s, sent: true } }
  action arrive = all { s.sent, s' = { ...s, decided: true } }
  action confirm(r: str): bool = all {
    s.step.get(r) == "deliver", s.grant == r, s.decided,
    s' = { ...s, recorded: true, step: s.step.set(r, "done") }
  }

  action pass(r: str): bool = all {
    s.grant == r, s.step.get(r) == "done",
    s.place != "remote" or s.recorded or fault == "drop",
    s' = { ...s, passed: true }
  }
  // The handler of a release that found the request returns before it is sent.
  action leave = all { fault == "drop", s.step.get("command") == "deliver", s' = { ...s, step: s.step.set("command", "done") } }

  action step = any {
    { nondet r = releases.oneOf()
      any { grant(r), send(r), confirm(r), pass(r) } },
    read, commit, take, begin, arrive, expire, leave, s' = s
  }

  // The effect happens once, as a command or as a request.
  val once = s.runs + (if (s.decided) 1 else 0) <= 1
  // An event is done only when somebody knows what its effect did.
  val settled = s.passed implies (s.runs == 1 or s.recorded)
  // These faults show that each release takes over what the other one began.
  val command = fault == "command" implies not(s.tookCommand and s.passed)
  val request = fault == "request" implies not(s.tookRequest and s.passed)
  val safety = once and settled and command and request
}
