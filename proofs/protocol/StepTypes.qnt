// A release recorded a step for an event and stopped. Another one reads the
// result of the step as another type, so it fails until the application is
// mended. Its Action gives up on an event that has failed for a while, and the
// call that the step makes can fail by itself too.
module StepTypes {
  pure val fault = "normal"
  // failed counts the failures in a row that are of the event itself, and aged
  // the ones that the Cell counts for giving up.
  type State = { release: str, recorded: str, failed: int, aged: int, end: str, runs: int, misread: bool }
  var s: State
  pure val limit = 2
  pure def reads(release: str): str = if (release == "wrong") "another" else "former"
  action init = s' = { release: "former", recorded: "none", failed: 0, aged: 0, end: "open", runs: 0, misread: false }
  // handle runs the handler of the current release. It stops after the step, fails
  // for a reason of its own, or finishes.
  action handle = all {
    s.end == "open",
    val other = s.recorded != "none" and s.recorded != reads(s.release)
    if (other and fault != "misread" and fault != "again") any {
      all { fault != "passed", s' = { ...s, failed: 0,
        aged: if (fault == "counted") s.aged + 1 else 0 } },
      all { fault == "passed", s' = { ...s, end: "dropped" } }
    } else any {
      s' = { ...s, end: "done", misread: other and fault == "misread",
        recorded: if (s.recorded == "none" or other) reads(s.release) else s.recorded,
        runs: if (s.recorded == "none" or fault == "again" and other) s.runs + 1 else s.runs },
      s' = { ...s, failed: s.failed + 1, aged: s.aged + 1,
        recorded: if (s.recorded == "none") reads(s.release) else s.recorded,
        runs: if (s.recorded == "none") s.runs + 1 else s.runs }
    }
  }
  action giveUp = all { s.end == "open", s.aged >= limit, s' = { ...s, end: "dropped" } }
  action deploy = {
    nondet release = Set("former", "wrong").oneOf()
    s' = { ...s, release: release }
  }
  action step = any { all { s.aged < limit, handle }, giveUp, deploy, s' = s }
  val once = s.runs <= 1
  val kept = s.end == "dropped" implies s.failed >= limit
  val right = not(s.misread)
  val safety = once and kept and right
}
