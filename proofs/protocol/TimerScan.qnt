// A healthy due command on either side of a permanently unreadable row.
// Each scan returns the healthy prefix together with any failure. The
// caller reports that failure and resumes behind the unreadable row.
module TimerScan {
  pure val fault = "normal"
  type State = { round: int, prefix: bool, suffix: bool, reported: bool }
  var s: State
  action init = s' = { round: 0, prefix: false, suffix: false, reported: false }
  action step = any {
    all { s.round == 0, s' = { ...s, round: 1, prefix: fault != "discard", reported: fault != "silent" } },
    all { s.round == 1, s' = { ...s, round: 2, suffix: fault != "restart" } },
    s' = s
  }
  val before = s.round > 0 implies s.prefix
  val after = s.round == 2 implies s.suffix
  val visible = s.round > 0 implies s.reported
  val safety = before and after and visible
}
