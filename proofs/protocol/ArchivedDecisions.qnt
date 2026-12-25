// The Action has a pending send. An independent archive can keep a copy
// of a destination decision before the live server forgets it. A copy for
// another input can exist even if this request never reached the server.
// EffectAttempts checks the stop, attempt and grant at commit time.
module ArchivedDecisions {
  pure val fault = "normal"
  type State = {
    outcome: int, archived: bool, expired: bool, recorded: int,
    anonymous: bool, foreign: bool, premature: bool
  }
  var s: State
  action init = s' = {
    outcome: 0, archived: false, expired: false, recorded: 0,
    anonymous: false, foreign: false, premature: false
  }
  action step = any {
    all { not(s.expired), s.outcome == 0,
      nondet answer = Set(1, 2).oneOf()
      s' = { ...s, outcome: answer } },
    all { not(s.expired), s.outcome != 0, s' = { ...s, archived: true } },
    all { s' = { ...s, expired: true } },
    {
      nondet actor = Set(false, true).oneOf()
      nondet matches = Set(false, true).oneOf()
      nondet owner = Set(false, true).oneOf()
      all {
        s.recorded == 0,
        s.expired or fault == "early",
        actor or fault == "actor",
        owner or fault == "owner",
        matches or fault == "input",
        s.archived or not(matches) or fault == "absent",
        s' = { ...s,
          recorded: if (matches and s.archived) s.outcome else 2,
          anonymous: not(actor), foreign: not(owner and matches), premature: not(s.expired) }
      }
    },
    s' = s
  }
  val confirmed = s.recorded == 0 or (s.archived and s.recorded == s.outcome)
  val identified = not(s.anonymous)
  val bound = not(s.foreign)
  val expired = not(s.premature)
  val safety = confirmed and identified and bound and expired
}
