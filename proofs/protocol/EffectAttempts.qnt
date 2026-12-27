// One processing ID, event and effect. Two callers can race for each
// attempt. A lost reply leaves the same state as a delivered reply.
// The destination is assumed to deduplicate the fixed request.
// A restore stops the lane and ends its grant. It can also lose the record of
// the send. Once an operator resumes the lane, the event goes on like any other
// one that is delivered again.
module EffectAttempts {
  pure val fault = "normal"

  type State = {
    grant: int, restored: bool, paused: bool, attempt: int, target: int, wins: int,
    verdict: int, first: int, stale: bool, late: bool, changed: bool, thawed: bool, passed: bool
  }
  var s: State
  action init = s' = {
    grant: 1, restored: false, paused: false, attempt: 0, target: 0, wins: 0,
    verdict: 0, first: 0, stale: false, late: false, changed: false, thawed: false, passed: false
  }

  // Zero stands for a lane whose last grant expired or was returned.
  action expire = all { s.grant != 0, s' = { ...s, grant: 0 } }
  action revoke = all { not(s.paused) or fault == "early", s.grant != 2, s' = { ...s, grant: 2 } }

  action restore = all {
    not(s.restored),
    nondet lost = Set(false, true).oneOf()
    s' = if (lost)
      { ...s, restored: true, paused: true, grant: 0, attempt: 0, target: 0, wins: 0, verdict: 0, first: 0, passed: false }
    else { ...s, restored: true, paused: true, grant: 0 }
  }
  action resume = all { s.paused, s' = { ...s, paused: false } }

  // A Cell that refuses the events from before the restore would leave the
  // handler failing for good.
  val admits = not(s.restored) or fault != "refuse"
  action claim = {
    nondet after = Set(0, 1).oneOf()
    nondet targetID = Set(1, 2).oneOf()
    nondet owner = Set(1, 2).oneOf()
    all {
      not(s.passed), s.verdict == 0, admits,
      owner == s.grant or fault == "owner",
      s.attempt == after or (fault == "again" and s.attempt == after + 1 and s.wins < 3),
      s.attempt == 0 or s.target == targetID or fault == "move",
      s' = { ...s, attempt: after + 1, wins: s.wins + 1, target: targetID,
        changed: s.changed or (s.attempt > 0 and s.target != targetID),
        stale: s.stale or owner != s.grant, thawed: s.thawed or s.paused }
    }
  }

  // An answer must match the current attempt. A contradictory later one cannot
  // replace the first.
  action confirm = {
    nondet owner = Set(1, 2).oneOf()
    nondet number = Set(1, 2).oneOf()
    nondet outcome = Set(1, 2).oneOf()
    all {
      s.attempt > 0,
      owner == s.grant or fault == "stale",
      s.attempt == number or fault == "late",
      s.verdict == 0 or fault == "replace",
      s' = { ...s, verdict: outcome, first: if (s.first == 0) outcome else s.first,
        late: s.late or number != s.attempt, stale: s.stale or owner != s.grant }
    }
  }

  action release = all {
    s.grant != 0,
    s.attempt == 0 or s.verdict != 0 or fault == "pass",
    s' = { ...s, passed: true }
  }
  action step = any { claim, confirm, expire, revoke, restore, resume, release, s' = s }
  val decided = s.passed implies (s.attempt == 0 or s.verdict != 0)
  val unique = s.wins == s.attempt
  val fixed = not(s.changed)
  val current = not(s.stale)
  val latest = not(s.late)
  val sealed = s.verdict == 0 or s.verdict == s.first
  // Nothing is sent after a restore before an operator resumes the lane.
  val held = not(s.thawed)
  val goes = (s.grant != 0 and s.attempt == 0 and not(s.passed)) implies admits
  val safety = unique and fixed and current and latest and sealed and held and goes and decided
}
