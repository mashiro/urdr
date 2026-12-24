// One processing ID, event and effect. Two callers can race for each
// attempt. A lost reply leaves the same state as a delivered reply.
// The destination is assumed to deduplicate the fixed request.
module EffectAttempts {
  pure val fault = "normal"

  type State = {
    grant: int, restored: bool, attempt: int, target: int, wins: int,
    verdict: int, first: int, stale: bool, late: bool, changed: bool, thawed: bool, passed: bool
  }
  var s: State
  action init = s' = {
    grant: 1, restored: false, attempt: 0, target: 0, wins: 0,
    verdict: 0, first: 0, stale: false, late: false, changed: false, thawed: false, passed: false
  }

  action revoke = all { s.grant == 1, s' = { ...s, grant: 2 } }

  // A restore can also lose the entire entry. An event retained from
  // the old epoch is never proof that a first attempt is safe.
  action restore = all {
    not(s.restored),
    nondet lost = Set(false, true).oneOf()
    s' = { ...s, restored: true, grant: 2,
      attempt: if (lost) 0 else s.attempt, wins: if (lost) 0 else s.wins,
      verdict: if (lost) 0 else s.verdict }
  }

  action claim = {
    nondet after = Set(0, 1).oneOf()
    nondet targetID = Set(1, 2).oneOf()
    nondet owner = Set(1, 2).oneOf()
    all {
      not(s.passed), s.verdict == 0,
      owner == s.grant or fault == "owner",
      not(s.restored) or fault == "backup",
      s.attempt == after or (fault == "again" and s.attempt == after + 1 and s.wins < 3),
      s.attempt == 0 or s.target == targetID or fault == "move",
      s' = { ...s, attempt: after + 1, wins: s.wins + 1, target: targetID,
        changed: s.changed or (s.attempt > 0 and s.target != targetID),
        stale: s.stale or owner != s.grant, thawed: s.thawed or s.restored }
    }
  }

  // Both an actual answer and reconciliation must match the current
  // attempt. A contradictory later answer cannot replace the first.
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
    s.attempt == 0 or s.verdict != 0 or fault == "pass",
    s' = { ...s, passed: true }
  }
  action step = any { claim, confirm, revoke, restore, release, s' = s }
  val decided = s.passed implies (s.attempt == 0 or s.verdict != 0)
  val unique = s.wins == s.attempt
  val fixed = not(s.changed)
  val current = not(s.stale)
  val latest = not(s.late)
  val sealed = s.verdict == 0 or s.verdict == s.first
  val held = not(s.thawed)
  val safety = unique and fixed and current and latest and sealed and held and decided
}
