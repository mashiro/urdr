// One processing ID, event and effect. Two callers can race for each
// attempt. A lost reply leaves the same state as a delivered reply.
// The destination is assumed to deduplicate the fixed request.
// A paused lane gets no new grant. The last one stays valid until it ends, but
// only for an acknowledgement. Its handler may still wait for the destination.
// A restore pauses the lane and ends the grant. Only when the lane is paused
// and has no grant may an operator record what the destination decided.
module EffectAttempts {
  pure val fault = "normal"

  type State = {
    grant: int, restored: bool, attempt: int, target: int, wins: int,
    verdict: int, first: int, stale: bool, late: bool, changed: bool, thawed: bool, passed: bool,
    pauses: int, paused: bool, loose: bool, beside: bool, former: bool, mixed: bool, forged: bool, acted: bool
  }
  var s: State
  action init = s' = {
    grant: 1, restored: false, attempt: 0, target: 0, wins: 0,
    verdict: 0, first: 0, stale: false, late: false, changed: false, thawed: false, passed: false,
    pauses: 0, paused: false, loose: false, beside: false, former: false, mixed: false, forged: false, acted: false
  }

  // Zero stands for a lane whose last grant expired or was returned.
  action expire = all { s.grant != 0, s' = { ...s, grant: 0 } }
  action revoke = all { not(s.paused), s.grant != 2, s' = { ...s, grant: 2 } }

  // Each stop has its own number, including the freeze before a handover.
  // Here a pause represents either kind of stop for reconciliation.
  action pause = all {
    not(s.paused), s.pauses < 2,
    s' = { ...s, paused: true, pauses: s.pauses + 1 }
  }
  action resume = all { s.paused, s' = { ...s, paused: false } }

  // A restore can also lose the entire entry. An event retained from
  // the old epoch is never proof that a first attempt is safe.
  action restore = all {
    not(s.restored),
    nondet lost = Set(false, true).oneOf()
    s' = { ...s, restored: true, grant: 0, paused: true, pauses: s.pauses + 1,
      attempt: if (lost) 0 else s.attempt, wins: if (lost) 0 else s.wins,
      verdict: if (lost) 0 else s.verdict }
  }

  // A grant issued before a freeze can still send or finish. For an
  // operator pause the Cell also refuses new attempts on that grant.
  // Include both orderings by allowing the holder to finish here.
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

  // An operator looks the request up at the destination, with what a read of
  // the paused lane said. The answer can arrive after any other change.
  action reconcile = {
    nondet number = Set(1, 2).oneOf()
    nondet targetID = Set(1, 2).oneOf()
    nondet pauseID = Set(1, 2, 3).oneOf()
    nondet outcome = Set(1, 2).oneOf()
    all {
      s.paused or fault == "loose",
      s.grant == 0 or fault == "beside",
      pauseID <= s.pauses,
      s.pauses == pauseID or fault == "former",
      s.attempt > 0 or fault == "forge",
      s.attempt == number or s.attempt == 0 or fault == "older",
      s.target == targetID or s.attempt == 0 or fault == "mix",
      s.verdict == 0 or fault == "correct",
      s' = { ...s, verdict: outcome, first: if (s.first == 0) outcome else s.first,
        late: s.late or (s.attempt > 0 and number != s.attempt),
        loose: s.loose or not(s.paused), beside: s.beside or s.grant != 0, former: s.former or pauseID != s.pauses,
        mixed: s.mixed or (s.attempt > 0 and targetID != s.target),
        forged: s.forged or s.attempt == 0 }
    }
  }

  // What the operator must not do: start an attempt or pass the event.
  action overstep = all {
    s.paused, s.grant == 0, s.attempt < 2, fault == "resend" or fault == "ack",
    s' = { ...s, acted: true, passed: s.passed or fault == "ack",
      attempt: if (fault == "resend") s.attempt + 1 else s.attempt,
      wins: if (fault == "resend") s.wins + 1 else s.wins }
  }

  action release = all {
    s.grant != 0,
    s.attempt == 0 or s.verdict != 0 or fault == "pass",
    s' = { ...s, passed: true }
  }
  action step = any { claim, confirm, expire, revoke, pause, resume, restore, reconcile, overstep, release, s' = s }
  val decided = s.passed implies (s.attempt == 0 or s.verdict != 0)
  val unique = s.wins == s.attempt
  val fixed = not(s.changed)
  val current = not(s.stale)
  val latest = not(s.late)
  val sealed = s.verdict == 0 or s.verdict == s.first
  val held = not(s.thawed)
  val stopped = not(s.loose)
  val alone = not(s.beside)
  val fenced = not(s.former)
  val matched = not(s.mixed)
  val traced = not(s.forged)
  val silent = not(s.acted)
  val safety = unique and fixed and current and latest and sealed and held and decided and stopped and alone and fenced and matched and traced and silent
}
