// Evidence can name an event that a restore removed, or processing that the
// backup never registered. An operator accounts for such an entry in the
// ledger. The storage alone decides whether the entry has that gap.
module WorkGaps {
  pure val fault = "normal"
  // The gap is "none", "lost" or "unregistered".
  type State = {
    phase: int, gap: str, decided: bool, verdict: str, sealed: bool,
    installed: bool, again: bool, stuck: bool
  }
  var s: State
  action init = {
    nondet gap = Set("none", "lost", "unregistered").oneOf()
    nondet decided = Set(true, false).oneOf()
    // An earlier recovery from another backup can have left a verdict.
    nondet verdict = Set("none", "lost", "unregistered").oneOf()
    s' = { phase: 0, gap: gap, decided: decided, verdict: verdict,
      sealed: false, installed: false, again: false, stuck: false }
  }

  // A verdict closes an unknown outcome only if no delivery can follow.
  val settled = s.decided or s.gap == "lost" or (s.gap == "none" and fault == "unknown")
    or (s.gap == "unregistered" and fault == "forget")
  val accounted = settled and or {
    s.gap == "none", s.verdict == s.gap, fault == "ignore",
    fault == "trust" and s.verdict != "none"
  }

  action review = all {
    s.phase == 0,
    any {
      all { s.gap != "none", s' = { ...s, verdict: s.gap } },
      // The original destination can still confirm the outcome.
      s' = { ...s, decided: true },
      // The first page fixes the digest of the evidence.
      all { accounted or fault == "late", s' = { ...s, phase: 1, sealed: true } }
    }
  }
  action place = all {
    s.phase == 1,
    if (accounted) s' = { ...s, phase: 2, installed: s.decided and s.gap != "lost" and
      (s.gap != "unregistered" or fault != "drop") }
    else s' = { ...s, stuck: true }
  }
  // The release that starts next registers the processing. It gets the event
  // again if the backup has it.
  action deliver = all {
    s.phase == 2, s.gap != "lost",
    s' = { ...s, phase: 3, again: not(s.installed) or fault == "resend" }
  }
  action step = any { review, place, deliver, s' = s }

  val explained = s.phase >= 2 implies (s.gap == "none" or s.verdict == s.gap)
  val known = s.phase >= 2 and s.gap != "lost" implies s.decided
  val kept = s.phase >= 2 and s.decided and s.gap != "lost" implies s.installed
  val once = not(s.again)
  val open = not(s.stuck)
  val safety = explained and known and kept and once and open
}
