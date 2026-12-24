// Two accepted commands on one cart. The second reply can be lost.
// A redelivery is an extra call, not another business update. A grant
// can advance its checkpoint past a parked event.
module LoadAudit {
  pure val fault = "normal"
  type State = {
    phase: int, known: bool, parked: bool, duplicate: bool, extra: bool,
    trial: int, attempts: int, operations: int, units: int, correct: bool, complete: bool
  }
  var s: State
  action init = {
    nondet known = Set(false, true).oneOf()
    nondet parked = Set(false, true).oneOf()
    nondet duplicate = Set(false, true).oneOf()
    nondet extra = Set(false, true).oneOf()
    s' = { phase: 0, known: known, parked: parked, duplicate: duplicate, extra: extra,
      trial: 1, attempts: 0, operations: 0, units: 0, correct: false, complete: false }
  }
  action step = any {
    all { s.phase == 0,
      s' = { ...s, phase: 1,
        operations: if (fault == "cart") 1 else 2,
        units: if (s.duplicate and fault == "duplicate") 6 else 4,
        // With extra, a different position replaces the expected one.
        correct: not(s.extra) or fault == "count" } },
    all { s.phase == 1,
      s' = { ...s, phase: 2,
        complete: s.correct and (s.known or fault == "open") and
          (not(s.parked) or fault == "checkpoint") } },
    // Check one successful command again using the original identity.
    all { s.phase == 2, s.complete,
      s' = { ...s, phase: 3, attempts: 1,
        trial: if (fault == "epoch") 2 else s.trial,
        operations: if (fault == "retry") 3 else s.operations } },
    s' = s
  }
  val independent = s.phase == 0 or s.operations == 2
  val once = s.phase == 0 or s.units == 4
  val matched = s.correct implies not(s.extra)
  val decided = s.complete implies s.known
  val caught = s.complete implies not(s.parked)
  val original = s.trial == 1
  val separate = s.phase != 3 or (s.attempts == 1 and s.operations == 2)
  val safety = original and separate and independent and once and matched and decided and caught
}
