// Two copies compete for one epoch. A registry write can outlive a
// failed storage transaction. The second backup can also be taken while
// the first copy is isolated. The registry itself never rolls back.
module EpochRegistry {
  pure val fault = "normal"
  type State = {
    slot: str, one: str, two: str, reservations: int, activations: int
  }
  var s: State

  action init = s' = { slot: "free", one: "old", two: "old", reservations: 0, activations: 0 }

  action nextCopy(first: bool): bool = {
    val stage = if (first) s.one else s.two
    nondet complete = Set(true, false).oneOf()
    nondet crash = Set(true, false).oneOf()
    any {
      all {
        stage == "old", s.slot == "free" or fault == "reuse",
        val now = if (complete or (fault == "unreserved" and not(crash))) "held" else "old"
        s' = { ...s, slot: if (complete or crash) "reserved" else s.slot,
          reservations: s.reservations + (if (complete or crash) 1 else 0),
          one: if (first) now else s.one, two: if (first) s.two else now }
      },
      all {
        stage == "held", s.slot == "reserved" or fault == "reopen",
        val now = if (complete or (fault == "unrecorded" and not(crash))) "open" else "held"
        s' = { ...s, slot: if (complete or crash) "spent" else s.slot,
          activations: s.activations + (if (complete or crash) 1 else 0),
          one: if (first) now else s.one, two: if (first) s.two else now }
      }
    }
  }

  action step = any {
    nextCopy(true), nextCopy(false),
    all { s.one == "held", s.two == "old", s' = { ...s, two: "held" } },
    s' = s
  }
  val reserved = (s.one != "old" or s.two != "old") implies s.reservations == 1
  val once = s.reservations <= 1
  val exclusive = not(s.one == "open" and s.two == "open")
  val recorded = (s.one == "open" or s.two == "open") implies s.activations == 1
  val safety = reserved and once and exclusive and recorded
}
