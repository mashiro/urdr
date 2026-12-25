// Two distinct carts compete for one value. Every ambiguous attempt
// stays in the audit until its outcome can be determined.
module ClaimAudit {
  pure val fault = "normal"
  type State = {
    winners: int, owner: bool, unknown: bool, valid: bool
  }
  var s: State
  action init = {
    nondet winners = Set(0, 1, 2).oneOf()
    nondet owner = Set(true, false).oneOf()
    nondet unknown = Set(true, false).oneOf()
    s' = { winners: winners, owner: owner, unknown: unknown, valid: false }
  }
  action step = any {
    all {
      s.winners >= 1 or fault == "absent",
      s.winners <= 1 or fault == "both",
      s.owner or fault == "other",
      not(s.unknown) or fault == "lost",
      s' = { ...s, valid: true }
    },
    s' = s
  }
  val won = s.valid implies s.winners > 0
  val unique = s.valid implies s.winners <= 1
  val matched = s.valid implies s.owner
  val known = s.valid implies not(s.unknown)
  val safety = won and unique and matched and known
}
