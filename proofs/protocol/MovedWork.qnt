// A decision belongs to an event and processing ID. A backup can be
// on either side of a handover. No handover can move an open attempt.
// The owner after a handover can be the first to copy the decision. The
// send still belongs to the owner and contract of its first attempt.
module MovedWork {
  pure val fault = "normal"
  type State = {
    moved: bool, sameLedger: bool, sameID: bool, pending: bool,
    late: bool, checked: bool, restored: bool, former: bool
  }
  var s: State
  action init = {
    nondet moved = Set(true, false).oneOf()
    nondet sameLedger = Set(true, false).oneOf()
    nondet sameID = Set(true, false).oneOf()
    nondet pending = Set(true, false).oneOf()
    nondet late = Set(true, false).oneOf()
    s' = { moved: moved, sameLedger: sameLedger, sameID: sameID,
      pending: pending, late: late, checked: false, restored: false, former: true }
  }
  // Whether the backup has another owner than the evidence claims.
  val other = if (fault == "last" and s.late) not(s.moved) else s.moved
  action step = any {
    all { not(s.checked),
      s' = { ...s, checked: true, former: not(s.late) or fault != "copy",
        restored: and {
          s.sameLedger or fault == "ledger", s.sameID or fault == "id",
          not(s.moved) or fault != "name",
          not(s.late) or fault != "strict",
          not(other and s.pending) or fault == "pending"
        } }
    },
    s' = s
  }
  val bound = s.restored implies s.sameLedger
  val stable = s.restored implies s.sameID
  val fenced = s.restored and s.pending implies not(s.moved)
  val follows = (s.checked and s.sameID and s.sameLedger and not(s.pending and s.moved)) implies s.restored
  val original = s.former
  val safety = bound and stable and fenced and follows and original
}
