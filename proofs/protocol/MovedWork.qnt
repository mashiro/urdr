// A decision belongs to an event and processing ID. A backup can be
// on either side of a handover. No handover can move an open attempt.
module MovedWork {
  pure val fault = "normal"
  type State = {
    moved: bool, sameLedger: bool, sameID: bool, pending: bool,
    checked: bool, restored: bool
  }
  var s: State
  action init = {
    nondet moved = Set(true, false).oneOf()
    nondet sameLedger = Set(true, false).oneOf()
    nondet sameID = Set(true, false).oneOf()
    nondet pending = Set(true, false).oneOf()
    s' = { moved: moved, sameLedger: sameLedger, sameID: sameID,
      pending: pending, checked: false, restored: false }
  }
  action step = any {
    all { not(s.checked),
      s' = { ...s, checked: true, restored: and {
        s.sameLedger or fault == "ledger", s.sameID or fault == "id",
        not(s.moved) or fault != "name",
        not(s.moved and s.pending) or fault == "pending"
      } }
    },
    s' = s
  }
  val bound = s.restored implies s.sameLedger
  val stable = s.restored implies s.sameID
  val fenced = s.restored and s.pending implies not(s.moved)
  val follows = (s.checked and s.sameID and s.sameLedger and not(s.pending)) implies s.restored
  val safety = bound and stable and fenced and follows
}
