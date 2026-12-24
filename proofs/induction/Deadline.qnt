// One fixed request, many attempts. All copies have the
// same receiver-enforced cutoff. Time is abstracted by crossing that
// cutoff once. Sender clocks do not participate in the protocol.
// The receiver may discard the key only after it stops accepting copies.
// Queries after discard cannot prove either acceptance or refusal.
module Deadline {
  var issued: int
  var closed: bool
  var complete: bool
  var key: int        // 0 absent, 1 accepted, 2 rejected
  var winner: int
  var result: int     // sender's conclusion, 0 includes Unknown
  var halted: bool   // incomplete terminal lookup blocks further automatic retries
  var accepts: int    // observer: irreversible external effects
  var denied: bool    // observer: a key-wide rejection has occurred
  var late: bool

  action init = all {
    issued' = 0, closed' = false, complete' = true, key' = 0, winner' = 0,
    result' = 0, halted' = false, accepts' = 0, denied' = false, late' = false
  }
  action keepEffects = all { accepts' = accepts, denied' = denied, late' = late }
  action keepDB = all {
    key' = key, winner' = winner, complete' = complete, closed' = closed, keepEffects
  }
  action issue = all {
    result == 0, not(halted), issued' = issued + 1, keepDB, result' = result, halted' = halted
  }
  // Delivery may be delayed, duplicated, or permuted arbitrarily, even
  // after the caller considers the operation resolved.
  action deliver(i, value, fault) = all {
    i > 0, i <= issued,
    not(closed) or fault == 1,
    key == 0 or (fault == 2 and winner != i),
    key' = value, winner' = i, halted' = halted, issued' = issued, result' = result,
    closed' = closed, complete' = complete,
    accepts' = accepts + (if (value == 1) 1 else 0),
    denied' = (denied or value == 2), late' = (late or closed)
  }
  action expire = all {
    closed' = true, key' = key, winner' = winner, complete' = complete,
    result' = result, issued' = issued, halted' = halted, keepEffects
  }
  action collect = all {
    closed, key' = 0, winner' = 0, complete' = false, closed' = closed,
    issued' = issued, result' = result, halted' = halted, keepEffects
  }
  action query(fault) = all {
    result == 0, issued > 0, issued' = issued, keepDB, halted' = (halted or not(complete)),
    result' = (if (key != 0) key
      else if ((closed or fault == 3) and (complete or fault == 4)) 2 else 0)
  }
  action transition(fault) = any {
    issue, expire, collect, query(fault),
    { nondet packet = Int.oneOf()
      nondet value = Set(1, 2).oneOf()
      deliver(packet, value, fault) }
  }
  action step = transition(0)
  action stepFaultTTL = transition(1)
  action stepFaultAttempt = transition(2)
  action stepFaultNotFound = transition(3)
  action stepFaultLostProof = transition(4)

  val safety = and {
    not(late), accepts <= 1,
    denied implies accepts == 0,
    (result == 1) implies accepts == 1,
    (result == 2) implies (accepts == 0 and (closed or denied))
  }
  val inductive = and {
    issued.in(Int), closed.in(Bool), complete.in(Bool), key.in(Int), winner.in(Int),
    result.in(Int), halted.in(Bool), accepts.in(Int), denied.in(Bool), late.in(Bool),
    issued >= 0, accepts >= 0, key >= 0, key <= 2, result >= 0, result <= 2,
    winner >= 0, winner <= issued, (winner == 0) == (key == 0),
    not(complete) implies (closed and key == 0),
    halted implies (not(complete) and result == 0),
    complete implies ((accepts == 1) == (key == 1) and denied == (key == 2)),
    safety
  }
}
