// Abstract one lane and a delayed worker.
// Unbounded terms are never reused. A right is valid only inside its
// (epoch, fence, grant) incarnation. violation records whether any
// committed worker write used a stale right (an observer, not a guard).
module Fence {
  var epoch: int
  var fence: int
  var grant: int
  var e: int
  var f: int
  var g: int
  var issued: int
  var ticket: int
  var violation: bool

  action init = all {
    epoch' = 0, fence' = 0, grant' = 0, issued' = 0,
    e' = 0, f' = 0, g' = 0, ticket' = 0, violation' = false
  }
  action keepWorker = all { e' = e, f' = f, g' = g, ticket' = ticket }
  action keepLane = all { epoch' = epoch, fence' = fence, grant' = grant, issued' = issued }

  // issued is a ghost serial for the entire succession of rights.
  // The implementation compares the three components only.
  action rotate = all {
    any {
      all { epoch' = epoch + 1, fence' = 0, grant' = 0 },
      all { epoch' = epoch, fence' = fence + 1, grant' = 0 },
      all { epoch' = epoch, fence' = fence, grant' = grant + 1 },
    },
    issued' = issued + 1, keepWorker, violation' = violation
  }
  action capture = all {
    keepLane, e' = epoch, f' = fence, g' = grant,
    ticket' = issued, violation' = violation
  }
  action write(weak: bool): bool = all {
    (weak or e == epoch), f == fence, g == grant,
    keepLane, keepWorker, violation' = (violation or (ticket != issued))
  }
  action step = any { rotate, capture, write(false) }
  action stepFaultEpoch = any { rotate, capture, write(true) }
  val safety = not(violation)
  val inductive = and {
    epoch.in(Int), fence.in(Int), grant.in(Int), issued.in(Int),
    e.in(Int), f.in(Int), g.in(Int), ticket.in(Int), violation.in(Bool),
    not(violation),
    epoch >= 0, fence >= 0, grant >= 0,
    e >= 0, f >= 0, g >= 0, ticket >= 0, issued >= ticket,
    or {
      and { ticket == issued, e == epoch, f == fence, g == grant },
      and { ticket < issued, or {
        e < epoch, and { e == epoch, f < fence },
        and { e == epoch, f == fence, g < grant }
      } }
    }
  }
}
