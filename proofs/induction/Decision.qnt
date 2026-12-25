// Fix one Cell, source, epoch, command ID, operation, input
// and ordered pair of distinct streams. Their versions never wrap or reset.
// A read after an initial lookup miss may race arbitrarily many updates and
// a fresh copy of the same command. The result is retained indefinitely.
// A decision may advance either, both, or neither stream. Neither includes
// business rejection. Any changed stream advances once in this abstraction.
// No assumption about retry fairness, user code, timing or DB internals.
// Validation and installation of heads and decision form one atomic action.
module Decision {
  var left: int
  var right: int
  var pending: bool
  var readL: int
  var readR: int
  var saved: bool
  var resultL: int
  var resultR: int

  // Observers only. A distinct serial counts transactions changing at least
  // one head. It is never inspected to decide whether to allow a commit.
  var serial: int
  var observed: int
  var otherL: int
  var otherR: int
  var ownL: int
  var ownR: int
  var commits: int
  var stale: bool
  var badReplay: bool

  action init = all {
    left' = 0, right' = 0, pending' = false, readL' = 0, readR' = 0,
    saved' = false, resultL' = 0, resultR' = 0,
    serial' = 0, observed' = 0, otherL' = 0, otherR' = 0,
    ownL' = 0, ownR' = 0, commits' = 0, stale' = false, badReplay' = false
  }

  action keepRead = all {
    pending' = pending, readL' = readL, readR' = readR, observed' = observed
  }
  action keepStreams = all {
    left' = left, right' = right, otherL' = otherL, otherR' = otherR, serial' = serial
  }
  action keepResult = all {
    saved' = saved, resultL' = resultL, resultR' = resultR,
    ownL' = ownL, ownR' = ownR, commits' = commits, stale' = stale
  }

  // An unrelated key can affect one or both streams at any time.
  action interfere(l, r) = all {
    l + r > 0, serial' = serial + 1,
    left' = left + l, right' = right + r,
    otherL' = otherL + l, otherR' = otherR + r,
    keepRead, keepResult, badReplay' = badReplay
  }

  // Re-reading after a conflict replaces the previous speculation.
  action capture = all {
    not(saved), pending' = true, readL' = left, readR' = right, observed' = serial,
    keepStreams, keepResult, badReplay' = badReplay
  }

  // A fresh competitor's read and decision linearize together. A delayed
  // copy must still match both versions, including any read-only target.
  action commit(delayed, l, r, fault) = all {
    not(delayed) or pending,
    not(saved) or (delayed and fault == "duplicate"),
    not(delayed) or readL == left or (fault == "left" and l == 0),
    not(delayed) or readR == right or (fault == "right" and r == 0),
    pending' = (pending and not(delayed)),
    readL' = readL, readR' = readR, observed' = observed,
    left' = left + l, right' = if (fault == "partial") right else right + r,
    saved' = true, resultL' = left + l, resultR' = right + r,
    serial' = if (l + r > 0) serial + 1 else serial,
    otherL' = otherL, otherR' = otherR, ownL' = l, ownR' = r,
    commits' = commits + 1, stale' = (stale or (delayed and observed != serial)),
    badReplay' = badReplay
  }

  // A lost response may be replayed arbitrarily often, including after
  // later changes to the same streams. Only the saved versions matter.
  action replay(fault) = {
    val replyL = if (fault == "replay") left else resultL
    val replyR = if (fault == "replay") right else resultR
    all {
      saved, keepRead, keepStreams, keepResult,
      badReplay' = (badReplay or replyL != resultL or replyR != resultR)
    }
  }

  action transition(fault) = {
    nondet l = Set(0, 1).oneOf()
    nondet r = Set(0, 1).oneOf()
    any {
      capture, interfere(l, r), commit(false, l, r, fault),
      commit(true, l, r, fault), replay(fault)
    }
  }
  action step = transition("none")
  // Omit a read-only stream's optimistic check, separately for each side.
  action stepFaultLeft = transition("left")
  action stepFaultRight = transition("right")
  // Miss a competing result when it wrote no events and both heads match.
  action stepFaultDuplicate = transition("duplicate")
  // Leave the second head behind its committed block.
  action stepFaultPartial = transition("partial")
  // Fetch current versions instead of the versions saved with the decision.
  action stepFaultReplay = transition("replay")

  // The distinguished key commits at most once. Head growth is accounted
  // for exactly by unrelated writes and that key's selected event blocks.
  val safety = and {
    not(stale), not(badReplay), commits <= 1,
    left == otherL + ownL, right == otherR + ownR
  }
  // A change after the read strictly advances at least one of the two
  // versions. Equating both to the captured values excludes interference.
  val inductive = and {
    left.in(Int), right.in(Int), readL.in(Int), readR.in(Int), pending.in(Bool),
    saved.in(Bool), resultL.in(Int), resultR.in(Int), serial.in(Int), observed.in(Int),
    otherL.in(Int), otherR.in(Int), ownL.in(Int), ownR.in(Int), commits.in(Int),
    stale.in(Bool), badReplay.in(Bool),
    left >= readL, readL >= 0, right >= readR, readR >= 0,
    serial >= observed, observed >= 0,
    (serial == observed) == (readL == left and readR == right),
    otherL >= 0, otherR >= 0, ownL >= 0, ownR >= 0,
    resultL >= 0, resultL <= left, resultR >= 0, resultR <= right,
    commits == (if (saved) 1 else 0),
    ownL <= commits, ownR <= commits,
    not(saved) implies (resultL == 0 and resultR == 0),
    safety
  }
}
