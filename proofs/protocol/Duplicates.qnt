// Copies of one request run at once: two in one process, which take turns on
// the stream, and one in another process. The handler cannot decide on the
// state that the request itself leaves. Its error is not recorded.
module Duplicates {
  // The checker replaces this line to inject a fault.
  pure val fault = "normal"

  // What a copy does next, and what its caller got.
  type Copy = { pc: str, reply: str }
  type State = {
    copies: int -> Copy,
    // The copy of the first process that has the turn, or 0.
    turn: int,
    // The request has an outcome.
    decided: bool,
    commits: int
  }
  var s: State

  pure val all3 = 1.to(3)
  pure def shares(i) = i <= 2

  action init = s' = {
    copies: all3.mapBy(_ => { pc: "new", reply: "none" }),
    turn: 0, decided: false, commits: 0
  }

  def after(i, pc, reply) = s.copies.set(i, { pc: pc, reply: reply })

  // Every copy looks for the outcome first.
  action look(i) = all {
    s.copies.get(i).pc == "new",
    s' = { ...s, copies:
      if (s.decided) after(i, "done", "outcome")
      else after(i, if (shares(i)) "wait" else "decide", "none") }
  }

  // A copy that had to wait looks again, because the one before it may have
  // been the same request.
  action take(i) = all {
    s.copies.get(i).pc == "wait",
    s.turn == 0 or fault == "turn",
    if (s.decided)
      s' = { ...s, copies: after(i, "done", "outcome") }
    else
      s' = { ...s, turn: i, copies: after(i, "decide", "none") }
  }

  // The handler reads the state and decides or fails.
  action decide(i) = all {
    s.copies.get(i).pc == "decide",
    s' = { ...s, copies: after(i, if (s.decided) "failed" else "commit", "none") }
  }

  // The outcome may have been committed by another process since the lookup.
  action giveUp(i) = all {
    s.copies.get(i).pc == "failed",
    s' = { ...s, turn: if (s.turn == i) 0 else s.turn,
      copies: after(i, "done", if (fault == "error") "error" else "outcome") }
  }

  // The Cell looks for the outcome in the transaction that commits.
  action commit(i) = all {
    s.copies.get(i).pc == "commit",
    s' = { ...s, turn: if (s.turn == i) 0 else s.turn, decided: true,
      commits: if (s.decided and fault != "commit") s.commits else s.commits + 1,
      copies: after(i, "done", "outcome") }
  }

  action step = any {
    nondet i = all3.oneOf()
    any { look(i), take(i), decide(i), giveUp(i), commit(i) },
    s' = s
  }

  val once = s.commits <= 1
  // A copy that fails does so before the request has an outcome.
  val same = all3.forall(i => s.copies.get(i).reply != "error")
  // A stream has one copy of a process at a time.
  val turns = Set(1, 2).filter(i => s.copies.get(i).pc.in(Set("decide", "commit", "failed"))).size() <= 1
  val safety = once and same and turns
}
