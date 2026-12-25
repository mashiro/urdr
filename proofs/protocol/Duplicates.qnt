// Copies of one request run at once: two in one process, which take turns on
// the stream, and one in another process. Requests with other IDs take turns
// there too. A copy can be canceled. The handler cannot decide on the state
// that the request itself leaves. Its error is not recorded.
module Duplicates {
  // The checker replaces this line to inject a fault.
  pure val fault = "normal"

  // What a copy does next, and what its caller got. looked is how many copies
  // had ended their turn when it last looked for the outcome.
  type Copy = { pc: str, reply: str, looked: int }
  type State = {
    copies: int -> Copy,
    // The copy of the first process that has the turn, 4 for another request,
    // or 0.
    turn: int,
    // How many copies have ended their turn.
    ended: int,
    // The request has an outcome, and it is from the first process.
    decided: bool,
    here: bool,
    commits: int,
    // A copy looked for the outcome again without a reason, or ran the handler
    // on the state that a copy in its process left.
    needless: bool,
    blind: bool
  }
  var s: State

  pure val all3 = 1.to(3)
  pure def shares(i) = i <= 2

  action init = s' = {
    copies: all3.mapBy(_ => { pc: "new", reply: "none", looked: 0 }),
    turn: 0, ended: 0, decided: false, here: false, commits: 0, needless: false, blind: false
  }

  def after(i, pc, reply) = s.copies.setBy(i, c => { ...c, pc: pc, reply: reply })
  // A copy says that it ended its turn before it gives the turn back.
  def left(i) = if (shares(i)) s.ended + 1 else s.ended
  def free(i) = if (s.turn == i) 0 else s.turn

  // Every copy looks for the outcome first.
  action look(i) = all {
    s.copies.get(i).pc == "new",
    s' = { ...s, copies:
      if (s.decided) after(i, "done", "outcome")
      else s.copies.set(i, { pc: if (shares(i)) "wait" else "decide", reply: "none", looked: s.ended }) }
  }

  // Only a copy that ended its turn since is a reason to look again. To have
  // waited for another request is none.
  action take(i) = all {
    s.copies.get(i).pc == "wait",
    s.turn == 0 or fault == "turn",
    val reason = s.ended != s.copies.get(i).looked
    val again = (reason and fault != "skip") or fault == "wait"
    if (again and s.decided)
      s' = { ...s, needless: s.needless or not(reason), ended: left(i), copies: after(i, "done", "outcome") }
    else
      s' = { ...s, needless: s.needless or (again and not(reason)), turn: i, copies: after(i, "decide", "none") }
  }

  action busy = all { s.turn == 0, s' = { ...s, turn: 4 } }
  action idle = all { s.turn == 4, s' = { ...s, turn: 0 } }

  // The handler reads the state and decides or fails.
  action decide(i) = all {
    s.copies.get(i).pc == "decide",
    s' = { ...s, blind: s.blind or (shares(i) and s.here),
      copies: after(i, if (s.decided) "failed" else "commit", "none") }
  }

  // The outcome may have been committed by another process since the lookup.
  action giveUp(i) = all {
    s.copies.get(i).pc == "failed",
    s' = { ...s, turn: free(i), ended: left(i),
      copies: after(i, "done", if (fault == "error") "error" else "outcome") }
  }

  // The Cell looks for the outcome in the transaction that commits. The
  // caller may be gone by then.
  action commit(i, reply) = all {
    s.copies.get(i).pc == "commit",
    s' = { ...s, turn: free(i),
      ended: if (fault == "cancel" and reply == "lost") s.ended else left(i),
      decided: true, here: s.here or (shares(i) and not(s.decided)),
      commits: if (s.decided and fault != "commit") s.commits else s.commits + 1,
      copies: after(i, "done", reply) }
  }

  // A copy that is canceled while it waits had no turn.
  action cancel(i) = all {
    s.copies.get(i).pc.in(Set("wait", "decide")),
    s' = { ...s, turn: free(i), ended: if (s.turn == i) left(i) else s.ended, copies: after(i, "done", "lost") }
  }

  action step = any {
    nondet i = all3.oneOf()
    any { look(i), take(i), decide(i), giveUp(i), commit(i, "outcome"), commit(i, "lost"), cancel(i) },
    busy,
    idle,
    s' = s
  }

  val once = s.commits <= 1
  // A copy that fails does so before the request has an outcome.
  val same = all3.forall(i => s.copies.get(i).reply != "error")
  // A stream has one copy of a process at a time.
  val turns = Set(1, 2).filter(i => s.copies.get(i).pc.in(Set("decide", "commit", "failed"))).size() <= 1
  // Waiting alone costs no lookup in the turn.
  val spared = not(s.needless)
  // A copy does not run the handler after another one in its process decided.
  val informed = not(s.blind)
  val safety = once and same and turns and spared and informed
}
