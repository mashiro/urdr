// A two-target decision survives erasure only for reconciliation. The
// replayer and the caller checking a result can arrive in either order.
// One lookup stands for the snapshot after the Cell checked both targets.
module Erased {
  pure val fault = "normal"
  type State = {
    second: bool, matching: bool, rejected: bool, replay: str, lookup: str
  }
  var s: State

  action init = {
    nondet second = Set(true, false).oneOf()
    nondet matching = Set(true, false).oneOf()
    nondet rejected = Set(true, false).oneOf()
    s' = { second: second, matching: matching, rejected: rejected, replay: "pending", lookup: "pending" }
  }

  val erased = not(s.second) or fault != "second"
  val result = if (s.rejected) "rejected" else "accepted"

  action execute = all {
    s.replay == "pending",
    val response = if (erased) "refused" else "body"
    s' = { ...s, replay: response }
  }

  action reconcile = all {
    s.lookup == "pending",
    val matched = s.matching or fault == "other"
    val proof = if (fault == "body") "body" else if (fault == "accept") "accepted" else result
    val reply = if (not(matched) or fault == "lost") "refused" else proof
    s' = { ...s, lookup: reply }
  }

  action step = any { execute, reconcile, s' = s }
  val private = s.replay != "body" and s.lookup != "body"
  val truthful = s.lookup == "pending" or s.lookup == (if (s.matching) result else "refused")
  val safety = private and truthful
}
