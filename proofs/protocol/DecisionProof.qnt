// One fully identified request on two streams. A decision of 1 is
// acceptance, 2 is rejection. The two streams can disappear in either
// order, before or after collection of the ordinary outcome.
module DecisionProof {
  pure val fault = "normal"
  type State = {
    first: bool, second: bool, decision: int, proof: int, body: bool,
    wrong: bool, leaked: bool, late: bool
  }
  var s: State
  action init = s' = { first: true, second: true, decision: 0, proof: 0,
    body: false, wrong: false, leaked: false, late: false }
  val gone = not(s.first and s.second)
  action commit = {
    nondet choice = Set(1, 2).oneOf()
    all {
      s.decision == 0,
      not(gone) or fault == "again",
      s' = { ...s, decision: choice, proof: if (fault == "split") 0 else choice,
        body: true, late: gone }
    }
  }
  action lookup = {
    nondet same = Set(false, true).oneOf()
    nondet authorized = Set(false, true).oneOf()
    val matched = same or fault == "target"
    val allowed = authorized or fault == "public"
    val show = matched and allowed and s.proof != 0
    all {
      gone,
      s' = { ...s, wrong: show and (not(same) or not(authorized)),
        leaked: show and s.body and (fault == "body" or (fault == "second" and s.first)) }
    }
  }
  action step = any {
    commit, lookup,
    s' = { ...s, first: false },
    s' = { ...s, second: false },
    s' = { ...s, body: false, proof: if (fault == "purge") 0 else s.proof }
  }
  val retained = s.decision == s.proof
  val scoped = not(s.wrong)
  val minimal = not(s.leaked)
  val closed = not(s.late)
  val safety = retained and scoped and minimal and closed
}
