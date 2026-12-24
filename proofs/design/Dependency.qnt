// Two administrators may register the same optional
// Action and its publication dependency, with distinct operation IDs.
// One event, one View generation, Tail=100. The Action is unacquired.
// Earlier issuance and grants have already been fenced. "offered" means
// a grant under the old contract could already have sent an effect.
// Each fixture changes one admission condition. The contract, upcast,
// cycle check and past delivery classification are trusted inputs.
// A reservation excludes competing operations across the separate DB
// and Cell checks. The runtime scheduler and durable skip recovery are
// covered separately. No assumption about when evidence will appear.
module Dependency {
  type State = {
    fault: str, fixture: str, view: str, result: str, skipping: bool,
    staged: Set[int], active: Set[int], done: bool, refusal: str
  }
  var s: State
  pure val cases = Set("pending", "receipt", "before", "boundary", "passed",
    "missing", "different", "filtered", "incapable", "cycle", "candidate", "offered")

  action start(example: str, f: str): bool = s' = {
    fault: f, fixture: example, view: if (example == "candidate") "private" else "public",
    result: if (example == "receipt" or example == "candidate") "Applied" else "empty",
    skipping: false, staged: Set(), active: Set(), done: false, refusal: ""
  }
  action chooseCase(f: str): bool = {
    nondet example = cases.oneOf()
    start(example, f)
  }
  action init = chooseCase("")
  // Admit positions before or at the exclusive Tail boundary.
  action initFaultTail = chooseCase("tail")
  // Count a passed baseline aggregate as evidence, despite a missing receipt.
  action initFaultEvidence = chooseCase("evidence")
  // Admit a generation that is no longer the public pointer.
  action initFaultRetired = chooseCase("retired")
  // Forget that a previous grant may already have executed the Action.
  action initFaultOffered = chooseCase("offered")
  // Ignore a final Omitted record when considering a later dependency.
  action initFaultOmitted = chooseCase("omitted")
  // Let a registration race a pending skip before its DB decision.
  action initFaultSkipFirst = chooseCase("skipFirst")
  // Only look for acquired Actions, ignoring a registered but unacquired one.
  action initFaultUnclaimed = chooseCase("unclaimed")
  // Let another administrator reserve the same processing ID concurrently.
  action initFaultConflict = chooseCase("conflict")
  // Allow retirement or deletion between validation and activation.
  action initFaultChange = chooseCase("change")

  val position = if (s.fixture == "before") 99 else if (s.fixture == "boundary") 100 else 101
  val reserved = s.staged.size() > 0
  val waiting = s.active.size() > 0 and not(s.done)
  val canStillBuild = s.fixture != "passed" and s.fixture != "missing"
  val admissible = and {
    s.active.size() == 0, not(reserved) or s.fault == "conflict",
    not(s.skipping) or s.fault == "skipFirst",
    s.view == "public" or (s.view == "retired" and s.fault == "retired"),
    position > 100 or s.fault == "tail",
    not(Set("different", "filtered", "incapable", "cycle").contains(s.fixture)),
    s.fixture != "offered" or s.fault == "offered",
    s.result != "Omitted" or s.fault == "omitted",
    s.result == "Applied" or canStillBuild or s.fault == "evidence"
  }

  // A failed check creates no wait. Replaying the same operation stutters.
  action register(id: int): bool = all {
    not(s.staged.contains(id)), not(s.active.contains(id)),
    s' = if (admissible) { ...s, staged: s.staged.union(Set(id)), refusal: "" }
         else { ...s, refusal: "registration" }
  }
  action activate(id: int): bool = all {
    s.staged.contains(id),
    s' = { ...s, staged: s.staged.exclude(Set(id)), active: s.active.union(Set(id)) }
  }
  // An outstanding registration blocks conflicting administrative changes.
  action close(reason: str): bool = all {
    s.view == "public", not(s.skipping), not(waiting),
    not(reserved) or s.fault == "change",
    s' = { ...s, view: reason }
  }

  // The Cell freezes the failure. A previously started app transaction
  // can still win the same unique key. The Cell learns the winner later.
  val failing = s.fixture == "pending" and s.view == "public" and s.result == "empty"
  action beginSkip = all {
    failing, not(s.skipping),
    s' = if (not(reserved) and (not(waiting) or s.fault == "unclaimed"))
      { ...s, skipping: true, refusal: "" } else { ...s, refusal: "skip" }
  }
  action apply = all { failing, s' = { ...s, result: "Applied" } }
  action omit = all { failing, s.skipping, s' = { ...s, result: "Omitted" } }
  action settle = all {
    s.skipping, s.result != "empty",
    s' = { ...s, skipping: false }
  }
  action finish = all {
    waiting, s.view == "public", s.result == "Applied",
    s' = { ...s, done: true }
  }

  action step = any {
    register(1), register(2), activate(1), activate(2),
    close("retired"), close("deleted"), beginSkip, apply, omit, settle, finish, s' = s
  }

  // The fixture oracle is separate from the actual registration checks.
  // Only an existing receipt or a still deliverable event can sustain
  // the wait. It is protected from its reservation until completion.
  val possible = (reserved or waiting) implies and {
    s.fixture == "pending" or s.fixture == "receipt",
    s.view == "public", not(s.skipping), s.result != "Omitted"
  }
  val single = s.staged.union(s.active).size() <= 1
  val safety = possible and single and (s.done implies s.result == "Applied")
  // A never-acquired Action blocked operator skip and later completed.
  val noWitness = not(s.done and s.refusal == "skip")

  run skipFirstTest = start("pending", "").then(beginSkip).then(register(1))
    .expect(s.refusal == "registration" and not(reserved)).then(omit)
    .then(settle).then(register(2)).expect(safety and not(reserved) and s.result == "Omitted")
  run registrationFirstTest = start("pending", "").then(register(1)).then(activate(1))
    .then(beginSkip).expect(not(s.skipping) and s.refusal == "skip")
    .then(apply).then(finish).expect(safety and not(noWitness))
  run appliedWinsTest = start("pending", "").then(beginSkip).then(apply)
    .then(settle).then(register(2)).then(activate(2)).then(finish).expect(safety and s.done)
  run adminRaceTest = start("receipt", "").then(register(1)).then(register(2))
    .expect(s.refusal == "registration" and s.staged == Set(1)).then(activate(1))
    .then(finish).then(close("retired")).expect(safety)
  run tailTest = start("before", "").then(register(1)).expect(not(reserved))
  run boundaryTest = start("boundary", "").then(register(1)).expect(not(reserved))
  run retiredTest = start("receipt", "").then(close("retired")).then(register(1))
    .expect(not(reserved))
  run passedTest = start("passed", "").then(register(1)).expect(not(reserved))
}
