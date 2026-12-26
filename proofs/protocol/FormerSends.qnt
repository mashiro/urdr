// A RemoteCommand sends for an event, and another release of the Action handles
// the event again. "old" sends to destination a. "new" sends to b under the same
// effect name, or it does not send any more. Going back is the same with the
// releases exchanged, since either can come first.
//
// The Cell of the sender records the request before it is sent. From then on it
// is the request of the effect. A release that gets the event sends that one and
// not its own, and finishes it after its handler if the handler does not send.
// It can do so only if it knows the destination of the request.
//
// A process holds a grant. It can lose it at any time and still send what it has
// recorded. A request can arrive at the destination as long as it was sent. The
// destination decides a request once, and it can say that it does not know any
// more whether it did. Only the holder of the grant records a decision, and the
// Cell passes no event with a recorded request that has none.
//
// Assumes that the destination never decides a request a second time.
module FormerSends {
  pure val fault = "normal"

  // drops tells whether "new" makes no send. knows are the releases that know
  // both destinations. saved is the destination of the recorded request.
  type State = { drops: bool, knows: Set[str], grant: str, saved: str, sent: Set[str], decided: Set[str], forgot: bool,
    step: str -> str, recorded: bool, passed: bool, guessed: bool, taken: bool, finished: bool, waited: bool }
  var s: State

  pure val releases = Set("old", "new")
  pure def own(r: str): str = if (r == "old") "a" else "b"

  action init = {
    nondet drops = Set(false, true).oneOf()
    nondet knows = releases.powerset().oneOf()
    s' = { drops: drops, knows: knows, grant: "none", saved: "none", sent: Set(), decided: Set(), forgot: false,
      step: releases.mapBy(_ => "idle"), recorded: false, passed: false, guessed: false, taken: false, finished: false, waited: false }
  }

  def sends(r: str): bool = r == "old" or not(s.drops)
  def reaches(r: str, dest: str): bool = dest == own(r) or s.knows.contains(r)

  // A grant ends when its process stops or is late. The process that lost it can
  // still be at any step.
  action grant(r: str): bool = all {
    not(s.passed), s.grant != r,
    s' = { ...s, grant: r, step: s.step.set(r, "handler") }
  }
  action expire = all { s.grant != "none", not(s.passed), s' = { ...s, grant: "none" } }

  // The handler sends. Only the holder of the grant records a request, and only
  // if there is none.
  action begin(r: str): bool = all {
    s.step.get(r) == "handler", s.grant == r, sends(r), not(s.recorded),
    if (s.saved == "none" or fault == "own")
      s' = { ...s, saved: own(r), step: s.step.set(r, own(r)) }
    else if (reaches(r, s.saved))
      s' = { ...s, step: s.step.set(r, s.saved), taken: s.taken or s.saved != own(r) }
    else
      // The event waits for a release that knows the destination.
      s' = { ...s, step: s.step.set(r, "idle"), waited: true }
  }

  // The handler returned without the send. What an earlier one began is finished.
  action finish(r: str): bool = all {
    s.step.get(r) == "handler", s.grant == r, not(sends(r)), not(s.recorded), s.saved != "none", fault != "drop",
    if (reaches(r, s.saved))
      s' = { ...s, step: s.step.set(r, s.saved), finished: true }
    else
      s' = { ...s, step: s.step.set(r, "idle"), waited: true }
  }

  // A process sends what it recorded or took over, also after its grant.
  action send(r: str): bool = all {
    Set("a", "b").contains(s.step.get(r)),
    s' = { ...s, sent: s.sent.union(Set(s.step.get(r))) }
  }
  action arrive(dest: str): bool = all {
    s.sent.contains(dest), not(s.forgot),
    s' = { ...s, decided: s.decided.union(Set(dest)) }
  }
  action forget = s' = { ...s, forgot: true }

  // The destination answers with its decision. Without one the send stays open.
  action confirm(r: str): bool = all {
    s.step.get(r) == s.saved, s.saved != "none", s.grant == r, not(s.recorded),
    if (s.decided.contains(s.saved) and not(s.forgot))
      s' = { ...s, recorded: true, step: s.step.set(r, "done") }
    else if (fault == "guess" and s.forgot)
      s' = { ...s, recorded: true, guessed: s.guessed or not(s.decided.contains(s.saved)), step: s.step.set(r, "done") }
    else s' = { ...s, step: s.step.set(r, "idle") }
  }

  action pass(r: str): bool = all {
    s.grant == r,
    s.step.get(r) == "done" or (s.step.get(r) == "handler" and (s.recorded or not(sends(r)))),
    s.saved == "none" or s.recorded or fault == "drop",
    s' = { ...s, passed: true }
  }

  action step = any {
    { nondet r = releases.oneOf()
      any { grant(r), begin(r), finish(r), send(r), confirm(r), pass(r) } },
    { nondet dest = Set("a", "b").oneOf()
      arrive(dest) },
    expire, forget, s' = s
  }

  // The effect happens at one destination at most.
  val once = s.decided.size() <= 1
  // An event is not done while nobody knows what its send did.
  val settled = s.passed implies (s.saved == "none" or s.recorded)
  // What is recorded was decided.
  val honest = not(s.guessed)
  // These faults show that a release takes a send over, finishes one that it does
  // not make, and waits for a destination that it does not know.
  val taken = fault == "taken" implies not(s.taken and s.passed)
  val finished = fault == "finished" implies not(s.finished and s.passed)
  val waited = fault == "waited" implies not(s.waited and s.passed)
  val safety = once and settled and honest and taken and finished and waited
}
