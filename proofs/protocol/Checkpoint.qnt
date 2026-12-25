// A client of the event service saves its cursor after it handled an
// event, and restarts.
module Checkpoint {
  // The checker replaces this line to inject a fault.
  pure val fault = "normal"

  type State = {
    // The events that match the client's subscription.
    mask: Set[int],
    ack: int,
    handled: Set[int],
    pending: bool,
    restarts: int
  }
  var s: State

  action init = {
    nondet mask = 1.to(4).powerset().oneOf()
    s' = { mask: mask, ack: 0, handled: Set(), pending: false, restarts: 0 }
  }

  action handle = all {
    not(s.pending),
    s.ack < 4,
    s' = { ...s,
      pending: true,
      handled: if ((s.ack + 1).in(s.mask)) s.handled.union(Set(s.ack + 1)) else s.handled }
  }

  action save = all {
    s.ack < 4,
    s.pending or fault == "early",
    s' = { ...s, ack: s.ack + 1, pending: false }
  }

  action restart = all {
    s.restarts < 2,
    s' = { ...s, restarts: s.restarts + 1, pending: false }
  }

  action step = any {
    handle,
    save,
    restart,
    s' = s
  }

  val processed = s.mask.intersect(1.to(s.ack)).subseteq(s.handled)
  val safety = processed
}
