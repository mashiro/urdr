// One worker slot shared by a View and an Action.
// Each turn is one chance to run a handler, including polling without a
// notification. Repeated failures are possible until both DBs recover.
// The dependency is valid and acyclic. The required event is never omitted.
module OneSlot {
  type State = { turn: str, healthy: bool, receipt: bool, ack: bool,
                 waiting: bool, held: bool, fault: str }
  var s: State
  pure def initial(f) = { turn: "idle", healthy: false, receipt: false,
    ack: false, waiting: false, held: false, fault: f }
  action init = s' = initial("ok")
  action initFaultBypass = s' = initial("bypass")
  action initStuckHold = s' = initial("hold")
  action initStuckNotify = s' = initial("notify")
  action recover = all {
    not(s.healthy), s' = s.with("healthy", true).with("turn", "idle")
  }
  action tickView = all {
    s' = s.with("turn", "V").with("receipt", s.receipt or (s.healthy and not(s.held)))
  }
  action tickAction = {
    val awake = not(s.waiting) or s.fault != "notify"
    val ready = s.healthy and (s.receipt or s.fault == "bypass") and awake
    all {
      s' = s.with("turn", "A").with("ack", ready or s.ack)
           .with("waiting", not(ready)).with("held", not(ready) and s.fault == "hold")
    }
  }
  action step = any { recover, tickAction, tickView, s' = s.with("turn", "idle") }

  run recoveryTest = init.then(tickAction).then(recover).then(tickView)
    .then(tickAction).expect(s.ack and s.receipt)
  val safety = s.ack implies s.receipt
  val noWitness = not(s.healthy and s.receipt and s.waiting)
  // No fairness assumption about success, acknowledging, or the free slot.
  // A fair scheduler offers each handler repeated turns even while blocked.
  temporal fair = eventually(s.healthy) and always(eventually(s.turn == "V"))
                  and always(eventually(s.turn == "A"))
  temporal progress = fair implies eventually(s.ack)
}
