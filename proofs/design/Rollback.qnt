// One OrderPaid type, one shard, two independent orders,
// one grant at a time. Every published OrderPaid creates an obligation.
// v2 and v3 understand this type, v1 cannot decode it. The alternatives
// are to resume v2, transfer obligations to v3, or roll back to v1 and
// leave OrderPaid closed. There is no business decision to waive work.
// Gate models the writer conflict at closure. Here publication is one
// serializable transition. Handler success and reconciliation are trusted.
// Handoff covers late grant writes after fencing. No fairness is assumed.
module Rollback {
  pure val orders = Set(1, 2)
  type Deployment = {
    fault: str, phase: str, version: int, publishing: bool,
    count: int, cut: int, job: int -> str,
    // Independent evidence of successful required handlers.
    handled: Set[int], pendingAtCut: bool
  }
  var s: Deployment

  action start(f: str): bool = all {
    s' = { fault: f, phase: "serving", version: 2, publishing: true,
      count: 0, cut: -1, job: orders.mapBy(_ => "absent"),
      handled: Set(), pendingAtCut: false }
  }
  action init = start("none")
  // Ignore one class of unfinished work when removing v2.
  action initFaultUnread = start("unread")
  action initFaultParked = start("parked")
  action initFaultExpired = start("retry")
  action initFaultUnknown = start("unknown")
  // Allow the incompatible rollback target to publish OrderPaid.
  action initFaultReopen = start("reopen")
  // Issue a grant to a v1 worker that filters an unknown type as unrelated.
  action initFaultWorker = start("worker")

  action publish = all {
    s.publishing, s.count < 2,
    s' = { ...s, count: s.count + 1, job: s.job.set(s.count + 1, "unread") }
  }
  action close = all {
    s.phase == "serving",
    s' = { ...s, publishing: false, phase: "closed" }
  }
  action capture = all {
    s.phase == "closed",
    s' = { ...s, phase: "drain", cut: s.count,
      pendingAtCut: orders.exists(i => i <= s.count and s.job.get(i) != "done") }
  }

  val mayAcquire = Set("serving", "closed", "drain", "resumed").contains(s.phase)
    and s.version != 1
  def running(i: int): bool = Set("live", "v1worker").contains(s.job.get(i))
  val busy = orders.exists(i => running(i))
  action acquire(i: int): bool = all {
    mayAcquire, not(busy),
    Set("unread", "parked", "retry").contains(s.job.get(i)),
    s' = { ...s, job: s.job.set(i, if (s.fault == "worker") "v1worker" else "live") }
  }
  action acknowledge(i: int): bool = all {
    running(i),
    s' = { ...s, job: s.job.set(i, "done"),
      handled: if (s.job.get(i) == "live") s.handled.union(Set(i)) else s.handled }
  }
  // A grant can expire or commit a park or a pending effect even after
  // the drain has stopped new acquisitions. Retain that final disposition.
  action release(i: int, why: str): bool = all {
    running(i),
    s' = { ...s, job: s.job.set(i, why) }
  }
  action reconcile(i: int): bool = all {
    mayAcquire, not(busy), s.job.get(i) == "unknown",
    s' = { ...s, job: s.job.set(i, "retry") }
  }
  action stopGrants = all {
    s.phase == "drain",
    s' = { ...s, phase: "stopping" }
  }
  action fence = all {
    s.phase == "stopping", not(busy),
    s' = { ...s, phase: "sealed" }
  }

  // Read the frozen state, including work never acquired and parks
  // committed at the last moment. Only a compatible owner may inherit it.
  val drained = orders.forall(i =>
    i > s.cut or s.job.get(i) == "done" or s.job.get(i) == s.fault)
  action activate(v: int): bool = all {
    s.phase == "sealed", v != 1 or drained,
    s' = { ...s, phase: "resumed", version: v, publishing: v != 1 or s.fault == "reopen" }
  }

  action step = any {
    publish, close, capture, stopGrants, fence,
    { nondet v = Set(1, 2, 3).oneOf()
      activate(v) },
    { nondet i = orders.oneOf()
      any {
        acquire(i), acknowledge(i), reconcile(i),
        { nondet why = Set("parked", "retry", "unknown").oneOf()
          release(i, why) }
      } },
    s' = s
  }

  // From the cut until activation the affected log cannot grow.
  val stableCut = (s.cut >= 0 and s.phase != "resumed") implies s.count == s.cut
  // Every issued obligation either has a capable owner or is actually
  // complete. A v1 process cannot acknowledge by filtering an unknown type.
  val requiredWork = orders.forall(i => and {
    (i <= s.count) == (s.job.get(i) != "absent"),
    (s.job.get(i) == "done") == s.handled.contains(i),
    (i <= s.count and not(s.handled.contains(i))) implies s.version != 1
  })
  val safety = stableCut and requiredWork and (s.publishing implies s.version != 1)
  // Rollback is reachable after v2 drains a backlog that existed at C.
  val noWitness = not(s.version == 1 and s.pendingAtCut and s.handled.size() == s.cut)

  run rollbackTest = init.then(publish).then(close).then(capture)
    .then(acquire(1)).then(stopGrants).then(acknowledge(1)).then(fence)
    .then(activate(1)).expect(safety and not(noWitness) and not(s.publishing))
  run compatibleTransferTest = init.then(publish).then(publish).then(acquire(1))
    .then(close).then(capture).then(stopGrants).then(release(1, "unknown"))
    .then(fence).then(activate(3)).expect(safety and s.job.get(1) == "unknown")
    .then(acquire(2)).then(acknowledge(2)).then(reconcile(1))
    .then(acquire(1)).then(acknowledge(1)).expect(safety and s.handled == orders)
  run lateExpiryTest = initFaultExpired.then(publish).then(acquire(1))
    .then(close).then(capture).then(stopGrants).then(release(1, "retry"))
    .then(fence).then(activate(1)).expect(not(requiredWork))
}
