// One reservation, one backup and up to two restores. Every restore opens a copy
// of the backup in a new epoch, and the storages before it go on working. The
// command runs under operation 1 in epoch 1, and under operation e after an
// operator rebooked it in epoch e. All of them share the ledger, which no
// backup contains.
//
// Assume that the ledger keeps what it confirmed. Timers covers the attempts of
// one firing.
module TimerLedger {
  pure val fault = "normal"

  type State = {
    epoch: int, backup: str,
    own: int -> str, held: int -> str,
    reserved: Set[int], booked: Set[int], canceled: Set[int], end: int -> int,
    claimed: Set[int], cleared: Set[int], stops: int -> int,
    rebook: int -> { stage: int, last: int },
    ran: Set[int], told: Set[int], stray: bool
  }
  var s: State

  pure val epochs = Set(1, 2, 3)
  pure val fired = 9

  // own is the operation of the epoch in its Cell, and held is operation 1 in a
  // restored one. end is the exclusive fact of the ledger: 0, fired or the
  // operation that goes on. claimed and cleared are the workers with a firing
  // and those that may run it. stops is how far a cancellation has come, and
  // rebook how far a rebooking. ran, told and stray are monitors: which
  // operations ran, which cancellations were confirmed, and an old operation
  // that ran in a new epoch.
  action init = s' = {
    epoch: 1, backup: "", own: epochs.mapBy(_ => "none"), held: epochs.mapBy(_ => "none"),
    reserved: Set(), booked: Set(), canceled: Set(), end: epochs.mapBy(_ => 0),
    claimed: Set(), cleared: Set(), stops: epochs.mapBy(_ => 0),
    rebook: epochs.mapBy(_ => { stage: 0, last: 0 }),
    ran: Set(), told: Set(), stray: false
  }

  // The intent comes first, and the request after the Cell accepted it.
  action reserve = all { s' = { ...s, reserved: s.reserved.union(Set(1)) } }
  action schedule = all {
    s.own.get(1) == "none", s.reserved.contains(1),
    s' = { ...s, own: s.own.set(1, "waiting") }
  }
  action confirm = all { s.own.get(1) != "none", s' = { ...s, booked: s.booked.union(Set(1)) } }

  action copy = all { s.backup == "", s' = { ...s, backup: s.own.get(1) } }
  action restore = all {
    s.backup != "", s.epoch < 3,
    s' = { ...s, epoch: s.epoch + 1, held: s.held.set(s.epoch + 1, s.backup) }
  }

  // A cancellation is in the ledger before the Cell commits it. It then looks for
  // a rebooking that did not see it.
  action note(e: int): bool = all {
    s.own.get(e) == "waiting", s.stops.get(e) == 0,
    s' = { ...s, canceled: s.canceled.union(Set(e)), stops: s.stops.set(e, 1) }
  }
  action look(e: int): bool = all {
    s.stops.get(e) == 1, s.end.get(e).in(Set(0, fired)) or fault == "unseen",
    s' = { ...s, stops: s.stops.set(e, 2) }
  }
  action cancel(e: int): bool = all {
    s.own.get(e) == "waiting", s.stops.get(e) == 2 or fault == "late",
    s' = { ...s, own: s.own.set(e, "canceled"), told: s.told.union(Set(e)) }
  }

  // A worker of an epoch claims what is due there, again and again.
  action claim(e: int): bool = all {
    s.own.get(e).in(Set("waiting", "firing")),
    s' = { ...s, own: s.own.set(e, "firing"), claimed: s.claimed.union(Set(e)) }
  }
  action prove(e: int): bool = all {
    s.claimed.contains(e), s.end.get(e).in(Set(0, fired)) or fault == "shared",
    s' = { ...s, end: s.end.set(e, fired), cleared: s.cleared.union(Set(e)) }
  }
  action execute(e: int): bool = all {
    s.cleared.contains(e) or (fault == "early" and s.claimed.contains(e)),
    s' = { ...s, ran: s.ran.union(Set(e)) }
  }
  action revive(e: int): bool = all {
    fault == "old", s.held.get(e) == "waiting",
    s' = { ...s, ran: s.ran.union(Set(1)), stray: true }
  }

  // The last operation that replaced operation 1.
  val last = {
    val second = s.end.get(1)
    if (fault == "chain" or not(second.in(epochs))) 1
    else if (s.end.get(second).in(epochs)) s.end.get(second)
    else second
  }
  def open(op: int): bool = s.end.get(op) != fired and not(s.canceled.contains(op))
  // Every step can be the last one of a process. Another try begins again.
  action judge(e: int): bool = all {
    e > 1, e <= s.epoch, s.own.get(e) == "none",
    s.held.get(e).in(Set("waiting", "firing")) or (s.held.get(e) == "none" and s.booked.contains(1)),
    open(1), open(last), (s.end.get(1).in(epochs) and fault != "chain") implies open(s.end.get(1)),
    s' = { ...s, rebook: s.rebook.set(e, { stage: 1, last: last }) }
  }
  action link(e: int): bool = {
    val op = s.rebook.get(e).last
    all {
      s.rebook.get(e).stage == 1,
      s.end.get(op) == 0 or op == e or fault == "chain" or fault == "shared",
      s' = { ...s, reserved: s.reserved.union(Set(e)), end: if (op == e) s.end else s.end.set(op, e),
        rebook: s.rebook.setBy(e, r => { ...r, stage: 2 }) }
    }
  }
  action check(e: int): bool = all {
    s.rebook.get(e).stage == 2, not(s.canceled.contains(s.rebook.get(e).last)) or fault == "unchecked",
    s' = { ...s, rebook: s.rebook.setBy(e, r => { ...r, stage: 3 }) }
  }
  action carry(e: int): bool = all {
    s.rebook.get(e).stage == 3, s.own.get(e) == "none",
    s' = { ...s, own: s.own.set(e, "waiting"), held: s.held.set(e, "rebooked") }
  }

  // The ledger is restored to an earlier state.
  action forget = all { fault == "forget", s' = { ...s, end: epochs.mapBy(_ => 0) } }

  action step = any {
    reserve, schedule, confirm, copy, restore, forget,
    { nondet e = epochs.oneOf()
      any { note(e), look(e), cancel(e), claim(e), prove(e), execute(e), revive(e), judge(e), link(e), check(e), carry(e) } },
    s' = s
  }

  // The command runs under one of its operations at most.
  val once = s.ran.size() <= 1
  // Nothing runs a command after the Cell confirmed that it was canceled.
  val canceled = s.told != Set() implies s.ran == Set()
  // An ID from before a restore never runs in the new epoch.
  val former = not(s.stray)
  // The Cells hold and run nothing that the ledger does not know.
  val known = epochs.forall(e => s.own.get(e) != "none" implies s.reserved.contains(e)) and
    s.ran.forall(op => s.end.get(op) == fired) and s.told.forall(op => s.canceled.contains(op))
  val safety = once and canceled and former and known
}
