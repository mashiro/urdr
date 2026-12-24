// Two commands of one App read the state of a stream and commit, while the Cell
// is restored to a backup. The stream has the same version there with other
// events, so that only the epoch tells them apart. A state is therefore the
// epoch that its events come from. One command can also find its outcome in the
// Cell, or come from an event that the App got before. The answer to a commit
// can get lost, and the command then goes on with another attempt. A handler
// also writes timers and steps for its event.
module Epochs {
  pure val fault = "normal"

  type Command = {
    pc: str,
    // The epoch that the attempt began in, and the one of its state.
    pin: int, base: int,
    // The epoch of the outcome that a lookup found, or 0.
    found: int,
    // The epoch of the event that sent the command, or 0.
    cause: int,
    // The epoch that the first attempt began in.
    call: int,
  }

  pure val commands = Set(1, 2)
  pure val idle = { pc: "idle", pin: 0, base: 0, found: 0, cause: 0, call: 0 }

  var cell: int
  // What the App believes to be the epoch.
  var view: int
  // The state that the App keeps for each epoch, or 0.
  var kept: int -> int
  var doing: int -> Command
  // History for the invariants.
  var stored: Set[{ base: int, epoch: int, cause: int, call: int }]
  var written: Set[{ cause: int, epoch: int }]
  var told: Set[{ base: int, found: int }]

  action init = all {
    cell' = 1, view' = 1,
    kept' = Map(1 -> 0, 2 -> 0),
    doing' = commands.mapBy(_ => idle),
    stored' = Set(), written' = Set(), told' = Set(),
  }

  // The fault has one cache, which a new epoch empties.
  def slot(epoch: int): int = if (fault == "cache") 1 else epoch

  action restore = all {
    cell == 1,
    cell' = 2,
    view' = view, kept' = kept, doing' = doing, stored' = stored, written' = written, told' = told,
  }

  // learn reads the contract of the Cell, for whichever command asks.
  action learn = all {
    view' = cell,
    kept' = if (view != cell) kept.set(slot(cell), 0) else kept,
  }

  action notice = all { learn, cell' = cell, doing' = doing, stored' = stored, written' = written, told' = told }

  action start(c: int): bool = {
    val me = doing.get(c)
    all {
      me.pc == "idle",
      me.cause == 0 or me.cause == view or fault == "work",
      doing' = doing.set(c, { ...me, pc: "begun", pin: view, call: view }),
      cell' = cell, view' = view, kept' = kept, stored' = stored, written' = written, told' = told,
    }
  }

  // The Cell grants an event only to the epoch that it has.
  action pull(c: int): bool = all {
    doing.get(c) == idle, view == cell,
    doing' = doing.set(c, { ...idle, cause: cell }),
    cell' = cell, view' = view, kept' = kept, stored' = stored, written' = written, told' = told,
  }

  action lookup(c: int): bool = all {
    doing.get(c).pc == "begun", doing.get(c).found == 0,
    doing' = doing.set(c, { ...doing.get(c), found: cell }),
    cell' = cell, view' = view, kept' = kept, stored' = stored, written' = written, told' = told,
  }

  // The Cell has no event after the kept ones, because the versions agree.
  action read(c: int): bool = {
    val me = doing.get(c)
    val at = kept.get(slot(me.pin))
    all {
      me.pc == "begun",
      doing' = doing.set(c, { ...me, pc: "read", base: if (at != 0) at else cell }),
      cell' = cell, view' = view, kept' = kept, stored' = stored, written' = written, told' = told,
    }
  }

  // A slow reader keeps what it read at any later time.
  action keep(c: int): bool = {
    val me = doing.get(c)
    all {
      me.pc == "read",
      kept' = kept.set(slot(me.pin), me.base),
      cell' = cell, view' = view, doing' = doing, stored' = stored, written' = written, told' = told,
    }
  }

  // A command ends when the Cell has another epoch than the one it began in: an
  // attempt before may have succeeded there. The fault begins again.
  def ended(me: Command): Command =
    if (fault == "again") { ...me, pc: "begun", pin: cell, base: 0, found: 0 } else { ...idle, cause: me.cause }

  // The Cell compares the epoch of the request with its own.
  action commit(c: int, lost: bool): bool = {
    val me = doing.get(c)
    val permit = if (fault == "permit") view else me.pin
    all {
      me.pc == "read", me.found == 0,
      if (permit == cell) all {
        stored' = stored.union(Set({ base: me.base, epoch: cell, cause: me.cause, call: me.call })),
        doing' = doing.set(c, if (lost) { ...me, pc: "begun", base: 0 } else idle),
        view' = view, kept' = kept,
      } else all {
        stored' = stored,
        doing' = doing.set(c, ended(me)),
        learn,
      },
      cell' = cell, written' = written, told' = told,
    }
  }

  // The Cell compares the epoch of the event with its own.
  action note(c: int): bool = {
    val from = doing.get(c).cause
    all {
      from != 0, from == cell or fault == "state",
      written' = written.union(Set({ cause: from, epoch: cell })),
      cell' = cell, view' = view, kept' = kept, doing' = doing, stored' = stored, told' = told,
    }
  }

  // Nothing is committed with a replay, so the App asks for the epoch again.
  action answer(c: int): bool = {
    val me = doing.get(c)
    all {
      me.pc == "read", me.found != 0,
      if (me.pin == cell or fault == "replay") all {
        told' = told.union(Set({ base: me.base, found: me.found })),
        doing' = doing.set(c, idle),
        view' = view, kept' = kept,
      } else all {
        told' = told,
        doing' = doing.set(c, ended(me)),
        learn,
      },
      cell' = cell, stored' = stored, written' = written,
    }
  }

  action step = any {
    { nondet c = commands.oneOf() any { start(c), pull(c), lookup(c), read(c), keep(c), commit(c, false), commit(c, true), answer(c), note(c) } },
    restore, notice,
    all { cell' = cell, view' = view, kept' = kept, doing' = doing, stored' = stored, written' = written, told' = told },
  }

  // Every stored decision comes from the events before it.
  val decided = stored.forall(d => d.base == d.epoch)
  // No work of the former epoch is carried out on the restored Cell.
  val bound = stored.forall(d => d.cause == 0 or d.cause == d.epoch)
  // A replayed outcome comes with the state of its own epoch.
  val answered = told.forall(a => a.base == a.found)
  // A command is not carried out in two epochs, also when its answer got lost.
  val once = stored.forall(d => d.call == d.epoch)
  // Nor are the timers and steps of a former event.
  val noted = written.forall(w => w.cause == w.epoch)
  val safety = decided and bound and answered and once and noted
}
