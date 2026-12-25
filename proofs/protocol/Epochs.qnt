// Two commands read the state of a stream and commit, while the Cell is restored
// to a backup. The stream has the same version there with other events, so that
// only the epoch tells them apart. A state is therefore the epoch that its
// events come from. An App belongs to the epoch that it was opened in, and one
// opened before goes on after the restore. A command can find its outcome in the
// Cell, lose the answer to a commit, or come from an event that an App got
// before. Its handler can send it through another App, and also writes timers
// and steps for its event.
module Epochs {
  pure val fault = "normal"

  type Command = {
    pc: str,
    app: int,
    // The epoch of the state that the command decides on.
    base: int,
    // The epoch of the outcome that a lookup found, or 0.
    found: int,
    // The epoch of the event that sent the command, or 0.
    cause: int,
    // The epoch that the first attempt began in.
    call: int,
  }

  pure val commands = Set(1, 2)
  pure val apps = Set(1, 2)
  pure val idle = { pc: "idle", app: 0, base: 0, found: 0, cause: 0, call: 0 }

  var cell: int
  // The epoch that each App was opened in, or 0.
  var opened: int -> int
  // The state that each App keeps, or 0.
  var kept: int -> int
  var doing: int -> Command
  // History for the invariants.
  var stored: Set[{ base: int, epoch: int, cause: int, call: int }]
  var written: Set[{ cause: int, epoch: int }]
  var told: Set[{ base: int, found: int }]

  action init = all {
    cell' = 1, opened' = Map(1 -> 1, 2 -> 0),
    kept' = apps.mapBy(_ => 0),
    doing' = commands.mapBy(_ => idle),
    stored' = Set(), written' = Set(), told' = Set(),
  }

  // The fault has one cache for all Apps of the process.
  def slot(app: int): int = if (fault == "cache") 1 else app

  // The Cell compares the epoch of the App with its own on every call.
  def answers(app: int): bool = opened.get(app) == cell or fault == "read"

  action restore = all {
    cell == 1,
    cell' = 2,
    opened' = opened, kept' = kept, doing' = doing, stored' = stored, written' = written, told' = told,
  }

  action open(app: int): bool = all {
    opened.get(app) == 0,
    opened' = opened.set(app, cell),
    cell' = cell, kept' = kept, doing' = doing, stored' = stored, written' = written, told' = told,
  }

  // The App compares the epoch of the event with its own. It cannot know the
  // one of the Cell, which refuses the command later.
  action start(c: int, app: int): bool = {
    val me = doing.get(c)
    all {
      me.pc == "idle", opened.get(app) != 0,
      me.cause == 0 or me.cause == opened.get(app) or fault == "work",
      doing' = doing.set(c, { ...me, pc: "begun", app: app, call: opened.get(app) }),
      cell' = cell, opened' = opened, kept' = kept, stored' = stored, written' = written, told' = told,
    }
  }

  action pull(c: int, app: int): bool = all {
    doing.get(c) == idle, opened.get(app) == cell,
    doing' = doing.set(c, { ...idle, cause: cell }),
    cell' = cell, opened' = opened, kept' = kept, stored' = stored, written' = written, told' = told,
  }

  action lookup(c: int): bool = {
    val me = doing.get(c)
    all {
      me.pc == "begun", me.found == 0, answers(me.app),
      doing' = doing.set(c, { ...me, found: cell }),
      cell' = cell, opened' = opened, kept' = kept, stored' = stored, written' = written, told' = told,
    }
  }

  // The Cell has no event after the kept ones, because the versions agree. A
  // speculative command decides on the kept state without a call.
  action read(c: int, ahead: bool): bool = {
    val me = doing.get(c)
    val at = kept.get(slot(me.app))
    all {
      me.pc == "begun",
      if (ahead) at != 0 else answers(me.app),
      doing' = doing.set(c, { ...me, pc: "read", base: if (at != 0) at else cell }),
      cell' = cell, opened' = opened, kept' = kept, stored' = stored, written' = written, told' = told,
    }
  }

  // A slow reader keeps what it read at any later time.
  action keep(c: int): bool = {
    val me = doing.get(c)
    all {
      me.pc == "read",
      kept' = kept.set(slot(me.app), me.base),
      cell' = cell, opened' = opened, doing' = doing, stored' = stored, written' = written, told' = told,
    }
  }

  // A refusal ends the command, because an attempt before may have succeeded.
  // The fault sends it again through an App of the current epoch.
  action refuse(c: int, app: int): bool = {
    val me = doing.get(c)
    all {
      me.pc != "idle", not(answers(me.app)),
      if (fault == "again") all {
        opened.get(app) == cell,
        doing' = doing.set(c, { ...me, pc: "begun", app: app, base: 0, found: 0 }),
      } else doing' = doing.set(c, { ...idle, cause: me.cause }),
      cell' = cell, opened' = opened, kept' = kept, stored' = stored, written' = written, told' = told,
    }
  }

  action commit(c: int, lost: bool): bool = {
    val me = doing.get(c)
    all {
      me.pc == "read", me.found == 0,
      opened.get(me.app) == cell or fault == "permit",
      stored' = stored.union(Set({ base: me.base, epoch: cell, cause: me.cause, call: me.call })),
      doing' = doing.set(c, if (lost) { ...me, pc: "begun", base: 0 } else idle),
      cell' = cell, opened' = opened, kept' = kept, written' = written, told' = told,
    }
  }

  // The Cell compares the epoch of the event with its own too, because the
  // handler can write through a later App.
  action note(c: int, app: int): bool = {
    val from = doing.get(c).cause
    all {
      from != 0, opened.get(app) == cell, from == cell or fault == "state",
      written' = written.union(Set({ cause: from, epoch: cell })),
      cell' = cell, opened' = opened, kept' = kept, doing' = doing, stored' = stored, told' = told,
    }
  }

  // The state that belongs to a replayed outcome is read after it.
  action answer(c: int): bool = {
    val me = doing.get(c)
    all {
      me.pc == "read", me.found != 0,
      told' = told.union(Set({ base: me.base, found: me.found })),
      doing' = doing.set(c, idle),
      cell' = cell, opened' = opened, kept' = kept, stored' = stored, written' = written,
    }
  }

  action step = any {
    {
      nondet c = commands.oneOf()
      nondet app = apps.oneOf()
      any {
        start(c, app), pull(c, app), lookup(c), read(c, false), read(c, true), keep(c), refuse(c, app),
        commit(c, false), commit(c, true), answer(c), note(c, app)
      }
    },
    { nondet app = apps.oneOf() open(app) },
    restore,
    all { cell' = cell, opened' = opened, kept' = kept, doing' = doing, stored' = stored, written' = written, told' = told },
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
