// A handler decides a command, and a process of a former release refuses it, because
// the stream has an event that this release does not know. The event of the handler
// waits for a process of a later release. It did not fail.
//
// A process that has refused one is behind. It gets no such event for a while, so that a
// later process has it at the first try. When nobody has taken the event for some time,
// it gets it all the same, because the reason can have gone: the stream was deleted, or
// the unknown event does not matter any more. It must not wait until the process has
// refused nothing for a while, because other events can go on being refused.
module LaterWork {
  pure val fault = "normal"
  pure val limit = 1

  pure val processes = Set("a", "b", "c")
  // The release of each process, or 0 while it does not run.
  var release: str -> int
  var behind: str -> bool
  // The first release that can handle the event.
  var needs: int
  // The event waits for a later release than the one that had it last, and has waited
  // for so long that everybody gets it.
  var later: bool
  var overdue: bool
  var failures: int
  var done: bool
  var stopped: bool
  // History: a process got the event again too soon, and for how many periods
  // one that can handle the event did not get it.
  var useless: bool
  var denied: int

  action init = all {
    release' = processes.mapBy(p => if (p == "a") 1 else 0), behind' = processes.mapBy(_ => false),
    needs' = 1, later' = false, overdue' = false, failures' = 0, done' = false, stopped' = false, useless' = false, denied' = 0,
  }

  action keepHistory = all { useless' = useless, denied' = denied }
  action keepEvent = all { needs' = needs, later' = later, overdue' = overdue, failures' = failures, done' = done, stopped' = stopped }

  // Processes of both releases come and go, in any order.
  action start(p: str, r: int): bool = all {
    release.get(p) == 0, release' = release.set(p, r), behind' = behind.set(p, false), keepEvent, keepHistory,
  }
  action stop(p: str): bool = all { release.get(p) != 0, release' = release.set(p, 0), behind' = behind, keepEvent, keepHistory }

  // The new release stores its event in the stream of the command, or the stream goes.
  action change(n: int): bool = all {
    needs' = n, release' = release, behind' = behind, later' = later, overdue' = overdue, failures' = failures, done' = done, stopped' = stopped, keepHistory,
  }
  // The process refuses another event, or none for a while.
  action other(p: str, refuses: bool): bool = all {
    release.get(p) != 0, behind' = behind.set(p, refuses), release' = release, keepEvent, keepHistory,
  }

  def gets(p: str): bool = release.get(p) != 0 and not(done) and not(stopped) and
    (not(later) or overdue or not(behind.get(p)) or fault == "eager")

  // Nobody has taken the event for the time that it is kept for a later process.
  action wait = all {
    not(done), denied < 2, overdue' = (later and fault != "forever"),
    denied' = if (processes.exists(p => release.get(p) >= needs and not(gets(p)))) denied + 1 else 0,
    release' = release, behind' = behind, needs' = needs, later' = later, failures' = failures, done' = done, stopped' = stopped, useless' = useless,
  }

  action take(p: str): bool = all {
    gets(p), release' = release, needs' = needs, overdue' = false, denied' = 0,
    if (release.get(p) >= needs) all { done' = true, later' = false, behind' = behind, failures' = failures, stopped' = stopped, useless' = useless }
    else {
      val failed = if (fault == "counts") failures + 1 else failures
      all { done' = done, later' = true, behind' = behind.set(p, true), failures' = failed, stopped' = failed > limit,
        useless' = (useless or (later and behind.get(p) and not(overdue))) }
    },
  }

  action step = any {
    { nondet p = processes.oneOf() any {
      { nondet r = Set(1, 2).oneOf() start(p, r) },
      stop(p), take(p),
      { nondet refuses = Set(true, false).oneOf() other(p, refuses) },
    } },
    { nondet n = Set(1, 2).oneOf() change(n) },
    wait,
    all { release' = release, behind' = behind, keepEvent, keepHistory },
  }

  // A process that can handle the event gets it after one such period at the latest.
  val offered = denied < 2
  // A process that is behind does not take the turn of a later one.
  val direct = not(useless)
  // Nobody gives up on an event that did not fail.
  val patient = not(stopped)
  val safety = offered and direct and patient
}
