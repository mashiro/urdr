// A handler reads a state, and a process of a former release refuses it, because the
// stream has an event that this release does not know. The event of the handler waits for
// a process that knows the other one. It did not fail, and its stream takes none of the
// room for streams that wait after a failure. So any number of them can wait, and the
// former release goes on with the other streams.
//
// The failure names the unknown event. The Cell offers the event only to a process that
// says that it knows this one. A process learns what the Cell waits for with its next
// pull, and then says so if it does.
//
// A process can be wrong about that. It then gets the event, cannot handle it, and says no
// more that it knows the other one until the emission contract changes, or until it handles
// an event that has waited for the same reason. After that a process of any release says
// that it can go on, because the reason may have gone for the others too.
//
// The reason can go. The unknown event can be of another stream, which is deleted. So
// everybody gets such an event again after a while. An event of the same stream goes with
// it. After a resume everybody gets each event once, because a handler can need less now.
module LaterWork {
  pure val fault = "normal"
  pure val limit = 1

  pure val processes = Set("a", "b", "c")
  // The release of each process, or 0 while it does not run. Release 2 knows the event.
  // Release 3 is a former one too, but says that it knows the event.
  var release: str -> int
  // Whether the process has learned that the Cell waits for a process that knows it.
  var told: str -> bool
  // Whether the stream still has the unknown event.
  var unknown: bool
  // Whether the unknown event is of another stream than the one of the handler.
  var elsewhere: bool
  // The event waits for a process that knows the other one. Everybody gets it when it is
  // due.
  var waits: bool
  var due: bool
  // Other streams that wait for the same reason.
  var others: int
  var failures: int
  var done: bool
  var stopped: bool
  // History: a process got the event again that cannot handle it, and for how many periods
  // each one that can did not get it.
  var useless: bool
  var denied: str -> int
  // How often a process has said that it knows the event, got one, and could not handle it
  // since the emission contract changed or it handled another one with the same reason.
  var vain: str -> int
  // Whether it has handled such another one.
  var hopes: str -> bool

  action init = {
    nondet far = Set(true, false).oneOf()
    all {
      release' = processes.mapBy(p => if (p == "a") 1 else 0), told' = processes.mapBy(_ => false),
      unknown' = false, elsewhere' = far, waits' = false, due' = false, others' = 0, failures' = 0,
      done' = false, stopped' = false, useless' = false, denied' = processes.mapBy(_ => 0),
      vain' = processes.mapBy(_ => 0),
      hopes' = processes.mapBy(_ => false),
    }
  }

  action keepProcesses = all { release' = release, told' = told }
  action keepEvent = all { unknown' = unknown, elsewhere' = elsewhere, waits' = waits, due' = due, failures' = failures, done' = done, stopped' = stopped }
  action keepRest = all { others' = others, useless' = useless, denied' = denied, vain' = vain, hopes' = hopes }

  // Processes of both releases come and go, in any order.
  action start(p: str, r: int): bool = all {
    release.get(p) == 0, release' = release.set(p, r), told' = told.set(p, false), keepEvent,
    others' = others, useless' = useless, denied' = denied.set(p, 0), vain' = vain.set(p, 0),
    hopes' = hopes.set(p, false),
  }
  action stop(p: str): bool = all { release.get(p) != 0, release' = release.set(p, 0), told' = told, keepEvent,
    others' = others, useless' = useless, denied' = denied.set(p, 0), vain' = vain.set(p, 0), hopes' = hopes.set(p, false) }

  // Release 2 stores its event. Later the other stream can be deleted.
  action store = all {
    not(unknown), unknown' = true, elsewhere' = elsewhere, waits' = waits, due' = due, failures' = failures,
    done' = done, stopped' = stopped, keepProcesses, keepRest,
  }
  action delete = all {
    unknown, elsewhere, unknown' = false, elsewhere' = elsewhere, waits' = waits, due' = due, failures' = failures,
    done' = done, stopped' = stopped, keepProcesses, keepRest,
  }
  action another = all { others < 2, others' = others + 1, useless' = useless, denied' = denied, vain' = vain, hopes' = hopes, keepProcesses, keepEvent }

  def handles(p: str): bool = release.get(p) == 2 or not(unknown)
  def says(p: str): bool = told.get(p) and
    (release.get(p) == 2 or (release.get(p) == 3 or hopes.get(p)) and (vain.get(p) == 0 or fault == "stubborn"))
  def gets(p: str): bool = release.get(p) != 0 and not(done) and not(stopped) and
    (not(waits) or due or says(p) or fault == "eager")

  // A process pulls. It learns the name of the event for which something waits.
  action ask(p: str): bool = all {
    release.get(p) != 0, waits, told' = if (fault == "untold") told else told.set(p, true), release' = release,
    keepEvent, keepRest,
  }

  // A process that can handle the event gets it after one such period at the latest.
  val offered = processes.forall(p => denied.get(p) < 2)

  // The time after which everybody gets an event passes, and all processes pull.
  action wait = all {
    not(done), offered, due' = (due or waits and elsewhere and fault != "forever"),
    denied' = processes.mapBy(p => if (release.get(p) != 0 and handles(p) and not(gets(p))) denied.get(p) + 1 else 0),
    told' = if (fault == "untold") told else processes.mapBy(p => told.get(p) or waits and release.get(p) != 0),
    release' = release, unknown' = unknown, elsewhere' = elsewhere, waits' = waits, failures' = failures,
    done' = done, stopped' = stopped, useless' = useless, others' = others, vain' = vain, hopes' = hopes,
  }
  action resume = all {
    due' = waits, unknown' = unknown, elsewhere' = elsewhere, waits' = waits, failures' = failures, done' = done,
    stopped' = stopped, keepProcesses, keepRest,
  }

  action change = all {
    vain' = processes.mapBy(_ => 0), others' = others, useless' = useless, denied' = denied, hopes' = hopes, keepProcesses, keepEvent,
  }
  // The process handles another event that waited for the same reason.
  action sibling(p: str): bool = all {
    release.get(p) != 0, waits, others > 0, others' = others - 1, vain' = vain.set(p, 0), hopes' = hopes.set(p, true),
    useless' = useless, denied' = denied, keepProcesses, keepEvent,
  }

  action take(p: str): bool = all {
    gets(p), keepProcesses, unknown' = unknown, elsewhere' = elsewhere, due' = false, others' = others, denied' = processes.mapBy(_ => 0),
    if (handles(p)) all { done' = true, waits' = false, failures' = failures, stopped' = stopped, useless' = useless, vain' = vain, hopes' = hopes }
    else {
      val failed = if (fault == "counts") failures + 1 else failures
      all { done' = done, waits' = true, failures' = failed, stopped' = failed > limit,
        useless' = (useless or waits and not(due) and not(says(p))),
        vain' = if (waits and not(due) and says(p) and vain.get(p) < 2) vain.set(p, vain.get(p) + 1) else vain,
        hopes' = hopes }
    },
  }

  action step = any {
    { nondet p = processes.oneOf() any {
      { nondet r = Set(1, 2, 3).oneOf() start(p, r) },
      stop(p), take(p), ask(p), sibling(p),
    } },
    store, delete, another, wait, resume, change,
    all { keepProcesses, keepEvent, keepRest },
  }

  // Nobody gets it in vain, except when the reason can have gone.
  val direct = not(useless)
  // A process that is wrong about what it knows finds out with the first event.
  val once = processes.forall(p => vain.get(p) < 2)
  // Nobody gives up on an event that did not fail.
  val patient = not(stopped)
  // The shard takes its next event, however many streams wait for release 2.
  val free = (if (fault == "room") others else 0) < limit
  val safety = offered and direct and once and patient and free
}
