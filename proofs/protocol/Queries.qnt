// Processes keep the events they have read and query one shard for later ones.
// The shard is restored up to two times, from the first backup or a later one,
// or gets a new epoch in place. Afterwards the log can be shorter, as long or
// longer than what a process kept, with other events in the same places. Three
// events are enough for a log that is longer and different.
//
// Restore has the epochs of events and the transactions that write. Here Isolate
// is one step, because no query answers between its steps.
module Queries {
  // The checker replaces this line to inject a fault.
  pure val fault = "normal"

  type State = {
    log: List[int],
    epoch: int,
    phase: str,
    // The rest lies outside the storage.
    backup: { log: List[int], epoch: int },
    restores: int,
    fresh: int,
    events: int,
    opened: int -> int,
    kept: int -> List[int],
    // Processes that compared the epoch and have not queried yet.
    checked: Set[int]
  }
  var s: State

  pure val processes = Set(1, 2)

  action init = s' = {
    log: [1],
    epoch: 0,
    phase: "open",
    backup: { log: [1], epoch: 0 },
    restores: 0,
    fresh: 0,
    events: 1,
    opened: processes.mapBy(_ => 0),
    kept: processes.mapBy(_ => [1]),
    checked: Set()
  }

  action save = all {
    s.phase == "open",
    s' = { ...s, backup: { log: s.log, epoch: s.epoch } }
  }

  action restore = all {
    s.restores < 2,
    s' = { ...s, log: s.backup.log, epoch: s.backup.epoch, phase: "restored", restores: s.restores + 1 }
  }

  action isolate = all {
    s.fresh < 2,
    s' = { ...s, epoch: s.fresh + 1, fresh: s.fresh + 1, phase: "isolated" }
  }

  action resume = all {
    s.phase == "isolated",
    s' = { ...s, phase: "open" }
  }

  action open(p) = all {
    s.phase == "open",
    s' = { ...s, opened: s.opened.set(p, s.epoch), kept: s.kept.set(p, s.log), checked: s.checked.exclude(Set(p)) }
  }

  action add(p) = all {
    s.phase == "open",
    s.opened.get(p) == s.epoch,
    s.log.length() < 3,
    s' = { ...s,
      log: s.log.append(s.events + 1),
      events: s.events + 1,
      kept: s.kept.set(p, s.log.append(s.events + 1)) }
  }

  // The fault compares the epoch in a statement of its own.
  action check(p) = all {
    fault == "apart",
    s.opened.get(p) == s.epoch,
    s' = { ...s, checked: s.checked.union(Set(p)) }
  }

  // A process answers with the events it kept and those that the query finds
  // after them, maybe none. Without the epoch the storage could only refuse to
  // go on after more events than it has. The fault "tail" compares the epoch when
  // the query finds nothing and trusts one that finds events.
  def answers(p: int): bool = {
    val kept = s.kept.get(p).length()
    kept <= s.log.length() and (s.opened.get(p) == s.epoch or fault == "query"
      or fault == "tail" and kept < s.log.length()
      or p.in(s.checked))
  }

  action query(p) = all {
    answers(p),
    s' = { ...s, checked: s.checked.exclude(Set(p)),
      kept: s.kept.set(p, s.kept.get(p).concat(s.log.slice(s.kept.get(p).length(), s.log.length()))) }
  }

  action step = {
    nondet p = processes.oneOf()
    any {
      save,
      restore,
      isolate,
      resume,
      open(p),
      add(p),
      check(p),
      query(p),
      s' = s
    }
  }

  // Every answer is the log. The operator stops the processes between the restore
  // and Isolate, when nothing can tell the storage from the original.
  val current = s.phase == "restored" or processes.forall(p =>
    answers(p) implies s.kept.get(p) == s.log.slice(0, s.kept.get(p).length()))
  val safety = current
}
