// Two processes ask the Cell for the work of a shard, which it leases to one of
// them. The answer can get lost, and a request can arrive long after its process
// gave up on the answer. Every request has an ID that its process made. It is sent
// once. When its answer is lost, the process ends the lease of the request, if
// there is one, and asks anew.
//
// Only a request that arrives after its process gave up can leave a lease that
// nobody uses. It ends with its time.
module LostLeases {
  pure val fault = "normal"

  // lease is the request that has the work, or 0, and over tells that its time has
  // passed. flight are the requests that can still arrive, and answers the ones
  // that were granted.
  type State = { asked: str -> int, mode: str -> str, flight: Set[int], answers: Set[int],
    lease: int, over: bool, late: Set[int], stolen: bool }
  var s: State

  pure val processes = Set("a", "b")
  pure def first(p: str): int = if (p == "a") 1 else 3
  pure def owner(id: int): str = if (id <= 2) "a" else "b"

  action init = {
    s' = { asked: processes.mapBy(_ => 0), mode: processes.mapBy(_ => "idle"), flight: Set(), answers: Set(),
      lease: 0, over: false, late: Set(), stolen: false }
  }

  action ask(p: str): bool = {
    val id = if (s.asked.get(p) == 0) first(p) else s.asked.get(p) + 1
    all {
      s.mode.get(p) == "idle", id <= first(p) + 1,
      s' = { ...s, asked: s.asked.set(p, id), mode: s.mode.set(p, "asks"), flight: s.flight.union(Set(id)) }
    }
  }

  // Whether the process of a request still waits for it or knows of its lease.
  def follows(id: int): bool = s.asked.get(owner(id)) == id and s.mode.get(owner(id)) != "idle"

  action arrive(id: int): bool = all {
    s.flight.contains(id),
    val flight = s.flight.exclude(Set(id))
    if (fault == "share" and s.lease != 0 and not(s.over))
      s' = { ...s, flight: flight, answers: s.answers.union(Set(id)), stolen: true }
    else if (s.lease == 0 or s.over)
      s' = { ...s, flight: flight, answers: s.answers.union(Set(id)), lease: id, over: false,
        late: if (follows(id)) s.late else s.late.union(Set(id)) }
    else
      s' = { ...s, flight: flight }
  }

  action receive(p: str): bool = {
    val id = s.asked.get(p)
    all {
      s.mode.get(p) == "asks", s.answers.contains(id),
      s' = { ...s, mode: s.mode.set(p, "works") }
    }
  }

  // The answer is lost, also if it was that there is no work.
  action lose(p: str): bool = all {
    s.mode.get(p) == "asks",
    s' = { ...s, mode: s.mode.set(p, if (fault == "forget") "idle" else "ends") }
  }

  // The process ends the lease of its request, after a lost answer or its work.
  action end(p: str): bool = {
    val id = s.asked.get(p)
    val live = s.lease != 0 and not(s.over)
    all {
      Set("ends", "works").contains(s.mode.get(p)),
      if (s.lease == id or fault == "any")
        s' = { ...s, mode: s.mode.set(p, "idle"), lease: 0, over: false, stolen: s.stolen or live and s.lease != id }
      else
        s' = { ...s, mode: s.mode.set(p, "idle") }
    }
  }

  // The Cell answered the request, and there was no work for it.
  action nothing(p: str): bool = all {
    s.mode.get(p) == "asks", not(s.flight.contains(s.asked.get(p))), s.lease != s.asked.get(p) or s.over,
    s' = { ...s, mode: s.mode.set(p, "idle") }
  }

  action expire = all { s.lease != 0, not(s.over), s' = { ...s, over: true } }

  action step = {
    nondet p = processes.oneOf()
    nondet id = 1.to(4).oneOf()
    any { ask(p), arrive(id), receive(p), lose(p), end(p), nothing(p), expire, s' = s }
  }

  // A lease in its time has a process that uses or ends it.
  val free = s.lease != 0 and not(s.over) implies follows(s.lease) or s.late.contains(s.lease)
  // No process gets or ends the lease of another one.
  val apart = not(s.stolen)
  // This only shows that a state is reached.
  val late = fault == "late" implies s.late == Set()
  val safety = free and apart and late
}
