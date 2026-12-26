// Two processes ask the Cell for one piece of work, which it leases to one of
// them. The answer can get lost, and a request can arrive long after its process
// gave up on the answer. Every request has an ID that its process made.
//
// "events" is the work of a shard. Such a request is sent once. When its answer is
// lost, the process ends the lease of the request, if there is one, and asks anew.
// "timer" is an attempt of a scheduled command. The process repeats the same
// request, gets the attempt that the Cell gave it and ends that. The Cell gives an
// attempt to a request once.
//
// Only a request that arrives after its process gave up can leave a lease that
// nobody uses. It ends with its time.
module LostLeases {
  pure val fault = "normal"

  // lease is the request that has the work, or 0, and over tells that its time has
  // passed. flight are the requests that can still arrive, and answers the ones
  // that were granted. used are all requests that ever had the lease.
  type State = { work: str, asked: str -> int, mode: str -> str, flight: Set[int], answers: Set[int],
    lease: int, over: bool, used: Set[int], late: Set[int], stolen: bool, revived: bool, repeated: bool }
  var s: State

  pure val processes = Set("a", "b")
  pure def first(p: str): int = if (p == "a") 1 else 3
  pure def owner(id: int): str = if (id <= 2) "a" else "b"

  action init = {
    nondet work = Set("events", "timer").oneOf()
    s' = { work: work, asked: processes.mapBy(_ => 0), mode: processes.mapBy(_ => "idle"), flight: Set(), answers: Set(),
      lease: 0, over: false, used: Set(), late: Set(), stolen: false, revived: false, repeated: false }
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
    val own = s.work == "timer" and s.lease == id
    if (own and (not(s.over) or fault == "revive"))
      s' = { ...s, flight: flight, answers: s.answers.union(Set(id)), over: false, revived: s.revived or s.over, repeated: true }
    else if (fault == "share" and s.lease != 0 and not(s.over))
      s' = { ...s, flight: flight, answers: s.answers.union(Set(id)), stolen: true }
    else if ((s.lease == 0 or s.over) and (s.work == "events" or not(s.used.contains(id)) or fault == "again"))
      s' = { ...s, flight: flight, answers: s.answers.union(Set(id)), lease: id, over: false, used: s.used.union(Set(id)),
        late: if (follows(id) or fault == "again") s.late else s.late.union(Set(id)) }
    else
      s' = { ...s, flight: flight }
  }

  // A process that has repeated its request only ends what it gets.
  action receive(p: str): bool = {
    val id = s.asked.get(p)
    all {
      Set("asks", "repeats").contains(s.mode.get(p)), s.answers.contains(id),
      s' = { ...s, mode: s.mode.set(p, if (s.mode.get(p) == "asks") "works" else "ends") }
    }
  }

  // The answer is lost, also if it was that there is no work.
  action lose(p: str): bool = {
    val id = s.asked.get(p)
    all {
      Set("asks", "repeats").contains(s.mode.get(p)),
      if (fault == "forget") s' = { ...s, mode: s.mode.set(p, "idle") }
      else if (s.work == "timer") s' = { ...s, mode: s.mode.set(p, "repeats"), answers: s.answers.exclude(Set(id)), flight: s.flight.union(Set(id)) }
      else s' = { ...s, mode: s.mode.set(p, "ends") }
    }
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
    Set("asks", "repeats").contains(s.mode.get(p)), not(s.flight.contains(s.asked.get(p))), s.lease != s.asked.get(p) or s.over,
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
  // A lease whose time has passed stays over.
  val ended = not(s.revived)
  // These only show that a state is reached.
  val late = fault == "late" implies s.late == Set()
  val repeated = fault == "repeated" implies not(s.repeated)
  val safety = free and apart and ended and late and repeated
}
