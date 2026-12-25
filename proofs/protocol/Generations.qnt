// A subscriber has a lane on each of two shards and one marker. Its deliveries
// take the generation of the lane, and a failure counts only in the generation of
// the marker. An operator can clear lanes, and a damaged backup can lose the
// marker, several times and while the clock goes back.
//
// Holds has the pause. Here a pause, a resume, a new handler version and Isolate
// are one step, because each writes the marker and every lane at one moment.
module Generations {
  // The checker replaces this line to inject a fault.
  pure val fault = "normal"

  // A generation of zero in the marker is none, and -1 is a missing lane or no
  // failure. A failure also has the number of the change before it, which no
  // storage knows.
  type Failure = { generation: int, change: int }
  type State = {
    marker: int,
    lanes: int -> int,
    failures: int -> Failure,
    clock: int,
    changes: int,
    losses: int,
    // Whether the marker was lost since the last change.
    lost: bool
  }
  var s: State

  pure val shards = Set(1, 2)
  pure val none: Failure = { generation: -1, change: -1 }
  // No count of changes reaches a time.
  pure val times = Set(10, 20)
  pure def larger(a: int, b: int): int = if (a > b) a else b

  action init = s' = {
    marker: 0,
    lanes: shards.mapBy(_ => 0),
    failures: shards.mapBy(_ => none),
    clock: 10,
    changes: 0,
    losses: 0,
    lost: false
  }

  def reached: int = shards.fold(-1, (n, j) => larger(n, s.lanes.get(j)))

  // A marker that is behind the lanes goes on after the clock and the lanes.
  action change = {
    val from = if (reached <= s.marker) s.marker
      else if (fault == "count") s.marker
      else if (fault == "clock") s.clock
      else larger(s.clock, reached)
    all {
      s.changes < 4,
      s' = { ...s,
        marker: from + 1,
        lanes: shards.mapBy(j =>
          val at = s.lanes.get(j)
          if (at < 0) at else if (fault == "apart") at + 1 else from + 1),
        changes: s.changes + 1,
        lost: false }
    }
  }

  // A lane that is missing starts as the marker says, or else the other lane. The
  // failures of the former lane describe a position that is lost.
  action start = all {
    shards.exists(j => s.lanes.get(j) < 0),
    s' = { ...s,
      lanes: shards.mapBy(j =>
        if (s.lanes.get(j) >= 0) s.lanes.get(j)
        else if (fault == "fresh") 0
        else if (s.marker > 0) s.marker
        else larger(reached, 0)),
      failures: shards.mapBy(j =>
        if (s.lanes.get(j) >= 0 or fault == "leftover") s.failures.get(j) else none) }
  }

  action reject(j) = all {
    s.lanes.get(j) >= 0,
    s' = { ...s, failures: s.failures.set(j, { generation: s.lanes.get(j), change: s.changes }) }
  }

  action clear(j) = all {
    s.losses < 3,
    s.lanes.get(j) >= 0,
    s' = { ...s, lanes: s.lanes.set(j, -1), losses: s.losses + 1 }
  }

  action lose = all {
    s.losses < 3,
    s.marker > 0,
    s' = { ...s, marker: 0, losses: s.losses + 1, lost: true }
  }

  action tick(time) = s' = { ...s, clock: time }

  action step = {
    nondet j = shards.oneOf()
    nondet time = times.oneOf()
    any {
      change,
      start,
      reject(j),
      clear(j),
      lose,
      tick(time),
      s' = s
    }
  }

  // A failure of a delivery is listed, and its worker can give the event up. An
  // operator has to pause or resume a subscriber that lost its marker.
  val agree = s.lost or shards.forall(j => s.lanes.get(j).in(Set(-1, s.marker)))
  // A failure from before a change does not count.
  val outdated = s.lost or shards.forall(j =>
    s.lanes.get(j) >= 0 and s.failures.get(j).generation == s.marker implies s.failures.get(j).change == s.changes)
  val safety = agree and outdated
}
