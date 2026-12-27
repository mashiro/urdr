// A shard holds what two commands wrote. The first appended events 1 and 2
// to stream 0. The second appended event 3 to stream 0 and event 4 to stream
// 1. A subscriber starts at the beginning or at the end of the log between two
// commands. A token names the first and the last event of a command on each
// stream. An operator can clear the lane of the subscriber, which then starts
// again. Within a stream, positions and versions have one order, so the model
// uses event numbers for both.
module Tokens {
  pure val fault = "normal"

  type Range = { first: int, last: int }

  pure val events = 1.to(4)
  pure val streams = 0.to(1)
  pure def streamOf(e: int): int = if (e == 4) 1 else 0
  pure val commands: Set[List[Range]] = Set(
    [{ first: 1, last: 2 }],
    [{ first: 3, last: 3 }, { first: 4, last: 4 }]
  )
  pure def written(c: List[Range]): Set[int] =
    c.indices().map(i => c[i].first.to(c[i].last)).flatten()
  // No stream is parked. Event numbers start at 1.
  pure val none: int -> int = streams.mapBy(s => 0)

  var ack: int
  var parked: int -> int
  var count: int
  var handled: Set[int]
  var started: bool
  var start: int
  // The events that the subscriber has to handle.
  var gets: Set[int]

  action init = all {
    ack' = 0,
    parked' = none,
    count' = 0,
    handled' = Set(),
    started' = false,
    start' = 0,
    gets' = Set(),
  }

  // A lane counts its parked streams and reads them only if there are any.
  def held(s: int): int = if (count == 0) 0 else parked.get(s)

  // Parking covers how grants interleave. Here one step handles an event and
  // acknowledges it, or parks its stream.
  action pass = {
    val e = ack + 1
    val s = streamOf(e)
    all {
      started,
      ack < 4,
      ack' = e,
      any {
        all {
          held(s) == 0,
          handled' = handled.union(Set(e)),
          parked' = parked,
          count' = count,
        },
        all {
          held(s) == 0,
          handled' = handled,
          parked' = parked.set(s, e),
          count' = count + (if (parked.get(s) == 0) 1 else 0),
        },
        all {
          held(s) != 0,
          handled' = handled,
          parked' = parked,
          count' = count,
        },
      },
      started' = started,
      start' = start,
      gets' = gets,
    }
  }

  action retry(s: int): bool = {
    val e = held(s)
    val rest = (e + 1).to(ack).filter(d => streamOf(d) == s)
    // The first event of the rest, or 0 if nothing is left.
    val following = rest.fold(0, (least, d) => if (least == 0 or d < least) d else least)
    all {
      started,
      e != 0,
      handled' = handled.union(Set(e)),
      parked' = parked.set(s, following),
      count' = count - (if (following == 0) 1 else 0),
      ack' = ack,
      started' = started,
      start' = start,
      gets' = gets,
    }
  }

  // The count goes with the lane. The parked streams stay behind. What the
  // subscriber did before says nothing about its next range.
  action clear = all {
    started,
    started' = false,
    ack' = 0,
    count' = 0,
    handled' = Set(),
    parked' = parked,
    start' = start,
    gets' = gets,
  }

  // One transaction creates the lane and clears what a former one left behind.
  action begin(at: int): bool = all {
    not(started),
    started' = true,
    start' = if (fault == "start") 0 else at,
    ack' = at,
    parked' = if (fault == "leftover") parked else none,
    count' = 0,
    gets' = events.filter(e => e > at),
    handled' = handled,
  }

  action step = any {
    pass,
    { nondet s = streams.oneOf() retry(s) },
    { nondet at = Set(0, 2, 4).oneOf() begin(at) },
    clear,
    all {
      ack' = ack, parked' = parked, count' = count, handled' = handled,
      started' = started, start' = start, gets' = gets,
    },
  }

  // The status of one range for the subscriber.
  def rangeStatus(r: Range): str = {
    val s = streamOf(r.first)
    if (not(started)) "waiting"
    else if (r.first <= start) "outOfRange"
    else if (r.last > ack) "waiting"
    else if (held(s) != 0 and held(s) <= r.last and fault != "parked") "waiting"
    else "passed"
  }
  def status(c: List[Range]): str = {
    val sides = if (fault == "side") Set(0) else c.indices()
    val found = sides.map(i => rangeStatus(c[i]))
    if (found.contains("outOfRange")) "outOfRange"
    else if (found.contains("waiting")) "waiting"
    else "passed"
  }

  // A wait ends only once the subscriber has handled everything the command wrote.
  val covered = commands.forall(c =>
    status(c) == "passed" implies written(c).subseteq(handled))
  // The subscriber refuses a wait exactly when it never gets a part of the command.
  val inRange = started implies commands.forall(c =>
    (status(c) == "outOfRange") iff not(written(c).subseteq(gets)))
  // A subscriber that has caught up leaves no wait behind.
  val settled = (started and ack == 4 and parked == none) implies
    commands.forall(c => status(c) != "waiting")
  // It has then handled every event after its start.
  val complete = (started and ack == 4 and streams.forall(s => held(s) == 0))
    implies gets.subseteq(handled)
  val safety = covered and inRange and settled and complete
}
