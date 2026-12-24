// A shard holds what two commands wrote. The first appended events 1 and 2
// to stream 0. The second appended event 3 to stream 0 and event 4 to stream
// 1. One subscriber reads the log from its beginning. A copy starts from it,
// or from the end of the log between two commands. A token names the first and
// the last event of a command on each stream. An operator can clear the lane of
// the copy, which then starts again. The copy also has a lane on another shard,
// which that operator clears too or leaves. Within a stream, positions and versions
// have one order, so the model uses event numbers for both.
module Tokens {
  pure val fault = "normal"

  type Range = { first: int, last: int }

  pure val subs = Set("source", "copy")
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

  var ack: str -> int
  var parked: str -> (int -> int)
  var count: str -> int
  var handled: str -> Set[int]
  var started: bool
  var start: int
  var inherited: int -> int
  // The events that the copy has to handle.
  var gets: Set[int]
  // Whether the copy kept its lane on the other shard when this one was lost.
  var partly: bool

  action init = all {
    ack' = subs.mapBy(b => 0),
    parked' = subs.mapBy(b => none),
    count' = subs.mapBy(b => 0),
    handled' = subs.mapBy(b => Set()),
    started' = false,
    start' = 0,
    inherited' = none,
    gets' = Set(),
    partly' = false,
  }

  def running(b: str): bool = b == "source" or started
  // A lane counts its parked streams and reads them only if there are any.
  def held(b: str, s: int): int = if (count.get(b) == 0) 0 else parked.get(b).get(s)

  // Parking covers how grants interleave. Here one step handles an event and
  // acknowledges it, or parks its stream.
  action pass(b: str): bool = {
    val e = ack.get(b) + 1
    val s = streamOf(e)
    all {
      running(b),
      ack.get(b) < 4,
      ack' = ack.set(b, e),
      any {
        all {
          held(b, s) == 0,
          handled' = handled.set(b, handled.get(b).union(Set(e))),
          parked' = parked,
          count' = count,
        },
        all {
          held(b, s) == 0,
          handled' = handled,
          parked' = parked.set(b, parked.get(b).set(s, e)),
          count' = count.set(b, count.get(b) + (if (parked.get(b).get(s) == 0) 1 else 0)),
        },
        all {
          held(b, s) != 0,
          handled' = handled,
          parked' = parked,
          count' = count,
        },
      },
      started' = started,
      start' = start,
      inherited' = inherited,
      gets' = gets,
      partly' = partly,
    }
  }

  action retry(b: str, s: int): bool = {
    val e = held(b, s)
    val rest = (e + 1).to(ack.get(b)).filter(d => streamOf(d) == s)
    // The first event of the rest, or 0 if nothing is left.
    val following = rest.fold(0, (least, d) => if (least == 0 or d < least) d else least)
    all {
      running(b),
      e != 0,
      handled' = handled.set(b, handled.get(b).union(Set(e))),
      parked' = parked.set(b, parked.get(b).set(s, following)),
      count' = count.set(b, count.get(b) - (if (following == 0) 1 else 0)),
      inherited' =
        if (fault == "forget" and b == "copy" and following == 0) inherited.set(s, 0)
        else inherited,
      ack' = ack,
      started' = started,
      start' = start,
      gets' = gets,
      partly' = partly,
    }
  }

  // The count goes with the lane. The parked and inherited streams stay behind.
  // What the copy did before says nothing about its next range.
  action clear(others: bool): bool = all {
    started,
    partly' = others,
    started' = false,
    ack' = ack.set("copy", 0),
    count' = count.set("copy", 0),
    handled' = handled.set("copy", Set()),
    parked' = parked,
    start' = start,
    inherited' = inherited,
    gets' = gets,
  }

  // One transaction reads the source's lane and creates the copy's. It clears
  // what a former lane left behind. The events up to its position that the source
  // has not handled are owed to the copy.
  action begin(at: int, parks: int -> int, owed: Set[int]): bool = {
    val from = if (fault == "partly" and partly) none else parks
    def kept(stale: bool, old: int -> int): int -> int =
      streams.mapBy(s => if (stale and from.get(s) == 0) old.get(s) else from.get(s))
    val added = streams.filter(s =>
      from.get(s) != 0 and not(fault == "uncounted" and parked.get("copy").get(s) != 0))
    all {
      not(started),
      started' = true,
      start' = if (fault == "start") 0 else at,
      ack' = ack.set("copy", at),
      parked' = parked.set("copy", kept(fault == "uncounted", parked.get("copy"))),
      count' = count.set("copy", added.size()),
      inherited' = kept(fault == "leftover", inherited),
      gets' = events.filter(e => e > at).union(owed),
      partly' = partly,
      handled' = handled,
    }
  }

  action step = any {
    { nondet b = subs.oneOf() pass(b) },
    { nondet b = subs.oneOf() nondet s = streams.oneOf() retry(b, s) },
    begin(ack.get("source"), parked.get("source"),
      1.to(ack.get("source")).exclude(handled.get("source"))),
    { nondet at = Set(0, 2, 4).oneOf() begin(at, none, Set()) },
    { nondet others = Set(true, false).oneOf() clear(others) },
    all {
      ack' = ack, parked' = parked, count' = count, handled' = handled,
      started' = started, start' = start, inherited' = inherited, gets' = gets,
      partly' = partly,
    },
  }

  // The status of one range for the copy.
  def rangeStatus(r: Range): str = {
    val s = streamOf(r.first)
    val from = if (fault == "last") r.last else r.first
    if (not(started)) "waiting"
    else if (from <= start and (inherited.get(s) == 0 or from < inherited.get(s))) "outOfRange"
    else if (r.last > ack.get("copy")) "waiting"
    else if (held("copy", s) != 0 and held("copy", s) <= r.last and fault != "parked") "waiting"
    else "passed"
  }
  def status(c: List[Range]): str = {
    val sides = if (fault == "side") Set(0) else c.indices()
    val found = sides.map(i => rangeStatus(c[i]))
    if (found.contains("outOfRange")) "outOfRange"
    else if (found.contains("waiting")) "waiting"
    else "passed"
  }

  // A wait ends only once the copy has handled everything the command wrote.
  val covered = commands.forall(c =>
    status(c) == "passed" implies written(c).subseteq(handled.get("copy")))
  // The copy refuses a wait exactly when it never gets a part of the command.
  val inRange = started implies commands.forall(c =>
    (status(c) == "outOfRange") iff not(written(c).subseteq(gets)))
  // A copy that has caught up leaves no wait behind.
  val settled = (started and ack.get("copy") == 4 and parked.get("copy") == none) implies
    commands.forall(c => status(c) != "waiting")
  // It has then handled every event that the source did not.
  val complete = (started and ack.get("copy") == 4 and streams.forall(s => held("copy", s) == 0))
    implies gets.subseteq(handled.get("copy"))
  val safety = covered and inRange and settled and complete
}
